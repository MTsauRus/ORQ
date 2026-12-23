"""Benchmark canonical search after the native 200M integrity check completes.

Default mode requires an integrity PASS. Explicit diagnostic mode can measure a
fully counted but byte/offset-invalid dataset; its overall result remains failed.

No data scan, ingestion, cache clearing, resource tuning, or database mutation.
Use existing private selected.json samples from check_native_samples.py. Terms,
identities, response rows, expanded SQL and plans remain under data/; public JSON
contains named cases, numeric measurements and correctness check outcomes only.
"""
from __future__ import annotations

import argparse
from collections import Counter
import datetime as dt
import json
import math
import os
from pathlib import Path
import re
import statistics
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

from check_native_scale import Database, ROOT, SETTINGS, ValidationError, api_detail, scoped_path

ORDER = ' ORDER BY event_time DESC, device_id DESC, source DESC, `offset` DESC LIMIT '
ORDER_PATTERN = re.compile(r"\s+ORDER BY\s+event_time DESC,\s*device_id DESC,\s*source DESC,\s*`?offset`? DESC\s+LIMIT\s+"
    r"(?:_CAST\(\s*(\d+)\s*,\s*'UInt32'\s*\)|(\d+))\s*$")


def validation_mode(verification, diagnostic=False):
    complete = (verification.get('expected_rows') == 200_000_000
        and verification.get('normal_rows') == 200_000_000
        and verification.get('failure_rows') == 0
        and verification.get('manifest_files', 0) > 0
        and verification.get('completed_files') == verification.get('manifest_files')
        and verification.get('source_rows_scanned') == 200_000_000
        and not verification.get('error_type'))
    if not complete:
        raise ValidationError('REQUIRES_COMPLETED_200M_VERIFICATION')
    if verification.get('passed') is True:
        return True
    coverage_checks = ('native_schema_and_indexes_present', 'manifest_and_source_files_agree',
        'all_expected_files_and_no_extra_source', 'all_logical_rows_present',
        'no_cross_table_duplicate_identity', 'every_file_row_count_matches',
        'data_stayed_quiescent_during_validation')
    if not diagnostic or not all(verification.get('checks', {}).get(k) is True for k in coverage_checks):
        raise ValidationError('REQUIRES_COMPLETED_200M_INTEGRITY_PASS')
    return False


def epoch_ms(value):
    instant = dt.datetime.fromisoformat(value.replace('Z', '+00:00'))
    return (instant - dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)) // dt.timedelta(milliseconds=1)


def iso_ms(value):
    instant = dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc) + dt.timedelta(milliseconds=value)
    return instant.isoformat(timespec='milliseconds').replace('+00:00', 'Z')


def identity(row):
    return row['device_id'], row['source'], int(row['offset'])


def order_key(row):
    return epoch_ms(row['event_time']), *identity(row)


def string_values(value):
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for child in value.values():
            yield from string_values(child)
    elif isinstance(value, list):
        for child in value:
            yield from string_values(child)


def scalar_paths(value, prefix=''):
    if isinstance(value, dict):
        for key, child in value.items():
            yield from scalar_paths(child, prefix + '.' + key if prefix else key)
    elif isinstance(value, (str, int, float, bool)):
        yield prefix, value


def nested_value(data, path):
    for key in path.split('.'):
        if not isinstance(data, dict) or key not in data:
            return None
        data = data[key]
    return data


def scalar_match(actual, condition):
    expected, op = condition['value'], condition['op']
    if isinstance(expected, bool):
        compatible = isinstance(actual, bool)
    elif isinstance(expected, (int, float)):
        compatible = isinstance(actual, (int, float)) and not isinstance(actual, bool)
        if compatible:
            actual, expected = float(actual), float(expected)
    else:
        compatible = isinstance(actual, str)
    if not compatible:
        return False
    return {'=': lambda: actual == expected, '!=': lambda: actual != expected,
            '>': lambda: actual > expected, '>=': lambda: actual >= expected,
            '<': lambda: actual < expected, '<=': lambda: actual <= expected}[op]()


def row_matches(row, raw, request):
    """Independent predicate oracle over restored original data, not stored search_text."""
    record = json.loads(raw)
    data = record['data']
    strings = ' '.join(string_values(data))
    if row['search_text'] != strings:
        return False
    moment = epoch_ms(row['event_time'])
    if not epoch_ms(request['from']) <= moment < epoch_ms(request['to']):
        return False
    for parameter, field in [('device_ids', 'device_id'), ('loggers', 'logger'), ('levels', 'level'), ('groups', 'grp'), ('types', 'type')]:
        if parameter in request and row[field] not in request[parameter]:
            return False
    if request.get('text') is not None and request['text'] not in strings:
        return False
    if request.get('method') is not None and data.get('mth') != request['method']:
        return False
    if request.get('message') is not None and not any(isinstance(data.get(k), str) and request['message'] in data[k] for k in ('err', 'reason')):
        return False
    if request.get('only_errors') and not (record['lvl'] in ('ERROR', 'FATAL') or data.get('result') == 'fail'):
        return False
    for name in ('carrier_id', 'port_id'):
        if name not in request:
            continue
        actual = data.get(name)
        if name == 'carrier_id' and actual is None:
            actual = data.get('carrier')
        match = request[name]
        if not isinstance(actual, str) or not (actual == match['value'] if match['match'] == 'exact' else actual.startswith(match['value'])):
            return False
    if request.get('node') is not None and data.get('node') != request['node']:
        return False
    if request.get('alarm_code') is not None and not (record['grp'] == 'ALM' and record['ev'] == 'ALARM' and data.get('code') == request['alarm_code']):
        return False
    if any(not scalar_match(nested_value(data, condition['path']), condition) for condition in request.get('data', [])):
        return False
    if request.get('cursor') and not order_key(row) < order_key(request['cursor']):
        return False
    return True


def page_checks(page, request):
    rows = page.get('rows', [])
    keys = [order_key(row) for row in rows]
    cursor = page.get('next_cursor')
    return {
        'rows_within_limit': len(rows) <= request['limit'],
        'strict_four_key_descending': all(a > b for a, b in zip(keys, keys[1:])),
        'no_duplicate_identity': len({identity(row) for row in rows}) == len(rows),
        'light_normal_rows': all('raw' not in row and 'data' not in row and row.get('storage_status') == 'stored' for row in rows),
        'cursor_is_last_row': cursor is None or bool(rows) and order_key(cursor) == order_key(rows[-1]),
        'cursor_has_full_page': cursor is None or len(rows) == request['limit'],
    }


def select_cases(samples, base, sample_device, allowed_paths):
    counts = Counter()
    for sample in samples:
        if isinstance(sample.get('parsed'), dict):
            counts.update(set(value for value in string_values(sample['parsed']['data']) if 3 <= len(value) <= 128 and not value.isspace()))
    cases = []
    def add(name, extra, indexes=(), **metadata):
        cases.append({'name': name, 'request': {**base, **extra}, 'expected_indexes': list(indexes), **metadata})
    add('all_devices_limit50', {})
    add('all_devices_limit500', {'limit': 500})
    add('one_device_limit50', {'device_ids': [sample_device]})
    add('one_device_limit500', {'device_ids': [sample_device], 'limit': 500})
    recent = max(epoch_ms(base['from']), epoch_ms(base['to']) - 300_000)
    add('recent_period_limit50', {'from': iso_ms(recent)}, ('et_minmax',))
    add('recent_device_limit50', {'from': iso_ms(recent), 'device_ids': [sample_device]}, ('et_minmax',))
    if counts:
        frequent = max(counts, key=lambda value: (counts[value], len(value)))
        rare = min((value for value in counts if len(value) >= 6), key=lambda value: (counts[value], -len(value)), default=frequent)
        add('text_frequent_candidate', {'text': frequent}, ('st_ng2',), sample_occurrences=counts[frequent], count_frequency=True, expect_nonempty=True)
        add('text_rare_candidate', {'text': rare}, ('st_ng2',), sample_occurrences=counts[rare], count_frequency=True, expect_nonempty=True)
    add('text_absent_candidate', {'text': 'STO403_ABSENT_' + uuid.uuid4().hex}, ('st_ng2',), expect_empty=True, count_frequency=True)
    selected = set()
    for sample in samples:
        record = sample.get('parsed')
        if not isinstance(record, dict):
            continue
        data = record['data']
        if 'method' not in selected and isinstance(data.get('mth'), str) and data['mth']:
            add('method_exact', {'method': data['mth']}, ('method_eq',), expect_nonempty=True); selected.add('method')
        if 'message' not in selected:
            message = next((data[k] for k in ('err', 'reason') if isinstance(data.get(k), str) and 2 <= len(data[k]) <= 128), None)
            if message:
                add('message_contains', {'message': message}, ('err_ngrams', 'rsn_ngrams'), expect_nonempty=True); selected.add('message')
        carrier = data.get('carrier_id') if data.get('carrier_id') is not None else data.get('carrier')
        if 'carrier' not in selected and isinstance(carrier, str) and len(carrier) >= 3:
            add('carrier_prefix', {'carrier_id': {'value': carrier[:max(2, len(carrier) - 2)], 'match': 'prefix'}}, ('carrier_ng',), expect_nonempty=True); selected.add('carrier')
        for path, value in scalar_paths(data):
            if path not in allowed_paths:
                continue
            kind = 'boolean' if isinstance(value, bool) else 'number' if isinstance(value, (int, float)) else 'string'
            if kind in selected or isinstance(value, str) and not (1 <= len(value) <= 128 and not value.isspace()):
                continue
            if kind == 'number' and (not math.isfinite(value) or abs(value) > 9007199254740991):
                continue
            add('native_scalar_' + kind, {'data': [{'path': path, 'op': '>=' if kind == 'number' else '=', 'value': value}]}, expect_nonempty=True)
            selected.add(kind)
        strings = ' '.join(string_values(data))
        for probe in ('key', 'number'):
            if 'exclude_' + probe in selected:
                continue
            candidates = list(data) if probe == 'key' else [json.dumps(value) for _, value in scalar_paths(data) if isinstance(value, (int, float)) and not isinstance(value, bool)]
            token = next((value for value in candidates if 3 <= len(value) <= 128 and value not in strings), None)
            if token is not None:
                at = epoch_ms(record['time'])
                extra = {'from': iso_ms(at), 'to': iso_ms(at + 1), 'device_ids': [sample_device], 'text': token, 'limit': 500}
                if isinstance(data.get('mth'), str) and data['mth']:
                    extra['method'] = data['mth']
                add(probe + '_excluded_from_text', extra, ('st_ng2',), excluded_anchor={
                    'device_id': sample_device, 'source': 'replay/' + sample_device + '/' + sample['relative_source'], 'offset': sample['offset']})
                selected.add('exclude_' + probe)
    add('only_error_rows', {'only_errors': True}, ('err_minmax',))
    return cases


class BenchmarkDatabase(Database):
    def plan(self, sql, options):
        # Only recorded canonical SELECTs reach here; values remain bound/escaped by the API.
        if not canonical_sql(sql):
            raise ValidationError('NOT_CANONICAL_API_SQL')
        query = {'database': 'oht'}
        request = urllib.request.Request(self.endpoint + '?' + urllib.parse.urlencode(query),
            data=('EXPLAIN ' + options + ' ' + sql + ' SETTINGS ' + SETTINGS + ' FORMAT JSONEachRow').encode('utf-8'),
            headers={'X-ClickHouse-User': os.getenv('OHT_BENCH_CH_USER', 'oht'),
                     'X-ClickHouse-Key': os.getenv('OHT_BENCH_CH_PASSWORD', 'oht_local_dev')})
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                return '\n'.join(next(iter(json.loads(line).values())) for line in response if line.strip())
        except urllib.error.HTTPError as error:
            error.close()
            raise ValidationError('EXPLAIN_HTTP_' + str(error.code)) from None


def canonical_sql(sql):
    return sql.startswith('SELECT device_id, source,') and ' FROM logs_v2 FINAL' in sql and ORDER_PATTERN.search(sql) is not None


def sql_matches_request(sql, request):
    if not canonical_sql(sql) or str(epoch_ms(request['from'])) not in sql or str(epoch_ms(request['to'])) not in sql:
        return False
    order = ORDER_PATTERN.search(sql)
    if int(order.group(1) or order.group(2)) != request['limit'] + 1:
        return False
    predicates = sql[sql.index(' FROM logs_v2 FINAL'):]
    for parameter, marker in [('text', 'search_text LIKE'), ('method', 'method ='), ('message', 'err_text LIKE'),
                              ('carrier_id', 'carrier_id LIKE'), ('data', 'dynamicElement(data.'), ('cursor', 'event_time <=')]:
        if (parameter in request) != (marker in predicates):
            return False
    for device in request.get('device_ids', []):
        if "'" + device + "'" not in sql:
            return False
    return True


def approved_limits(record):
    try:
        return (float(record['memory_limit']) == 3221225472 and float(record['thread_limit']) == 2
                and float(record['time_limit']) == 10)
    except (KeyError, ValueError, TypeError):
        return False


def count_sql(sql):
    if not canonical_sql(sql):
        raise ValidationError('NOT_CANONICAL_API_SQL')
    return 'SELECT count() AS n' + sql[sql.index(' FROM logs_v2 FINAL'):ORDER_PATTERN.search(sql).start()]


def post_search(endpoint, request):
    req = urllib.request.Request(endpoint + '/api/v1/logs/search',
        data=json.dumps(request, ensure_ascii=False).encode('utf-8'), headers={'Content-Type': 'application/json'}, method='POST')
    started = time.perf_counter()
    try:
        response = urllib.request.urlopen(req, timeout=60)
    except urllib.error.HTTPError as error:
        response = error
    except (OSError, TimeoutError):
        return 0, b'', (time.perf_counter() - started) * 1000
    with response:
        return response.status, response.read(), (time.perf_counter() - started) * 1000


def log_records(database, start_us, end_us, request, http_status):
    sql = ("SELECT query,query_id,type,query_duration_ms,read_rows,read_bytes,memory_usage,exception_code,"
           "ProfileEvents['QueryCacheHits'] AS query_cache_hits,Settings['max_memory_usage'] AS memory_limit,"
           "Settings['max_threads'] AS thread_limit,Settings['max_execution_time'] AS time_limit "
           "FROM system.query_log WHERE type IN ('QueryFinish','ExceptionBeforeStart','ExceptionWhileProcessing') "
           "AND query_start_time_microseconds>=fromUnixTimestamp64Micro({start:Int64}) "
           "AND query_start_time_microseconds<=fromUnixTimestamp64Micro({end:Int64}) "
           "AND startsWith(query,'SELECT device_id, source,') AND position(query,' FROM logs_v2 FINAL')>0 "
           "ORDER BY query_start_time_microseconds,query_id")
    found = []
    for _ in range(20):
        found = [row for row in database.rows(sql, {'start': start_us - 100_000, 'end': end_us + 100_000}) if sql_matches_request(row['query'], request)]
        if http_status == 200 and any(row['type'] == 'QueryFinish' for row in found):
            # A successful final attempt establishes that earlier retries were flushed too.
            time.sleep(.5)
            found = [row for row in database.rows(sql, {'start': start_us - 100_000, 'end': end_us + 100_000}) if sql_matches_request(row['query'], request)]
            break
        time.sleep(.5)
    return found


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--verification', type=Path, required=True)
    parser.add_argument('--manifest', type=Path, required=True)
    parser.add_argument('--samples', type=Path, required=True)
    parser.add_argument('--sample-device', default='OHT-0016')
    parser.add_argument('--report', type=Path, required=True)
    parser.add_argument('--private-output', type=Path, required=True)
    parser.add_argument('--repeats', type=int, choices=(1, 2, 3), default=1)
    parser.add_argument('--diagnostic-on-integrity-failure', action='store_true',
        help='Measure a fully verified-count dataset with byte/offset defects; never mark overall PASS.')
    parser.add_argument('--api', default=os.getenv('OHT_BENCH_API', 'http://127.0.0.1:19080'))
    parser.add_argument('--clickhouse', default=os.getenv('OHT_BENCH_CH', 'http://127.0.0.1:19423'))
    args = parser.parse_args()
    verification = json.loads(scoped_path(args.verification, ROOT / 'bench/results').read_text())
    integrity_passed = validation_mode(verification, args.diagnostic_on_integrity_failure)
    manifest = json.loads(scoped_path(args.manifest, ROOT / 'data').read_text())
    if manifest.get('generated') != 200_000_000 or len(manifest['files']) != verification.get('manifest_files'):
        raise ValidationError('MANIFEST_AND_VERIFICATION_SCOPE_DIFFER')
    devices = sorted({item['device'] for item in manifest['files'].values()})
    if args.sample_device not in devices:
        raise ValidationError('SAMPLE_DEVICE_NOT_IN_MANIFEST')
    samples = json.loads(scoped_path(args.samples, ROOT / 'data').read_text())
    private = scoped_path(args.private_output, ROOT / 'data')
    report_path = scoped_path(args.report, ROOT / 'bench/results')
    if private.exists() or report_path.exists():
        raise ValidationError('REFUSING_TO_OVERWRITE_BENCHMARK')
    with urllib.request.urlopen(args.api + '/actuator/health', timeout=10) as response:
        health = json.load(response)
    if health.get('status') != 'UP' or health['components']['queue']['details'].get('lag') != 0:
        raise ValidationError('PIPELINE_NOT_HEALTHY_AND_DRAINED')
    private.mkdir(parents=True)
    report_path.parent.mkdir(parents=True, exist_ok=True)
    database = BenchmarkDatabase(args.clickhouse)
    bounds = []
    for device in devices:
        values = list(database.rows("SELECT minIf(toUnixTimestamp64Milli(event_time),startsWith(source,'replay/')) AS first,"
            "maxIf(toUnixTimestamp64Milli(event_time),startsWith(source,'replay/')) AS last,"
            "countIf(NOT startsWith(source,'replay/')) AS outside_prefix_rows "
            "FROM logs_v2 FINAL WHERE device_id={device:String}", {'device': device}))
        bounds.extend({**value, 'device': device} for value in values)
    first, last = min(row['first'] for row in bounds), max(row['last'] for row in bounds) + 1
    if last - first > 7 * 24 * 3600_000:
        raise ValidationError('FULL_DATASET_EXCEEDS_API_SEVEN_DAY_WINDOW')
    # Canonical REST has no source-prefix filter. Do not silently include unrelated fixtures.
    for bound in bounds:
        if bound['outside_prefix_rows']:
            unrelated = next(database.rows("SELECT count() AS n FROM logs_v2 FINAL WHERE device_id={device:String} "
                "AND NOT startsWith(source,'replay/') AND event_time>=fromUnixTimestamp64Milli({first:Int64}) "
                "AND event_time<fromUnixTimestamp64Milli({last:Int64})", {'device': bound['device'], 'first': first, 'last': last}))['n']
            if unrelated:
                raise ValidationError('API_WINDOW_WOULD_INCLUDE_UNRELATED_FIXTURES')
    base = {'from': iso_ms(first), 'to': iso_ms(last), 'device_ids': devices, 'limit': 50}
    paths = set(json.loads((ROOT / 'backend/src/main/resources/log-data-paths.json').read_text()))
    cases = select_cases(samples, base, args.sample_device, paths)
    # Source samples are positive anchors, not assumptions about database presence.
    anchors = {identity(case['excluded_anchor']) for case in cases if 'excluded_anchor' in case}
    for device, source, offset in anchors:
        status, detail = api_detail(args.api, device, source, offset, 'stored')
        if status != 200:
            raise ValidationError('SAMPLED_ANCHOR_NOT_PRESENT_IN_FINAL_DATASET')
    (private / 'cases.json').write_text(json.dumps(cases, ensure_ascii=False, indent=2), encoding='utf-8')
    public = {'passed': False, 'expected_rows': 200_000_000, 'repeats_requested': args.repeats,
              'dataset_integrity_passed': integrity_passed, 'diagnostic_only': not integrity_passed,
              'verification_report': str(args.verification.relative_to(ROOT)) if args.verification.is_absolute() else str(args.verification),
              'integrity_check_failures': [k for k, v in verification.get('checks', {}).items() if v is not True],
              'scope_verified_no_unrelated_device_time_rows': True,
              'cases': [], 'relations': {}, 'limitations': [
                  'Latency includes the API client retry policy; individual ClickHouse attempts are reported separately.',
                  'No cache is cleared. Input bounds, previous queries and OS/page cache can warm subsequent queries.',
                  'Query correlation uses canonical SQL and a bounded start-time window; no API request ID is available.',
                  'Returned rows are checked independently against reconstructed raw; this is not a full-dataset predicate oracle.',
                  'Rare/frequent names are sample-derived candidates until their post-measurement count succeeds.',
                  'Missing anchor in a truncated result does not establish key/number search exclusion.']}
    pages = {}
    private_records = {}
    try:
        index = 0
        while index < len(cases):
            case = cases[index]
            index += 1
            result = {'name': case['name'], 'attempts': [], 'checks': {}, 'expected_indexes': case['expected_indexes']}
            sql = None
            for repetition in range(args.repeats):
                started_us = next(database.rows('SELECT toUnixTimestamp64Micro(now64(6)) AS now'))['now']
                status, body, elapsed = post_search(args.api, case['request'])
                ended_us = next(database.rows('SELECT toUnixTimestamp64Micro(now64(6)) AS now'))['now']
                (private / f'{case["name"]}-{repetition}.json').write_bytes(body)
                logs = log_records(database, started_us, ended_us, case['request'], status)
                (private / f'{case["name"]}-{repetition}-query-log.json').write_text(json.dumps(logs, indent=2), encoding='utf-8')
                attempt = {'http_status': status, 'http_ms': round(elapsed, 3), 'query_attempts': len(logs),
                    'started_at_unix_us': started_us, 'ended_at_unix_us': ended_us,
                    'distinct_sql_variants': len({row['query'] for row in logs}),
                    'query_duration_ms': [row['query_duration_ms'] for row in logs],
                    'read_rows': sum(row['read_rows'] for row in logs), 'read_bytes': sum(row['read_bytes'] for row in logs),
                    'peak_memory_bytes': max((row['memory_usage'] for row in logs), default=None),
                    'query_cache_hits': sum(row['query_cache_hits'] for row in logs),
                    'approved_resource_limits_observed': bool(logs) and all(approved_limits(row) for row in logs),
                    'exception_codes': [row['exception_code'] for row in logs if row['exception_code']]}
                result['attempts'].append(attempt)
                if logs:
                    sql = logs[-1]['query']
                    private_records[case['name']] = sql
                if status == 200:
                    page = json.loads(body)
                    attempt['returned_rows'] = len(page['rows'])
                    for check, passed in page_checks(page, case['request']).items():
                        result['checks'][check] = result['checks'].get(check, True) and passed
                    if case['name'] in pages:
                        result['checks']['repeat_same_identity_order'] = [identity(row) for row in page['rows']] == [identity(row) for row in pages[case['name']]['rows']]
                    pages[case['name']] = page
                else:
                    result['checks']['http_success'] = False
                    break
            result['checks']['http_success'] = all(item['http_status'] == 200 for item in result['attempts'])
            result['checks']['actual_api_query_logged'] = all(item['query_attempts'] > 0 for item in result['attempts'])
            result['checks']['single_sql_signature_per_http_request'] = all(item['distinct_sql_variants'] == 1 for item in result['attempts'])
            result['checks']['approved_query_limits_observed'] = all(item['approved_resource_limits_observed'] for item in result['attempts'])
            times = [item['http_ms'] for item in result['attempts']]
            result['latency_ms'] = {'n': len(times), 'min': min(times), 'median': statistics.median(times), 'max': max(times)}
            if sql:
                try:
                    plan = database.plan(sql, 'indexes=1')
                    actions = database.plan(sql, 'actions=1,header=1')
                    (private / (case['name'] + '-indexes.txt')).write_text(plan, encoding='utf-8')
                    (private / (case['name'] + '-actions.txt')).write_text(actions, encoding='utf-8')
                    result['index_names'] = sorted(set(re.findall(r'Name: ([A-Za-z0-9_]+)', plan)))
                    result['granule_counts'] = re.findall(r'Granules: ([0-9]+(?:/[0-9]+)?)', plan)
                    result['index_expectation_seen'] = not case['expected_indexes'] or bool(set(case['expected_indexes']) & set(result['index_names']))
                    result['checks']['no_whole_json_serialization'] = all(token not in sql + actions for token in
                        ('toJSONString(data)', 'JSONMergePatch(', 'JSONExtractString(data_json'))
                except (ValidationError, OSError):
                    result['explain_error'] = True
            public['cases'].append(result)
            print(json.dumps({'case': result['name'], 'http_status': result['attempts'][-1]['http_status'],
                'http_ms': result['attempts'][-1]['http_ms'], 'read_rows': result['attempts'][-1]['read_rows']}), flush=True)
            if case['name'] == 'all_devices_limit50' and pages.get(case['name'], {}).get('next_cursor'):
                cases.append({'name': 'cursor_next_page', 'request': {**base, 'cursor': pages[case['name']]['next_cursor']},
                              'expected_indexes': ['et_minmax']})
        # All detail reads and frequency counts happen after the timed search set.
        detail_cache = {}
        for case, result in zip(cases, public['cases']):
            page = pages.get(case['name'])
            if page is None:
                continue
            valid = True
            for row in page['rows']:
                key = identity(row)
                if key not in detail_cache:
                    status, detail = api_detail(args.api, *key, 'stored')
                    detail_cache[key] = detail if status == 200 else None
                detail = detail_cache[key]
                if detail is None or not row_matches(row, detail['raw'], case['request']):
                    valid = False
            result['checks']['all_returned_rows_match_original_value_predicates'] = valid
            if case.get('expect_empty'):
                result['checks']['absent_candidate_has_zero_rows'] = not page['rows']
            if case.get('expect_nonempty'):
                result['checks']['known_existing_value_returns_rows'] = bool(page['rows'])
            if case.get('excluded_anchor'):
                anchor = identity(case['excluded_anchor'])
                result['checks']['excluded_anchor_not_returned'] = anchor not in {identity(row) for row in page['rows']}
                result['anchor_exclusion_exhaustive'] = page['next_cursor'] is None
                result['checks']['anchor_exclusion_proven'] = result['checks']['excluded_anchor_not_returned'] and result['anchor_exclusion_exhaustive']
            if case.get('count_frequency') and case['name'] in private_records:
                try:
                    result['actual_match_count'] = next(database.rows(count_sql(private_records[case['name']])))['n']
                except (ValidationError, OSError):
                    result['actual_match_count'] = None
                    result['frequency_count_failed'] = True
        with (private / 'detail-oracle.ndjson').open('w', encoding='utf-8') as output:
            for key, detail in detail_cache.items():
                output.write(json.dumps({'identity': key, 'detail': detail}, ensure_ascii=False) + '\n')
        for prefix in ('all_devices', 'one_device'):
            small, large = pages.get(prefix + '_limit50'), pages.get(prefix + '_limit500')
            public['relations'][prefix + '_50_is_prefix_of_500'] = None if small is None or large is None else (
                [identity(row) for row in small['rows']] == [identity(row) for row in large['rows'][:50]])
        following, reference = pages.get('cursor_next_page'), pages.get('all_devices_limit500')
        public['relations']['cursor_page_matches_next_reference_slice'] = None if following is None or reference is None else (
            [identity(row) for row in following['rows']] == [identity(row) for row in reference['rows'][50:100]])
        public['oracle_unique_details'] = len(detail_cache)
        public['functional_checks_passed'] = all(all(case['checks'].values()) for case in public['cases']) and all(value is True for value in public['relations'].values())
        public['all_explains_completed'] = all('index_names' in case and not case.get('explain_error') for case in public['cases'])
        public['all_expected_index_plans_seen'] = all(case.get('index_expectation_seen', False) for case in public['cases'])
        public['search_checks_passed'] = public['functional_checks_passed'] and public['all_explains_completed'] and public['all_expected_index_plans_seen']
        public['passed'] = integrity_passed and public['search_checks_passed']
    finally:
        (private / 'cases.json').write_text(json.dumps(cases, ensure_ascii=False, indent=2), encoding='utf-8')
        report_path.write_text(json.dumps(public, indent=2), encoding='utf-8')
    if not public['passed']:
        raise SystemExit(1)


if __name__ == '__main__':
    main()
