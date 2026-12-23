"""Repeat saved 200M requests against candidate + FINAL search, retaining private SQL/rows.

No ingestion, resource changes, cache clearing or application-data mutation. Query
logs are explicitly flushed after timed requests, before metrics are collected. The dataset's
known integrity failure remains FAIL even if the search-specific checks pass.
"""
from __future__ import annotations
import argparse
import datetime as dt
import json
import os
from pathlib import Path
import re
import statistics
import time
import urllib.parse
import urllib.request

from benchmark_native_scale import (approved_limits, epoch_ms, identity, iso_ms, page_checks,
                                    post_search, row_matches)
from check_native_scale import Database, ROOT, SETTINGS, api_detail, scoped_path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--baseline-private', type=Path, required=True)
    parser.add_argument('--baseline-report', type=Path, required=True)
    parser.add_argument('--private-output', type=Path, required=True)
    parser.add_argument('--report', type=Path, required=True)
    parser.add_argument('--repeats', type=int, choices=(1, 2, 3), default=3)
    parser.add_argument('--api', default='http://127.0.0.1:19080')
    parser.add_argument('--clickhouse', default='http://127.0.0.1:19423')
    args = parser.parse_args()
    old = scoped_path(args.baseline_private, ROOT / 'data')
    private = scoped_path(args.private_output, ROOT / 'data')
    output = scoped_path(args.report, ROOT / 'bench/results')
    if private.exists() or output.exists():
        raise RuntimeError('refusing to overwrite benchmark evidence')
    baseline = json.loads(scoped_path(args.baseline_report, ROOT / 'bench/results').read_text())
    cases = json.loads((old / 'cases.json').read_text())
    by_name = {c['name']: c for c in cases}
    base = by_name['all_devices_limit50']['request']
    omitted = {k: v for k, v in base.items() if k != 'device_ids'}
    frequent = by_name['text_frequent_candidate']['request']['text']
    cases += [
        {'name': 'devices_omitted', 'request': omitted},
        {'name': 'text_one_character', 'request': {**omitted, 'text': frequent[:1]}, 'expect_nonempty': True, 'expect_full_page': True},
        {'name': 'text_two_characters', 'request': {**omitted, 'text': frequent[:2]}, 'expect_nonempty': True, 'expect_full_page': True},
        {'name': 'seven_day_request', 'request': {**omitted, 'from': iso_ms(epoch_ms(base['to']) - 7 * 86400000)}},
        {'name': 'text_frequent_limit500', 'request': {**by_name['text_frequent_candidate']['request'], 'limit': 500}},
    ]
    with urllib.request.urlopen(args.api + '/actuator/health', timeout=10) as response:
        health = json.load(response)
    if health['status'] != 'UP' or health['components']['queue']['details'].get('lag') != 0:
        raise RuntimeError('pipeline must be healthy and drained')
    private.mkdir(parents=True)
    output.parent.mkdir(parents=True, exist_ok=True)
    (private / 'cases.json').write_text(json.dumps(cases, ensure_ascii=False, indent=2), encoding='utf-8')
    db = Database(args.clickhouse)
    public = {'dataset_integrity_passed': False, 'diagnostic_only': True, 'overall_passed': False,
              'search_checks_passed': False, 'repeats': args.repeats, 'cases': [], 'relations': {},
              'limitations': ['Known source/offset integrity failure is not repaired by this query change.',
                  'Seven-day request covers the existing roughly six-hour dataset, not seven days of generated logs.',
                  'OS/page caches are not cleared. Prior queries and restart can affect timing.',
                  'Row predicates are checked against restored detail, not all original source lines.',
                  'One HTTP request can contain multiple candidate and FINAL queries; metrics sum reads and use maximum query memory.']}
    pages = {}
    timings = []
    logs = []

    def now_us():
        return next(db.rows('SELECT toUnixTimestamp64Micro(now64(6)) AS now'))['now']

    def collect_logs(first, last):
        return list(db.rows("SELECT query,query_id,type,toUnixTimestamp64Micro(query_start_time_microseconds) AS started_us,"
            "query_duration_ms,read_rows,read_bytes,memory_usage,exception_code,"
            "ProfileEvents['QueryCacheHits'] AS query_cache_hits,Settings['max_memory_usage'] AS memory_limit,"
            "Settings['max_threads'] AS thread_limit,Settings['max_execution_time'] AS time_limit "
            "FROM system.query_log WHERE type IN ('QueryFinish','ExceptionBeforeStart','ExceptionWhileProcessing') "
            "AND query_start_time_microseconds>=fromUnixTimestamp64Micro({first:Int64}) "
            "AND query_start_time_microseconds<=fromUnixTimestamp64Micro({last:Int64}) "
            "AND startsWith(query_id,'sto403-search-') ORDER BY query_start_time_microseconds,query_id",
            {'first': first, 'last': last}))

    def plan(sql):
        if not sql.startswith('SELECT ') or 'FROM logs_v2' not in sql:
            raise RuntimeError('unexpected captured statement')
        req = urllib.request.Request(args.clickhouse + '?database=oht',
            data=('EXPLAIN indexes=1 ' + sql + ' SETTINGS ' + SETTINGS + ' FORMAT JSONEachRow').encode(),
            headers={'X-ClickHouse-User': os.getenv('OHT_BENCH_CH_USER', 'oht'),
                     'X-ClickHouse-Key': os.getenv('OHT_BENCH_CH_PASSWORD', 'oht_local_dev')})
        with urllib.request.urlopen(req, timeout=50) as response:
            return '\n'.join(next(iter(json.loads(line).values())) for line in response if line.strip())

    def flush_query_logs():
        req = urllib.request.Request(args.clickhouse + '?database=oht', data=b'SYSTEM FLUSH LOGS',
            headers={'X-ClickHouse-User': os.getenv('OHT_BENCH_CH_USER', 'oht'),
                     'X-ClickHouse-Key': os.getenv('OHT_BENCH_CH_PASSWORD', 'oht_local_dev')})
        with urllib.request.urlopen(req, timeout=50) as response:
            response.read()
        public['query_logs_flushed_after_timing'] = True

    try:
        for case in cases:
            name, request = case['name'], case['request']
            result = {'name': name, 'attempts': [], 'checks': {}}
            old_success = next((json.loads(p.read_text()) for p in sorted(old.glob(name + '-[0-9].json'))
                                if 'rows' in json.loads(p.read_text())), None)
            for repetition in range(args.repeats):
                start = now_us()
                status, body, elapsed = post_search(args.api, request)
                end = now_us()
                (private / f'{name}-{repetition}.json').write_bytes(body)
                attempt = {'http_status': status, 'http_ms': round(elapsed, 3), 'start_us': start, 'end_us': end}
                result['attempts'].append(attempt)
                timings.append(attempt)
                if status == 0:
                    public['correlation_failure'] = 'HTTP_NETWORK_TIMEOUT_STOPPED_FURTHER_REQUESTS'
                    public['cases'].append(result)
                    raise RuntimeError('HTTP did not complete; server may still be executing')
                if status == 200:
                    page = json.loads(body)
                    attempt['returned_rows'] = len(page['rows'])
                    for key, value in page_checks(page, request).items():
                        result['checks'][key] = result['checks'].get(key, True) and value
                    if name in pages:
                        same = [identity(r) for r in page['rows']] == [identity(r) for r in pages[name]['rows']]
                        result['checks']['repeat_same_identity_order'] = result['checks'].get('repeat_same_identity_order', True) and same
                    if old_success is not None:
                        same = [identity(r) for r in page['rows']] == [identity(r) for r in old_success['rows']]
                        result['checks']['same_baseline_success_identities'] = result['checks'].get('same_baseline_success_identities', True) and same
                    pages[name] = page
                else:
                    result['checks']['http_success'] = False
            result['checks']['http_success'] = all(a['http_status'] == 200 for a in result['attempts'])
            success = [a['http_ms'] for a in result['attempts'] if a['http_status'] == 200]
            result['success_median_ms'] = statistics.median(success) if success else None
            old_result = next((r for r in baseline['cases'] if r['name'] == name), None)
            if old_result:
                old_success_times = [a['http_ms'] for a in old_result['attempts'] if a['http_status'] == 200]
                result['baseline_success_median_ms'] = statistics.median(old_success_times) if old_success_times else None
                result['baseline_failed_http_ms'] = [a['http_ms'] for a in old_result['attempts'] if a['http_status'] != 200]
            public['cases'].append(result)
            output.write_text(json.dumps(public, indent=2), encoding='utf-8')
            print(json.dumps({'name': name, 'successes': len(success), 'median_ms': result['success_median_ms']}), flush=True)
        public['timed_requests_complete'] = True
        output.write_text(json.dumps(public, indent=2), encoding='utf-8')
        # SQL calls have synchronously completed. Flush their logs, including every retry/chunk.
        flush_query_logs()
        logs = collect_logs(timings[0]['start_us'], timings[-1]['end_us'])
        (private / 'query-log.json').write_text(json.dumps(logs, ensure_ascii=False, indent=2), encoding='utf-8')
        for case, result in zip(cases, public['cases']):
            case_logs = []
            for attempt in result['attempts']:
                selected = [r for r in logs if attempt['start_us'] <= r['started_us'] <= attempt['end_us']]
                case_logs.extend(selected)
                attempt.update(query_attempts=len(selected), read_rows=sum(r['read_rows'] for r in selected),
                    read_bytes=sum(r['read_bytes'] for r in selected),
                    peak_query_memory_bytes=max((r['memory_usage'] for r in selected), default=None),
                    query_cache_hits=sum(r['query_cache_hits'] for r in selected),
                    exception_codes=[r['exception_code'] for r in selected if r['exception_code']])
                attempt['resource_limits_unchanged'] = bool(selected) and all(approved_limits(r) for r in selected)
                ids = [re.fullmatch(r'sto403-search-([a-f0-9-]{36})-(candidates|verified)-([a-f0-9-]{36})', r['query_id']) for r in selected]
                search_ids = {m.group(1) for m in ids if m}
                attempt['one_search_id'] = len(search_ids) == 1 and all(ids)
                attempt['candidate_queries'] = sum(bool(m and m.group(2) == 'candidates') for m in ids)
                attempt['verified_queries'] = sum(bool(m and m.group(2) == 'verified') for m in ids)
                attempt['verified_finishes'] = sum('-verified-' in r['query_id'] and ' FINAL ' in r['query']
                    and r['type'] == 'QueryFinish' and r['exception_code'] == 0 for r in selected)
            result['checks']['query_limits_and_capture'] = all(a['resource_limits_unchanged'] for a in result['attempts'])
            result['checks']['unique_request_correlation'] = all(a['one_search_id'] and a['candidate_queries'] > 0 for a in result['attempts'])
            result['checks']['successful_rows_final_verified'] = all(not a.get('returned_rows') or a['verified_finishes'] > 0 for a in result['attempts'])
            indexes = set()
            for stage in ('candidates', 'verified'):
                sample = next((r for r in case_logs if '-' + stage + '-' in r['query_id'] and r['type'] == 'QueryFinish'), None)
                if sample:
                    explain = plan(sample['query'])
                    (private / (case['name'] + '-' + stage + '-explain.txt')).write_text(explain, encoding='utf-8')
                    indexes.update(re.findall(r'Name: ([A-Za-z0-9_]+)', explain))
            result['index_names'] = sorted(indexes)
            result['checks']['expected_index_seen'] = not case.get('expected_indexes') or bool(indexes & set(case['expected_indexes']))
        # Independent value oracle after timing.
        details = {}
        for case, result in zip(cases, public['cases']):
            page = pages.get(case['name'])
            if page is None:
                continue
            valid = True
            for row in page['rows']:
                key = identity(row)
                if key not in details:
                    status, detail = api_detail(args.api, *key, 'stored')
                    details[key] = detail if status == 200 else None
                detail = details[key]
                if detail is None or not row_matches(row, detail['raw'], case['request']):
                    valid = False
            result['checks']['restored_value_predicates_match'] = valid
            if case.get('expect_empty'):
                result['checks']['expected_empty'] = not page['rows']
            if case.get('expect_nonempty'):
                result['checks']['expected_nonempty'] = bool(page['rows'])
            if case.get('expect_full_page'):
                result['checks']['expected_full_page'] = len(page['rows']) == case['request']['limit'] and page['next_cursor'] is not None
            if case.get('excluded_anchor'):
                result['checks']['excluded_anchor_exhaustive'] = page['next_cursor'] is None and identity(case['excluded_anchor']) not in {identity(r) for r in page['rows']}
        with (private / 'detail-oracle.ndjson').open('w', encoding='utf-8') as stream:
            for key, detail in details.items():
                stream.write(json.dumps({'identity': key, 'detail': detail}, ensure_ascii=False) + '\n')
        for prefix in ('all_devices', 'one_device'):
            small, large = pages.get(prefix + '_limit50'), pages.get(prefix + '_limit500')
            public['relations'][prefix + '_prefix'] = bool(small is not None and large is not None and
                [identity(r) for r in small['rows']] == [identity(r) for r in large['rows'][:50]])
        following, reference = pages.get('cursor_next_page'), pages.get('all_devices_limit500')
        public['relations']['cursor_reference'] = bool(following is not None and reference is not None and
            [identity(r) for r in following['rows']] == [identity(r) for r in reference['rows'][50:100]])
        # Omitting devices legitimately includes old fixtures outside the replay's 16 devices.
        # Compare against an independent full-range FINAL query, not the filtered baseline page.
        for name in ('devices_omitted', 'seven_day_request'):
            request = next(c['request'] for c in cases if c['name'] == name)
            reference_rows = list(db.rows("SELECT device_id,source,toInt64(`offset`) AS offset,"
                "toUnixTimestamp64Milli(event_time) AS event_ms FROM logs_v2 FINAL "
                "WHERE event_time>=fromUnixTimestamp64Milli({lo:Int64},'UTC') "
                "AND event_time<fromUnixTimestamp64Milli({hi:Int64},'UTC') "
                "ORDER BY event_time DESC,device_id DESC,source DESC,`offset` DESC LIMIT 51",
                {'lo': epoch_ms(request['from']), 'hi': epoch_ms(request['to'])}))
            (private / (name + '-independent-final.json')).write_text(json.dumps(reference_rows, ensure_ascii=False), encoding='utf-8')
            public['relations'][name + '_independent_final'] = name in pages and [identity(r) for r in pages[name]['rows']] == [identity(r) for r in reference_rows[:50]]
        small, large = pages.get('text_frequent_candidate'), pages.get('text_frequent_limit500')
        public['relations']['frequent_prefix'] = bool(small is not None and large is not None and
            [identity(r) for r in small['rows']] == [identity(r) for r in large['rows'][:50]])
        public['oracle_unique_details'] = len(details)
        public['search_checks_passed'] = all(all(r['checks'].values()) for r in public['cases']) and all(public['relations'].values())
    finally:
        public['benchmark_finished'] = True
        output.write_text(json.dumps(public, indent=2), encoding='utf-8')
    print(json.dumps({'search_checks_passed': public['search_checks_passed'], 'overall_passed': False,
                      'cases': len(public['cases']), 'oracle_unique_details': public.get('oracle_unique_details')}), flush=True)
    if not public['search_checks_passed']:
        raise SystemExit(1)


if __name__ == '__main__':
    main()
