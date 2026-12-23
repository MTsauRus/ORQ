"""Real Spring search checks on synthetic ClickHouse data. Kafka is not exercised.

Run from the repo root with the uv venv interpreter. Existing data is preserved.
Requires the BULK-1M-20261026 dataset and the dedicated oht-store stack.
"""
import argparse
import datetime as dt
import json
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

import verify as store


PERIOD = {'from': '2030-01-01T00:00:00Z', 'to': '2030-01-02T00:00:00Z'}
FIXTURE_PERIOD = {'from': '2035-01-01T00:00:00Z', 'to': '2035-01-02T00:00:00Z'}


def insert(rows):
    store.compose('exec', '-T', 'clickhouse', 'sh', '-c',
                  'exec clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" '
                  '--query "INSERT INTO oht.logs SETTINGS async_insert=0 FORMAT JSONEachRow"',
                  data='\n'.join(json.dumps(r, ensure_ascii=False) for r in rows) + '\n')


def fixture(device, offset, data, level='INFO'):
    return {'schema_version': 1, 'device_id': device, 'source': device + '/SideLogger/SIDEA_20350101_00.jsonl',
            'offset': offset, 'log_family': 'SideLogger', 'log_type': 'SIDEA',
            'collected_at': '2035-01-01 00:00:00.000000', 'received_at': '2035-01-01 00:00:00.000',
            'event_time': '2035-01-01 00:00:00.000', 'event_time_source': 'raw', 'level': level,
            'event_group': 'SYNTHETIC', 'event_name': 'API_TEST', 'parse_status': 'VALID', 'parse_error': '',
            # ASCII encoding exercises decoding of JSON Unicode escapes during content search.
            'data_json': json.dumps(data), 'raw': json.dumps({'outside': 'rawOnlyNeedle', 'data': data})}


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--base-url', default='http://127.0.0.1:18080')
    ap.add_argument('--output', default='bench/results/STO-401/search.json')
    args = ap.parse_args()
    base = args.base_url.rstrip('/')
    report = {'scope': 'Direct synthetic DB inserts -> real Spring API; no Kafka',
              'startedAt': dt.datetime.now(dt.timezone.utc).isoformat(), 'checks': [], 'passed': False}

    def check(name, value):
        report['checks'].append({'name': name, 'pass': bool(value)})
        if not value:
            raise AssertionError(name)
        print('PASS ' + name, flush=True)

    def http(path, body=None, headers=None):
        encoded = None if body is None else json.dumps(body).encode('utf-8')
        request = urllib.request.Request(base + path, data=encoded,
                    headers=headers or {'Content-Type': 'application/json'})
        try:
            response = urllib.request.urlopen(request, timeout=20)
        except urllib.error.HTTPError as exc:
            response = exc
        with response:
            return response.status, json.loads(response.read())

    def search(body):
        status, response = http('/api/v1/logs/search', body)
        if status != 200:
            raise AssertionError('search HTTP ' + str(status) + ': ' + str(response))
        return response

    def offsets(body):
        return {r['offset'] for r in search(body)['items']}

    try:
        query = urllib.parse.urlencode(PERIOD)
        status, page = http('/api/v1/logs?' + query + '&limit=500')
        check('global_list_without_device', status == 200 and page['deviceId'] is None and
              page['count'] == 500 and len({r['deviceId'] for r in page['items']}) > 1)
        status, summary = http('/api/v1/logs/summary?' + query)
        check('global_summary_at_least_one_million', status == 200 and summary['deviceId'] is None and summary['total'] >= 1000000)
        report['globalTotal'] = summary['total']
        first = search({**PERIOD, 'text': 'synthetic normal', 'dataConditions': [{'path': 'core_heat', 'op': 'gte', 'value': 33}], 'limit': 3})
        check('global_content_and_numeric_search', first['count'] == 3 and first['nextCursor'] is not None and
              all(r['dataJson']['core_heat'] >= 33 for r in first['items']))
        check('default_period_is_one_day', (lambda p: dt.datetime.fromisoformat(p['to']) - dt.datetime.fromisoformat(p['from']) == dt.timedelta(days=1))(search({'limit': 1})))

        tag = uuid.uuid4().hex[:10]
        devices = ['SEARCH-' + tag + '-A', 'SEARCH-' + tag + '-B']
        rows = [fixture(devices[0], 0, {'message': 'alpha beta 인용 "quote" slash\\tail', 'core_heat': 33, 'code': True}),
                fixture(devices[0], 100, {'message': 'alphabet', 'core_heat': '33', 'onlyKeyNeedle': 987654321}),
                fixture(devices[0], 200, {'message': 'alpha', 'core_heat': 0, 'result': 'fail'}),
                fixture(devices[1], 300, {'nested': {'values': ['alpha', 'beta', None]}, 'core_heat': None}, 'ERROR'),
                fixture(devices[1], 400, {'message': 'ALPHA', 'code': False}),
                fixture(devices[1], 500, {})]
        insert(rows + [rows[0]])
        conditions = {**FIXTURE_PERIOD, 'deviceIds': devices, 'logTypes': ['SIDEA'], 'limit': 2}
        found, cursor = [], None
        while True:
            p = search({**conditions, **({'cursor': cursor} if cursor else {})})
            found.extend(p['items'])
            cursor = p['nextCursor']
            if cursor is None:
                break
            if len(found) > 10:
                raise AssertionError('cursor did not advance')
        key = lambda r: (r['eventTime'], r['deviceId'], r['source'], r['offset'])
        check('cursor_ties_across_devices_no_duplicates', len(found) == 6 and len({key(r) for r in found}) == 6 and
              list(map(key, found)) == sorted(map(key, found), reverse=True))
        c = search(conditions)['nextCursor']
        check('changed_conditions_reject_cursor', http('/api/v1/logs/search', {**conditions, 'limit': 3, 'cursor': c})[0] == 400)
        q = {**conditions, 'limit': 100}
        check('tokens_match_all_nested_string_values', offsets({**q, 'text': 'alpha beta'}) == {0, 300})
        check('tokens_are_case_sensitive_and_not_substrings', offsets({**q, 'text': 'alpha'}) == {0, 200, 300})
        check('unicode_and_escaped_string_values', offsets({**q, 'text': '인용 quote tail'}) == {0})
        for word in ['rawOnlyNeedle', 'onlyKeyNeedle', '987654321']:
            check('exclude_' + word, offsets({**q, 'text': word}) == set())
        check('literal_contains_with_device', offsets({**q, 'text': 'alphabet', 'textMode': 'contains'}) == {100})
        check('literal_backslash_preserved', offsets({**q, 'text': 'slash\\tail', 'textMode': 'contains'}) == {0})
        check('literal_sql_metacharacters_do_not_inject', offsets({**q, 'text': "' OR 1=1 --", 'textMode': 'contains'}) == set())
        for name, value, expected in [('number', 33, {0}), ('string', '33', {100}), ('zero_excludes_null_and_missing', 0, {200})]:
            check('typed_' + name, offsets({**q, 'dataConditions': [{'path': 'core_heat', 'op': 'eq', 'value': value}]}) == expected)
        check('typed_boolean', offsets({**q, 'dataConditions': [{'path': 'code', 'op': 'eq', 'value': True}]}) == {0})
        check('typed_escaped_string', offsets({**q, 'dataConditions': [{'path': 'message', 'op': 'eq', 'value': json.loads(rows[0]['data_json'])['message']}]}) == {0})
        check('error_level_or_fail_result', offsets({**q, 'onlyErrors': True}) == {200, 300})
        check('level_array_filter', offsets({**q, 'levels': ['ERROR', 'WARN']}) == {300})
        for name, body in [('unknown_field', {**q, 'raw': 'x'}), ('empty_devices', {**q, 'deviceIds': []}),
                           ('range_over_seven_days', {**q, 'to': '2035-01-09T00:00:00Z'}),
                           ('contains_requires_devices', {**FIXTURE_PERIOD, 'text': 'x', 'textMode': 'contains'}),
                           ('invalid_path', {**q, 'dataConditions': [{'path': 'raw', 'op': 'eq', 'value': 'x'}]})]:
            status, error = http('/api/v1/logs/search', body)
            check('reject_' + name, status == 400 and error['error'] == 'INVALID_QUERY')
        check('exclusive_to_boundary', search({**q, 'from': '2034-12-31T00:00:00Z', 'to': FIXTURE_PERIOD['from']})['count'] == 0)

        report['passed'] = True
    except Exception as exc:
        report['error'] = str(exc)
        raise
    finally:
        output = store.ROOT / args.output
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(report, indent=2) + '\n', encoding='utf-8')
        print('RESULT ' + str(output), flush=True)


if __name__ == '__main__':
    main()
