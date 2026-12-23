"""Synthetic HTTP -> Kafka -> ClickHouse -> REST contract/restore checks.

Inputs are synthetic; private HTTP responses stay under data/. Public output has counts only.
No database is deleted by this script. Requires the running prototype with migration 002.
"""
from __future__ import annotations
import datetime as dt
import json
import os
from pathlib import Path
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parents[2]
API = os.getenv('OHT_BENCH_API', 'http://127.0.0.1:19080')
CH = os.getenv('OHT_BENCH_CH', 'http://127.0.0.1:19423')


def http(method, url, payload=None, content_type='application/json'):
    body = payload if isinstance(payload, bytes) else json.dumps(payload, ensure_ascii=False).encode() if payload is not None else None
    request = urllib.request.Request(url, data=body, method=method, headers={'Content-Type': content_type})
    try:
        response = urllib.request.urlopen(request, timeout=60)
    except urllib.error.HTTPError as error:
        response = error
    with response:
        value = response.read()
        return response.status, value


def ch(sql, **parameters):
    query = {'database': 'oht', 'user': os.getenv('OHT_BENCH_CH_USER', 'oht'),
             'password': os.getenv('OHT_BENCH_CH_PASSWORD', 'oht_local_dev'),
             'default_format': 'JSONEachRow', 'output_format_json_quote_64bit_integers': 0}
    query.update({'param_' + k: v for k, v in parameters.items()})
    status, body = http('POST', CH + '?' + urllib.parse.urlencode(query), sql.encode(), 'text/plain')
    if status != 200:
        raise RuntimeError(f'ClickHouse status {status}')
    return [json.loads(line) for line in body.splitlines() if line.strip()]


def main():
    run = uuid.uuid4().hex[:10]
    private = ROOT / 'data/scratch/STO-403' / run
    private.mkdir(parents=True, exist_ok=True)
    report = {'run': run, 'checks': [], 'scope': 'synthetic HTTP -> Kafka -> ClickHouse -> REST'}
    def check(name, value):
        report['checks'].append({'name': name, 'pass': bool(value)})
        print(('PASS ' if value else 'FAIL ') + name, flush=True)
        if not value:
            raise AssertionError(name)
    def api(path, payload=None):
        status, raw = http('GET' if payload is None else 'POST', API + path, payload)
        if status != 200:
            (private / 'last-error.json').write_bytes(raw)
            raise RuntimeError(f'{path.split("?")[0]} status {status}')
        return json.loads(raw)
    device = 'STO403-' + run
    source = f'{device}/SideLogger/SIDEA_20300101_00.jsonl'
    at = '2030-01-01T00:00:00.123Z'
    collected = dt.datetime.now(dt.timezone.utc).isoformat(timespec='milliseconds').replace('+00:00', 'Z')
    bodies = [
        {'mth': 'SyntheticMethod', 'result': 'fail', 'carrier_id': 'C_%ONE', 'node': 7,
         'phase': 'end', 'core_heat': 78.5, 'unique_key_only': 987654321,
         'message': 'literal%_ quote" slash\\ 한국어', 'negative_zero': -0.0,
         'mixed': [1, 1.5], 'booleans': [1, True], 'string_bool': ['text', True],
         'missing_vs_null': None, 'objects': [{'value': 3, 'empty': {}}, {'value': None}]},
        {'mth': 'SyntheticMethod', 'phase': 'start', 'core_heat': 31, 'carrier': 'C_TWO'},
        {'mth': 'SyntheticOther', 'phase': 'end', 'core_heat': 41, 'seq': ['GO', 'WAIT']},
        {'mth': 'SyntheticOther', 'phase': 'end', 'core_heat': 42, 'tuple': [3758140109, 0.0]},
        {'mth': 'SyntheticOther', 'phase': 'end', 'core_heat': 43, 'value': {}, 'array': []},
        {'mth': 'SyntheticOther', 'phase': 'end', 'core_heat': 44, 'nested': {'mth': 'nested survives'}},
    ]
    raw_rows = [json.dumps({'time': at, 'lvl': 'INFO', 'grp': 'QA', 'ev': 'NATIVE', 'data': body},
                          ensure_ascii=False, separators=(',', ':')) for body in bodies]
    failures = ['{synthetic malformed JSON', json.dumps({'time': at, 'lvl': 'INFO', 'grp': 'QA', 'ev': 'NATIVE',
                'data': {'mth': 'SyntheticOther'}, 'unsupported': 'extra-root-field'}, separators=(',', ':')),
                json.dumps({'time': at, 'lvl': 'INFO', 'grp': 'QA', 'ev': 'NATIVE',
                'data': {'mth': 'SyntheticOther', 'nested_numeric': [[9007199254740993], [1.5]]}}, separators=(',', ':'))]
    envelopes = [{'device_id': device, 'source': '/logs/' + source, 'offset': i * 1000,
                  'collected_at': collected, 'raw': raw} for i, raw in enumerate(raw_rows + failures)]
    payload = ('\n'.join(json.dumps(row, ensure_ascii=False) for row in envelopes) + '\n').encode()
    (private / 'input.ndjson').write_bytes(payload)
    try:
        status, accepted = http('POST', API + '/api/v1/logs', payload, 'application/x-ndjson')
        check('ingest_accepts_mixed_batch', status == 200 and json.loads(accepted).get('accepted') == len(envelopes))
        expected = len(envelopes)
        deadline = time.monotonic() + 60
        while True:
            normal = int(ch('SELECT count() AS n FROM logs_v2 FINAL WHERE device_id={device:String}', device=device)[0]['n'])
            failed = int(ch('SELECT count() AS n FROM log_failures FINAL WHERE device_id={device:String}', device=device)[0]['n'])
            if normal + failed == expected or time.monotonic() >= deadline:
                break
            time.sleep(.25)
        check('normal_and_failure_routing', normal == len(raw_rows) and failed == len(failures))
        (private / 'routing.json').write_text(json.dumps({'normal': normal, 'failed': failed}), encoding='utf-8')
        for i, original in enumerate(raw_rows + failures):
            detail = api('/api/v1/logs/detail?' + urllib.parse.urlencode({'device_id': device, 'source': source, 'offset': i * 1000}))
            check(f'raw_roundtrip_{i}', detail['raw'] == original)
            check(f'data_object_or_null_{i}', detail['data'] is None or isinstance(detail['data'], dict))
            if i < len(bodies):
                remaining = {k: v for k, v in bodies[i].items() if k not in {'mth','result','err','reason','carrier_id','carrier','port_id','node','name'}}
                check(f'remaining_json_{i}', detail['data'] == remaining)
            else:
                check(f'failure_reason_{i}', detail['storage_status'] == 'failed' and bool(detail['failure_reason']))
        query = {'from': '2030-01-01T00:00:00Z', 'to': '2030-01-01T00:00:01Z', 'device_ids': [device], 'limit': 2}
        rows = []
        for _ in range(10):
            page = api('/api/v1/logs/search', query)
            check('list_excludes_body', all('raw' not in row and 'data' not in row for row in page['rows']))
            rows.extend(page['rows'])
            if page['next_cursor'] is None:
                break
            query['cursor'] = page['next_cursor']
        check('cursor_ties_no_loss_or_duplicate', [row['offset'] for row in rows] == list(reversed(range(0, len(raw_rows)*1000, 1000))))
        query.pop('cursor', None)
        query['limit'] = 50
        cases = [
            ('escaped_like_percent_underscore', {'text': 'literal%_'}, [0]),
            ('unescaped_json_string_search', {'text': 'quote" slash\\ 한국어'}, [0]),
            ('keys_excluded_from_text_search', {'text': 'unique_key_only'}, []),
            ('numbers_excluded_from_text_search', {'text': '987654321'}, []),
            ('info_result_fail_is_error', {'only_errors': True}, [0]),
            ('identifier_exact', {'carrier_id': {'value': 'C_%ONE', 'match': 'exact'}}, [0]),
            ('identifier_prefix_literal', {'carrier_id': {'value': 'C_%', 'match': 'prefix'}}, [0]),
            ('typed_native_numeric_filter', {'data': [{'path': 'core_heat', 'op': '>=', 'value': 70}]}, [0]),
            ('typed_native_string_filter', {'data': [{'path': 'phase', 'op': '=', 'value': 'start'}]}, [1000]),
            ('to_boundary_excluded', {'to': at}, []),
            ('from_boundary_included', {'from': at}, list(reversed(range(0, len(raw_rows)*1000, 1000)))),
        ]
        for name, extra, offsets in cases:
            page = api('/api/v1/logs/search', {**query, **extra})
            check(name, [row['offset'] for row in page['rows']] == offsets)
        old_query = urllib.parse.urlencode({'deviceId': device, 'from': query['from'], 'to': query['to'], 'limit': 50})
        legacy = api('/api/v1/logs?' + old_query)
        check('existing_get_restores_raw_and_data', all(row['raw'] == raw_rows[row['offset']//1000] and isinstance(row['dataJson'], dict) for row in legacy['items']) and len(legacy['items']) == len(raw_rows))
        context = api('/api/v1/logs/context?' + urllib.parse.urlencode({'deviceId': device, 'source': source, 'offset': 0, 'before': 0, 'after': 0}))
        (private / 'context.json').write_text(json.dumps(context, ensure_ascii=False), encoding='utf-8')
        check('existing_context_restores_raw', context['anchor']['raw'] == raw_rows[0]
              and json.loads(context['anchor']['dataJson']) == bodies[0])
        again_status, _ = http('POST', API + '/api/v1/logs', payload, 'application/x-ndjson')
        check('retry_accepted', again_status == 200)
        time.sleep(2)
        counts = [int(ch(f'SELECT count() AS n FROM {table} FINAL WHERE device_id={{device:String}}', device=device)[0]['n']) for table in ('logs_v2', 'log_failures')]
        check('final_deduplicates_both_tables', counts == [len(raw_rows), len(failures)])
        columns = ch("SELECT name,default_kind FROM system.columns WHERE database='oht' AND table='logs_v2' AND name IN ('raw','raw_input','data_input','data_json','data')")
        kinds = {r['name']: r['default_kind'] for r in columns}
        check('raw_not_physically_stored', kinds == {'raw': 'ALIAS', 'raw_input': 'EPHEMERAL', 'data_input': 'EPHEMERAL', 'data_json': 'ALIAS', 'data': 'MATERIALIZED'})
        report['passed'] = True
        report['normal_rows'] = normal
        report['failure_rows'] = failed
    except Exception as error:
        report['passed'] = False
        report['error'] = str(error)
        raise
    finally:
        target = ROOT / os.getenv('OHT_BENCH_OUTPUT', 'bench/results/STO-403/native-pipeline.json')
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(report, indent=2), encoding='utf-8')
        print('RESULT ' + str(target), flush=True)


if __name__ == '__main__':
    main()
