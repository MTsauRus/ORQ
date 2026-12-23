"""Independent synthetic REST/SSE/type-contract checks for native JSON storage.

Uses a fresh device ID, adds data through HTTP/Kafka, and never deletes data.
Actual responses are kept under data/. The public report contains checks only.
Run with the existing uv venv interpreter and --node pointing to Node.js.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
from pathlib import Path
import shutil
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parents[2]
PROMOTED = {'mth', 'result', 'err', 'reason', 'carrier_id', 'carrier', 'port_id', 'node', 'name'}


def iso(value):
    return value.isoformat(timespec='milliseconds').replace('+00:00', 'Z')


class Stream:
    def __init__(self, base, device):
        request = urllib.request.Request(base + '/api/v1/logs/stream?' + urllib.parse.urlencode({'deviceId': device}),
                                         headers={'Accept': 'text/event-stream'})
        self.response = urllib.request.urlopen(request, timeout=15)

    def event(self, wanted):
        deadline = time.monotonic() + 20
        name, data = '', []
        while time.monotonic() < deadline:
            line = self.response.readline().decode('utf-8').rstrip('\r\n')
            if not line:
                if name in ('stream_error', 'resync_required'):
                    raise AssertionError('unexpected SSE event: ' + name)
                if name == wanted:
                    return json.loads('\n'.join(data))
                name, data = '', []
            elif line.startswith('event:'):
                name = line[6:].strip()
            elif line.startswith('data:'):
                data.append(line[5:].strip())
        raise TimeoutError('SSE ' + wanted)

    def close(self):
        self.response.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--base-url', default=os.getenv('OHT_BENCH_API', 'http://127.0.0.1:19080'))
    parser.add_argument('--node', default=os.getenv('OHT_BENCH_NODE') or shutil.which('node'))
    parser.add_argument('--output', default='bench/results/STO-403/native-contract.json')
    args = parser.parse_args()
    if not args.node:
        parser.error('--node is required when Node.js is not on PATH')
    run = uuid.uuid4().hex[:10]
    private = ROOT / 'data/scratch/STO-403' / ('contract-' + run)
    private.mkdir(parents=True, exist_ok=True)
    report = {'run': run, 'base_url': args.base_url,
              'scope': 'independent synthetic HTTP -> Kafka -> native JSON -> REST/SSE -> frontend validator',
              'checks': [], 'passed': False}
    streams = []

    def check(name, passed):
        report['checks'].append({'name': name, 'pass': bool(passed)})
        print(('PASS ' if passed else 'FAIL ') + name, flush=True)
        if not passed:
            raise AssertionError(name)

    def http(path, body=None, content_type='application/json'):
        encoded = body if isinstance(body, bytes) else json.dumps(body, ensure_ascii=False).encode() if body is not None else None
        request = urllib.request.Request(args.base_url + path, data=encoded, headers={'Content-Type': content_type})
        try:
            response = urllib.request.urlopen(request, timeout=20)
        except urllib.error.HTTPError as error:
            response = error
        with response:
            data = response.read()
            return response.status, json.loads(data)

    def api(path, body=None):
        status, value = http(path, body)
        if status != 200:
            (private / 'last-error.json').write_text(json.dumps(value, ensure_ascii=False), encoding='utf-8')
            raise AssertionError(f'{path.split("?")[0]} returned {status}')
        return value

    device = 'CONTRACT-' + run
    source = f'{device}/SideLogger/SIDEA_20300101_00.jsonl'
    now = dt.datetime.now(dt.timezone.utc).replace(microsecond=123000)
    at = iso(now)
    query = {'from': iso(now - dt.timedelta(seconds=10)), 'to': iso(now + dt.timedelta(minutes=2)),
             'device_ids': [device], 'limit': 50}
    cases = [
        ('MOT', 'NUDGE', {'mth': 'SyntheticNudge', 'axis': 'Wheel', 'kind': 'step', 'target': None, 'carrier_id': 'ONLY_ID'}, 'known'),
        ('MOT', 'NUDGE', {'mth': 'SyntheticNudge', 'axis': 'Wheel', 'kind': 'step'}, 'known'),
        ('HTH', 'VITALS', {'mth': 'SyntheticHealth', 'core_heat': 30.5, 'pcb_heat': 40.5,
         'drive_heat': {'fore_wheel': 60.5, 'aft_wheel': 61.5, 'hoist': 75.5, 'slide': 20.5, 'rotate': 21.5},
         'torque_top': {'wheel': 5.5, 'hoist': 6.5}, 'rail_volts': 48.0, 'core_load': 25.5,
         'ram_left_mb': 1024, 'store_left_gb': 10.5, 'driving': True, 'extra': {'empty': {}, 'nil': None}}, 'known'),
        ('MGT', 'WRITE_STATS', {'mth': 'SyntheticMetric', 'every_s': 1,
         'loggers': [{'logger': 'SIDEA', 'lines': 3, 'bytes': 120}, {'logger': 'SIDEE', 'lines': 2, 'bytes': 80}],
         'line_sum': 5, 'byte_sum': 200}, 'known'),
        ('TRF', 'CLAW', {'mth': 'SyntheticClaw', 'item': 'synthetic', 'from': False, 'to': 'open'}, 'known'),
        ('SEQ', 'PUT_JOB', {'mth': 'SyntheticMismatch', 'phase': 10}, 'schema-mismatch'),
        ('FUTURE', 'NEW', {'mth': 'SyntheticFuture', 'nested': {'nil': None, 'empty': {}, 'mixed': [None, True, 'text', 1]}}, 'unknown'),
        ('SEQ', 'MOVE_JOB', {'mth': 'SyntheticDriving', 'phase': 'move', 'seq': ['GO'], 'tag_span': [1, -0.0]}, 'known'),
        ('SAF', 'STOP_SWITCH', {'mth': 'SyntheticStopSwitch', 'state': 'set', 'source': 'synthetic_panel'}, 'known'),
        ('ALM', 'DRIVER_FAULT', {'mth': 'SyntheticDriver', 'state': 'set', 'axis': 'synthetic_axis', 'code': '0x1234'}, 'known'),
        ('MGT', 'RESTART', {'mth': 'SyntheticRestart', 'phase': 'start', 'args': ['--synthetic']}, 'known'),
    ]
    raw_rows = [json.dumps({'time': at, 'lvl': 'INFO', 'grp': group, 'ev': event, 'data': body},
                           ensure_ascii=False, separators=(',', ':')) for group, event, body, _ in cases]

    def envelope(offset, raw, dev=device, src=source):
        return {'device_id': dev, 'source': '/logs/' + src, 'offset': offset, 'collected_at': at, 'raw': raw}

    def ingest(envelopes):
        payload = ('\n'.join(json.dumps(row, ensure_ascii=False) for row in envelopes) + '\n').encode()
        status, result = http('/api/v1/logs', payload, 'application/x-ndjson')
        if status != 200 or result.get('accepted') != len(envelopes):
            raise AssertionError('synthetic HTTP ingestion was not accepted')

    def wait_rows(path, expected):
        deadline = time.monotonic() + 45
        while True:
            page = api(path, query)
            if len(page['rows']) == expected:
                return page
            if time.monotonic() >= deadline:
                raise TimeoutError(path + ' expected row count')
            time.sleep(.25)

    def detail(offset, storage):
        return api('/api/v1/logs/detail?' + urllib.parse.urlencode({'device_id': device, 'source': source,
                                                                  'offset': offset, 'storage_status': storage}))

    try:
        ingest([envelope(i * 1000, raw) for i, raw in enumerate(raw_rows)])
        normal_page = wait_rows('/api/v1/logs/search', len(cases))
        check('normal_list_is_light_snake_case', all('raw' not in row and 'data' not in row and 'device_id' in row for row in normal_page['rows']))
        details = [detail(i * 1000, 'stored') for i in range(len(cases))]
        check('all_normal_details_restore_raw_and_remaining_objects', all(row['raw'] == raw_rows[i]
              and row['data'] == {k: v for k, v in cases[i][2].items() if k not in PROMOTED}
              for i, row in enumerate(details)))
        check('optional_missing_and_null_stay_distinct', details[0]['data']['target'] is None and 'target' not in details[1]['data'])
        check('nested_null_empty_objects_and_object_arrays_preserved', details[2]['data']['extra'] == {'empty': {}, 'nil': None}
              and details[3]['data']['loggers'] == cases[3][2]['loggers'])
        page = api('/api/v1/logs/search', {**query, 'data': [{'path': 'drive_heat.hoist', 'op': '>=', 'value': 70}]})
        check('nested_scalar_search_reaches_native_json', [row['offset'] for row in page['rows']] == [2000])
        for path in ('loggers', 'loggers.logger', 'drive_heat', 'tag_span'):
            status, error = http('/api/v1/logs/search', {**query, 'data': [{'path': path, 'op': '=', 'value': 'SIDEA'}]})
            check('reject_non_scalar_path_' + path.replace('.', '_'), status == 400 and error.get('error') == 'INVALID_QUERY')

        # The same identity deliberately exercises normal/failure selection without changing earlier data.
        failed_raw = json.dumps({'time': at, 'lvl': 'INFO', 'grp': 'MOT', 'ev': 'NUDGE',
                                'data': {'mth': 'SyntheticFailedNudge', 'axis': 'Wheel', 'kind': 'step', 'target': 777},
                                'extra_root': 'synthetic unsupported'}, separators=(',', ':'))
        malformed = '{synthetic malformed input'
        ingest([envelope(0, failed_raw), envelope(900000, malformed)])
        failed_page = wait_rows('/api/v1/logs/failures/search', 2)
        check('failure_list_is_separate_and_has_reason', all(row['storage_status'] == 'failed' and row['failure_reason']
              and 'raw' not in row and 'data' not in row for row in failed_page['rows']))
        stored_zero, failed_zero, invalid = detail(0, 'stored'), detail(0, 'failed'), detail(900000, 'failed')
        check('same_identity_detail_selects_requested_storage', stored_zero['raw'] == raw_rows[0]
              and failed_zero['raw'] == failed_raw and stored_zero['storage_status'] == 'stored'
              and failed_zero['storage_status'] == 'failed' and failed_zero['data']['target'] == 777)
        check('invalid_raw_and_reason_remain_readable', invalid['raw'] == malformed and invalid['data'] is None
              and invalid['parse_status'] == 'INVALID' and bool(invalid['failure_reason']))
        status, error = http('/api/v1/logs/detail?' + urllib.parse.urlencode({'device_id': device, 'source': source,
                                                                           'offset': 900000, 'storage_status': 'stored'}))
        check('wrong_storage_does_not_fall_back', status == 404 and error.get('error') == 'LOG_NOT_FOUND')
        context = api('/api/v1/logs/context?' + urllib.parse.urlencode({'deviceId': device, 'source': source, 'offset': 0, 'before': 0, 'after': 0}))
        check('context_keeps_full_json_and_normal_raw', context['anchor']['raw'] == raw_rows[0]
              and json.loads(context['anchor']['dataJson']) == cases[0][2])

        live_device = device + '-LIVE'
        live_source = f'{live_device}/SideLogger/SIDEA_20000101_00.jsonl'
        live_body = {'mth': 'SyntheticLive', 'phase': 'end', 'result': 'fail', 'carrier': 'LIVE-CARRIER',
                     'nested': {'nil': None, 'list': [1, 1.5, None]}, 'negative_zero': -0.0}
        live_raw = json.dumps({'time': '2000-01-01T00:00:00.123Z', 'lvl': 'INFO', 'grp': 'SEQ', 'ev': 'PUT_JOB', 'data': live_body}, separators=(',', ':'))
        stream = Stream(args.base_url, live_device)
        streams.append(stream)
        ready = stream.event('ready')
        check('sse_ready_contract', ready['pollIntervalMillis'] == 2000 and ready['durableResume'] is False
              and stream.response.headers.get_content_type() == 'text/event-stream')
        report['sse_transfer_encoding'] = stream.response.headers.get('Transfer-Encoding')
        started = time.monotonic()
        ingest([envelope(0, live_raw, live_device, live_source)])
        live = stream.event('log')
        report['observed_sse_delivery_ms'] = round((time.monotonic() - started) * 1000)
        check('sse_new_storage_delivers_old_event_with_full_object_and_raw', live['deviceId'] == live_device
              and live['eventTime'].startswith('2000-01-01') and live['raw'] == live_raw
              and isinstance(live['dataJson'], dict) and live['dataJson'] == live_body)
        stream.close()
        streams.remove(stream)

        fixture = {'normal_page': normal_page, 'failed_page': failed_page, 'details': details,
                   'failed_detail': failed_zero, 'invalid': invalid, 'context': context, 'sse': live,
                   'expected_kinds': [case[3] for case in cases]}
        fixture_path = private / 'actual-responses.json'
        fixture_path.write_text(json.dumps(fixture, ensure_ascii=False), encoding='utf-8')
        # Execute the browser's real validator on actual HTTP responses, not a duplicate schema.
        script = """
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import ts from 'typescript';
function moduleUrl(url) {
  const source = readFileSync(url, 'utf8');
  const compiled = ts.transpileModule(source, { compilerOptions: { target: ts.ScriptTarget.ES2023, module: ts.ModuleKind.ESNext } }).outputText;
  const linked = compiled.replace(/from ['"](\\.[^'"]+)['"]/g, (_, path) => `from '${moduleUrl(new URL(path.endsWith('.ts') ? path : `${path}.ts`, url))}'`);
  return `data:text/javascript;base64,${Buffer.from(linked).toString('base64')}`;
}
const { parseLogSearchResponse, parseLogDetail } = await import(moduleUrl(new URL('./src/types/log-validation.ts', 'file://' + process.cwd().replaceAll('\\\\', '/') + '/')));
const fixture = JSON.parse(readFileSync(process.env.CONTRACT_FIXTURE, 'utf8'));
assert.equal(parseLogSearchResponse(fixture.normal_page).rows.length, fixture.details.length);
assert.equal(parseLogSearchResponse(fixture.failed_page).rows.length, 2);
fixture.details.forEach((row, i) => assert.equal(parseLogDetail(row).kind, fixture.expected_kinds[i], row.type));
assert.equal(parseLogDetail(fixture.failed_detail).row.storage_status, 'failed');
assert.equal(parseLogDetail(fixture.invalid).kind, 'invalid');
assert.equal(Object.is(fixture.details[7].data.tag_span[1], -0), true);
console.log('Actual frontend parser accepted known, unknown, mismatch, invalid, nullable and tuple responses.');
"""
        environment = {**os.environ, 'CONTRACT_FIXTURE': str(fixture_path)}
        result = subprocess.run([args.node, '--input-type=module', '-'], input=script, text=True,
                                cwd=ROOT / 'frontend', env=environment, capture_output=True, timeout=30)
        (private / 'frontend-validation.txt').write_text(result.stdout + result.stderr, encoding='utf-8')
        check('actual_http_responses_pass_frontend_runtime_validation', result.returncode == 0)
        report['synthetic_types'] = sorted({group + '/' + event for group, event, _, _ in cases})
        report['normal_rows'] = len(cases)
        report['failure_rows'] = 2
        report['passed'] = True
    except Exception as error:
        report['error'] = str(error)
        raise
    finally:
        for stream in streams:
            stream.close()
        target = ROOT / args.output
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(report, indent=2) + '\n', encoding='utf-8')
        print('RESULT ' + str(target), flush=True)


if __name__ == '__main__':
    main()
