"""OPS-806 runner_exporter: 가짜 실행기(127.0.0.1 임시 포트)로 지표 계약을 확인한다. 합성 값만 쓴다.

이 PC(Windows)에서 로컬 시험 HTTP 서버가 가끔 WinError 10014 로 실패한다. 바인딩을 한 번 다시 시도하고,
그래도 안 되면 실패가 아니라 skip 으로 처리한다.
"""
from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sys
import threading
import unittest
import urllib.error
import urllib.request

sys.path.insert(0, str(Path(__file__).resolve().parent))
import runner_exporter as rx  # noqa: E402


def start_server(case: unittest.TestCase, handler) -> ThreadingHTTPServer:
    last = None
    for _ in range(2):
        try:
            server = ThreadingHTTPServer(('127.0.0.1', 0), handler)
            break
        except OSError as e:      # WinError 10014 등 로컬 바인딩 실패
            last = e
    else:
        case.skipTest(f'cannot bind a local test server: {last}')
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    case.addCleanup(server.server_close)
    case.addCleanup(server.shutdown)
    return server


def fake_runner(state: dict):
    """state['status'], state['body'](bytes 또는 JSON 직렬화 대상)을 그대로 돌려준다."""
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            state.setdefault('paths', []).append(self.path)
            body = state['body']
            data = body if isinstance(body, bytes) else json.dumps(body).encode('utf-8')
            self.send_response(state.get('status', 200))
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *args):
            pass
    return Handler


def run(state='running', lines=2499, mb=0.6, run_id='run-20260101T000000Z-abcd', profile='peak', vehicles=3):
    return {'run': {'runId': run_id, 'state': state, 'reason': None, 'deviceId': 'TST-0001',
                    'params': {'vehicles': vehicles, 'profile': profile, 'speed': 1, 'durationSec': 60},
                    'startedAt': '2026-01-01T00:00:00.000Z', 'endedAt': None,
                    'progress': {'lines': lines, 'mb': mb, 'source': 'progress' if lines is not None else None,
                                 'byFile': None, 'updatedAt': '2026-01-01T00:00:10.000Z'}}}


def samples(text: str) -> dict[str, str]:
    out = {}
    for line in text.splitlines():
        if line and not line.startswith('#'):
            key, value = line.rsplit(' ', 1)
            out[key] = value
    return out


class ExporterTest(unittest.TestCase):
    def setUp(self):
        self.state = {'body': run()}
        server = start_server(self, fake_runner(self.state))
        self.url = f'http://127.0.0.1:{server.server_address[1]}'
        self.exporter = rx.Exporter(self.url, timeout=3)

    def test_running_run(self):
        text = self.exporter.collect()
        s = samples(text)
        self.assertEqual(self.state['paths'], ['/sim/v1/runs/current'])
        self.assertEqual(s['oht_sim_up'], '1')
        self.assertEqual(s['oht_sim_running'], '1')
        rid = 'run-20260101T000000Z-abcd'
        self.assertEqual(s[f'oht_sim_run_info{{run_id="{rid}",state="running",profile="peak"}}'], '1')
        self.assertEqual(s[f'oht_sim_vehicles{{run_id="{rid}"}}'], '3')
        self.assertEqual(s[f'oht_sim_lines_total{{run_id="{rid}"}}'], '2499')
        self.assertEqual(s[f'oht_sim_bytes_total{{run_id="{rid}"}}'], '600000')     # 0.6 MB × 1e6
        self.assertEqual(s['oht_sim_scrape_errors_total'], '0')

    def test_finished_run_is_not_running(self):
        self.state['body'] = run(state='finished', lines=10000, mb=2.35)
        s = samples(self.exporter.collect())
        self.assertEqual(s['oht_sim_running'], '0')
        self.assertIn('oht_sim_run_info{run_id="run-20260101T000000Z-abcd",state="finished",profile="peak"}', s)
        self.assertEqual(s['oht_sim_bytes_total{run_id="run-20260101T000000Z-abcd"}'], '2350000')

    def test_null_progress_is_omitted_not_zero(self):
        self.state['body'] = run(lines=None, mb=None)
        text = self.exporter.collect()
        self.assertNotIn('oht_sim_lines_total{', text)
        self.assertNotIn('oht_sim_bytes_total{', text)
        self.assertIn('# TYPE oht_sim_lines_total counter', text)
        self.assertEqual(samples(text)['oht_sim_running'], '1')
        body = run()
        body['run']['progress'] = None                      # progress 자체가 null 이어도 같다
        self.state['body'] = body
        text = self.exporter.collect()
        self.assertNotIn('oht_sim_lines_total{', text)
        self.assertEqual(samples(text)['oht_sim_up'], '1')

    def test_no_run_history(self):
        self.state['body'] = {'run': None}
        s = samples(self.exporter.collect())
        self.assertEqual((s['oht_sim_up'], s['oht_sim_running']), ('1', '0'))
        self.assertFalse([k for k in s if k.startswith('oht_sim_run_info')])

    def test_down_and_invalid_json_count_errors(self):
        self.state['status'] = 503
        self.state['body'] = {'error': 'x'}
        s = samples(self.exporter.collect())
        self.assertEqual(s['oht_sim_up'], '0')
        self.assertNotIn('oht_sim_running', s)
        self.assertEqual(s['oht_sim_scrape_errors_total'], '1')
        self.state['status'] = 200
        self.state['body'] = b'not json'
        self.assertEqual(samples(self.exporter.collect())['oht_sim_scrape_errors_total'], '2')
        self.state['body'] = {'unexpected': 1}
        self.assertEqual(samples(self.exporter.collect())['oht_sim_up'], '0')
        self.state['body'] = run()
        s = samples(self.exporter.collect())
        self.assertEqual((s['oht_sim_up'], s['oht_sim_scrape_errors_total']), ('1', '3'))

    def test_unreachable_runner(self):
        exporter = rx.Exporter('http://127.0.0.1:1', timeout=1)
        s = samples(exporter.collect())
        self.assertEqual((s['oht_sim_up'], s['oht_sim_scrape_errors_total']), ('0', '1'))

    def test_label_escaping(self):
        self.state['body'] = run(run_id='run-"x"\\y\nz', profile='pe"ak')
        text = self.exporter.collect()
        self.assertIn('oht_sim_run_info{run_id="run-\\"x\\"\\\\y\\nz",state="running",profile="pe\\"ak"} 1', text)
        self.assertEqual(len([ln for ln in text.splitlines() if ln.startswith('oht_sim_run_info')]), 1)

    def test_type_lines(self):
        text = self.exporter.collect()
        for name in ('oht_sim_lines_total', 'oht_sim_bytes_total', 'oht_sim_scrape_errors_total'):
            self.assertIn(f'# TYPE {name} counter\n', text)
        for name in ('oht_sim_up', 'oht_sim_running', 'oht_sim_run_info', 'oht_sim_vehicles'):
            self.assertIn(f'# TYPE {name} gauge\n', text)

    def test_http_endpoint(self):
        server = start_server(self, rx.make_handler(self.exporter))
        base = f'http://127.0.0.1:{server.server_address[1]}'
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(base + '/metrics', timeout=5) as resp:
            self.assertEqual(resp.headers['Content-Type'], rx.CONTENT_TYPE)
            self.assertIn('oht_sim_up 1', resp.read().decode('utf-8'))
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            opener.open(base + '/other', timeout=5)
        self.assertEqual(ctx.exception.code, 404)
        ctx.exception.close()


class ParseTest(unittest.TestCase):
    def test_rejects_bad_shapes(self):
        for payload in ([], {'run': 'x'}, {'run': {'state': 'running'}}, {'run': {'runId': 'r', 'state': 5}}):
            with self.subTest(payload=payload), self.assertRaises(rx.RunnerError):
                rx.parse_current(payload)

    def test_ignores_bad_numbers(self):
        body = run(lines=True, mb=-1)
        body['run']['params']['vehicles'] = '3'
        r = rx.parse_current(body)
        self.assertEqual((r['lines'], r['bytes'], r['vehicles']), (None, None, None))


if __name__ == '__main__':
    unittest.main()
