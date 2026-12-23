"""QA-916 query_traffic: 가짜 LB(127.0.0.1 임시 포트)로 요청 모양과 "응답 본문을 남기지 않음"을 확인한다. 합성 값만 쓴다.

이 PC(Windows)에서 로컬 시험 HTTP 서버가 가끔 WinError 10014 로 실패하면 skip 으로 처리한다.
"""
from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sys
import threading
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import query_traffic as qt  # noqa: E402

MARKER = 'FAKE-RAW-LINE'


class FakeLB(BaseHTTPRequestHandler):
    seen: list = []
    busy = False

    def log_message(self, *a):
        pass

    def reply(self, status, body=MARKER.encode()):
        self.send_response(status)
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = self.path.split('?')[0]
        FakeLB.seen.append(('GET', path, None))
        if path == '/api/v1/logs/stream':
            self.send_response(200)
            self.send_header('Content-Type', 'text/event-stream')
            self.send_header('Connection', 'close')
            self.end_headers()
            self.wfile.write(f'event:log\ndata:{MARKER}\n\n'.encode())
            return
        self.reply(200)

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        FakeLB.seen.append(('POST', self.path, body))
        self.reply(503 if FakeLB.busy else 200)


class QueryTrafficTest(unittest.TestCase):
    def setUp(self):
        FakeLB.seen, FakeLB.busy = [], False
        try:
            self.server = ThreadingHTTPServer(('127.0.0.1', 0), FakeLB)
        except OSError as e:
            self.skipTest(f'cannot bind a local test server: {e}')
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.base = f'http://127.0.0.1:{self.server.server_port}'
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)

    def test_mixes_all_routes_and_keeps_no_response_body(self):
        result = qt.run(self.base, seconds=1.0, rps=40, workers=2, sse=1, window=60)
        routes = {(m, p) for m, p, _ in FakeLB.seen}
        self.assertLessEqual({('GET', '/api/v1/logs'), ('GET', '/api/v1/logs/summary'), ('POST', '/api/v1/logs/search'),
                              ('POST', '/api/v1/logs/search/legacy'), ('GET', '/api/v1/logs/stream')}, routes)
        for kind in qt.KINDS:
            self.assertGreater(result['requests'][kind]['status']['200'], 0, kind)
            self.assertIn('p95Ms', result['requests'][kind])
        self.assertGreaterEqual(result['sseEvents'], 1)
        self.assertNotIn(MARKER, json.dumps(result))

    def test_search_body_uses_recent_window(self):
        qt.run(self.base, seconds=0.3, rps=40, workers=1, sse=0, window=60)
        bodies = [b for _, _, b in FakeLB.seen if b]
        self.assertTrue(bodies)
        self.assertEqual(set(bodies[0]), {'from', 'to', 'limit'})
        self.assertLess(bodies[0]['from'], bodies[0]['to'])

    def test_rejections_are_counted_not_raised(self):
        FakeLB.busy = True
        result = qt.run(self.base, seconds=0.3, rps=40, workers=1, sse=0, window=60)
        self.assertGreater(result['requests']['search']['status']['503'], 0)

    def test_unreachable_server_is_counted(self):
        result = qt.run('http://127.0.0.1:1', seconds=0.2, rps=20, workers=1, sse=0, window=60)
        self.assertTrue(all(code != '200' for row in result['requests'].values() for code in row['status']))


if __name__ == '__main__':
    unittest.main()
