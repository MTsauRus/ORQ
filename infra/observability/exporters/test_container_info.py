"""OPS-806 container_info: 파싱 · 형식 · 캐시는 가짜 응답으로, unix socket 경로는 AF_UNIX 가 있는 곳에서만 확인한다.

합성 ID · 이름만 쓴다. Windows 에는 AF_UNIX 가 없어 socket 시험은 skip 된다. 로컬 HTTP 서버가 WinError 10014 로
바인딩에 실패하면 한 번 다시 시도하고, 그래도 안 되면 skip 한다.
"""
from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import socketserver
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request

sys.path.insert(0, str(Path(__file__).resolve().parent))
import container_info as ci  # noqa: E402

ID_A = 'a' * 64
ID_B = '0123456789abcdef' * 4


def container(cid, name, labels=None, state='running', **extra):
    return {'Id': cid, 'Names': [name], 'Image': 'img', 'Command': 'secret --token x', 'State': state,
            'Labels': labels or {}, 'Mounts': [{'Source': '/host/data/raw'}], **extra}


SAMPLE = [
    container(ID_A, '/qa915-a-ns-g01-agent-0001-1', {
        'com.docker.compose.project': 'qa915-a-ns-g01', 'com.docker.compose.service': 'agent-0001',
        'oht.qa915.device': 'TST-0001', 'oht.qa915.namespace': 'ns', 'com.docker.compose.config-hash': 'deadbeef',
        'secret.label': 'should-not-leak'}),
    container(ID_B, '/oht-lb-backend-1', {'com.docker.compose.project': 'oht-lb',
                                          'com.docker.compose.service': 'backend'}),
    container('c' * 64, '/stopped', state='exited'),
    container('not-an-id', '/weird'),
    'garbage',
]


class ParseRenderTest(unittest.TestCase):
    def test_parse_keeps_only_three_labels(self):
        rows = ci.parse_containers(SAMPLE)
        self.assertEqual(rows, [
            {'id': '/docker/' + ID_B, 'container': 'oht-lb-backend-1', 'compose_project': 'oht-lb',
             'compose_service': 'backend', 'device': ''},
            {'id': '/docker/' + ID_A, 'container': 'qa915-a-ns-g01-agent-0001-1', 'compose_project': 'qa915-a-ns-g01',
             'compose_service': 'agent-0001', 'device': 'TST-0001'},
        ])

    def test_render(self):
        text = ci.render(True, ci.parse_containers(SAMPLE), 2)
        self.assertIn(f'oht_container_info{{id="/docker/{ID_A}",container="qa915-a-ns-g01-agent-0001-1",'
                      'compose_project="qa915-a-ns-g01",compose_service="agent-0001",device="TST-0001"} 1\n', text)
        self.assertIn('# TYPE oht_container_info gauge\n', text)
        self.assertIn('oht_container_info_up 1\n', text)
        self.assertIn('# TYPE oht_container_info_scrape_errors_total counter\n', text)
        self.assertIn('oht_container_info_scrape_errors_total 2\n', text)
        for leak in ('should-not-leak', 'secret', 'config-hash', '/host/data', 'namespace', 'stopped', 'weird'):
            self.assertNotIn(leak, text)

    def test_escaping(self):
        rows = ci.parse_containers([container(ID_A, '/x', {'com.docker.compose.project': 'p"q\\r\ns'})])
        self.assertIn('compose_project="p\\"q\\\\r\\ns"', ci.render(True, rows, 0))

    def test_rejects_non_list(self):
        with self.assertRaises(ci.DockerError):
            ci.parse_containers({'message': 'x'})


class ExporterTest(unittest.TestCase):
    def test_cache_up_down_and_errors(self):
        now = [100.0]
        calls = []
        responses = [SAMPLE, ci.DockerError('down'), SAMPLE]

        def fetch():
            calls.append(1)
            r = responses.pop(0)
            if isinstance(r, Exception):
                raise r
            return r

        ex = ci.Exporter(fetch=fetch, clock=lambda: now[0], cache_sec=15)
        first = ex.collect()
        self.assertIn('oht_container_info_up 1', first)
        now[0] += 14.9
        self.assertEqual(ex.collect(), first)                 # cached: no second Docker call
        self.assertEqual(len(calls), 1)
        now[0] += 0.2
        down = ex.collect()
        self.assertIn('oht_container_info_up 0', down)
        self.assertIn('oht_container_info_scrape_errors_total 1', down)
        self.assertNotIn('oht_container_info{', down)
        now[0] += 15
        again = ex.collect()
        self.assertIn('oht_container_info_up 1', again)
        self.assertIn('oht_container_info_scrape_errors_total 1', again)
        self.assertEqual(len(calls), 3)

    def test_list_containers_with_fake_connection(self):
        seen = {}

        class FakeResp:
            status = 200

            def read(self, n):
                return json.dumps(SAMPLE).encode('utf-8')

        class FakeConn:
            def __init__(self, path, timeout):
                seen['path'], seen['timeout'] = path, timeout

            def request(self, method, url, headers=None):
                seen['req'] = (method, url)

            def getresponse(self):
                return FakeResp()

            def close(self):
                seen['closed'] = True

        data = ci.list_containers('/run/fake.sock', 2.0, connection_factory=FakeConn)
        self.assertEqual(seen, {'path': '/run/fake.sock', 'timeout': 2.0, 'req': ('GET', '/containers/json?all=0'),
                                'closed': True})
        self.assertEqual(len(ci.parse_containers(data)), 2)

    def test_list_containers_errors(self):
        class Refused:
            def __init__(self, *a, **k):
                pass

            def request(self, *a, **k):
                raise ConnectionRefusedError('nope')

            def close(self):
                pass

        with self.assertRaises(ci.DockerError):
            ci.list_containers('/x', connection_factory=Refused)

    def test_http_endpoint(self):
        ex = ci.Exporter(fetch=lambda: SAMPLE)
        server = None
        for _ in range(2):
            try:
                server = ci.serve(ex, '127.0.0.1', 0)
                break
            except OSError as e:
                last = e
        if server is None:
            self.skipTest(f'cannot bind a local test server: {last}')
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        base = f'http://127.0.0.1:{server.server_address[1]}'
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(base + '/metrics', timeout=5) as resp:
            self.assertEqual(resp.headers['Content-Type'], ci.CONTENT_TYPE)
            self.assertIn('device="TST-0001"', resp.read().decode('utf-8'))
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            opener.open(base + '/', timeout=5)
        self.assertEqual(ctx.exception.code, 404)
        ctx.exception.close()


@unittest.skipUnless(hasattr(socketserver, 'UnixStreamServer'), 'AF_UNIX not available on this platform')
class UnixSocketTest(unittest.TestCase):
    def test_round_trip_over_unix_socket(self):
        tmp = tempfile.mkdtemp()
        path = os.path.join(tmp, 'docker.sock')
        seen = []

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                seen.append(self.path)
                data = json.dumps(SAMPLE).encode('utf-8')
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def address_string(self):
                return 'unix'

            def log_message(self, *args):
                pass

        class Server(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
            daemon_threads = True

        server = Server(path, Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(lambda: (server.shutdown(), server.server_close(), os.unlink(path), os.rmdir(tmp)))
        text = ci.Exporter(socket_path=path).collect()
        self.assertEqual(seen, ['/containers/json?all=0'])
        self.assertIn('oht_container_info_up 1', text)
        self.assertIn(f'id="/docker/{ID_A}"', text)

    def test_missing_socket_is_down(self):
        text = ci.Exporter(socket_path='/nonexistent/docker.sock').collect()
        self.assertIn('oht_container_info_up 0', text)
        self.assertIn('oht_container_info_scrape_errors_total 1', text)


if __name__ == '__main__':
    unittest.main()
