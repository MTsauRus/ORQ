"""합성 LB 시험 수신기. 원문을 저장/출력하지 않고 길이·해시·연결만 관측한다."""
from __future__ import annotations

import argparse
import hashlib
import json
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit


class ProbeServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, address, identity):
        super().__init__(address, ProbeHandler)
        self.identity = identity
        self.events = []
        self.mode = 'ok'
        self.connection_number = 0
        self.lock = threading.Lock()


class ProbeHandler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def setup(self):
        super().setup()
        with self.server.lock:
            self.server.connection_number += 1
            self.connection_id = self.server.connection_number

    def log_message(self, *args):
        pass

    def read_body(self):
        if self.headers.get('Transfer-Encoding', '').lower() == 'chunked':
            chunks = []
            while True:
                size = int(self.rfile.readline().split(b';')[0], 16)
                if size == 0:
                    while self.rfile.readline() != b'\r\n':
                        pass
                    return b''.join(chunks)
                chunks.append(self.rfile.read(size))
                if self.rfile.read(2) != b'\r\n':
                    raise ValueError('invalid chunk framing')
        return self.rfile.read(int(self.headers.get('Content-Length', 0)))

    def respond(self, status, payload, extra=None):
        data = json.dumps(payload, separators=(',', ':')).encode()
        try:
            self.send_response(status)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(data)))
            for k, v in (extra or {}).items():
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True

    def do_GET(self):
        if self.path == '/__events':
            with self.server.lock:
                snapshot = list(self.server.events)
            self.respond(200, snapshot)
        else:
            self.process(b'')

    def do_POST(self):
        body = self.read_body()
        if self.path == '/__control':
            command = json.loads(body)
            with self.server.lock:
                self.server.mode = command.get('mode', 'ok')
                if command.get('reset'):
                    self.server.events.clear()
            self.respond(200, {'ok': True})
        else:
            self.process(body)

    def process(self, body):
        parsed = urlsplit(self.path)
        event = {'node': self.server.identity, 'method': self.command,
                 'path': parsed.path, 'query': parsed.query,
                 'length': len(body), 'sha256': hashlib.sha256(body).hexdigest(),
                 'content_type': self.headers.get('Content-Type'),
                 'encoding': self.headers.get('Content-Encoding'),
                 'connection': self.connection_id,
                 'probe': self.headers.get('X-Probe-Id', '')}
        with self.server.lock:
            self.server.events.append(event)
            mode = self.server.mode
        if mode == 'drop':
            self.close_connection = True
            self.connection.shutdown(socket.SHUT_RDWR)
            return
        if mode == 'delay':
            time.sleep(5)
        if mode == '503':
            self.respond(503, {'error': 'KAFKA_UNAVAILABLE'}, {'Retry-After': '5'})
        else:
            self.respond(200, event)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--port', type=int, default=8080)
    parser.add_argument('--id', required=True)
    args = parser.parse_args()
    ProbeServer(('0.0.0.0', args.port), args.id).serve_forever()


if __name__ == '__main__':
    main()
