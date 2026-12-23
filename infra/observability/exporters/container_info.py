#!/usr/bin/env python3
"""OPS-806 · 컨테이너 ID → 이름 대응표를 Prometheus 지표로 내보낸다. 표준 라이브러리만 쓴다.

Docker Desktop(containerd 이미지 저장소)의 cAdvisor 는 series 에 `id="/docker/<전체 컨테이너 ID>"` 만 붙이고
이름 · Compose 라벨을 붙이지 않는다. 이 exporter 가 같은 id 로 이름을 내보내면 PromQL 에서 join 할 수 있다.
  예) container_memory_working_set_bytes * on(id) group_left(container, compose_project, compose_service, device)
      oht_container_info

긁힐 때(결과 15초 캐시) Docker Engine API 를 unix socket 으로 한 번 부른다: GET /containers/json?all=0 (실행 중만).
내보내는 지표 (text format 0.0.4, GET /metrics):
  oht_container_info{id="/docker/<Id>",container,compose_project,compose_service,device} 1
  oht_container_info_up                    1 = 마지막 Docker 조회 성공, 0 = 실패
  oht_container_info_scrape_errors_total   Docker 조회 실패 누적(counter)

복사하는 라벨은 com.docker.compose.project · com.docker.compose.service · oht.qa915.device 셋뿐이다.
그 밖의 라벨 · 환경변수 · 명령줄 · 마운트는 읽어도 내보내지 않는다(대외비 경로 · 비밀값이 섞일 수 있음).

사용: python -I container_info.py --docker-socket /var/run/docker.sock --port 9188
      (socket 은 읽기 전용으로 마운트한다. 이 프로그램은 GET 하나만 보낸다.)
"""
from __future__ import annotations

import argparse
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import re
import signal
import socket
import sys
import threading
import time

DEFAULT_SOCKET = '/var/run/docker.sock'
LIST_PATH = '/containers/json?all=0'
CACHE_SEC = 15.0
DEFAULT_TIMEOUT = 5.0
MAX_RESPONSE_BYTES = 64 << 20     # 2,000+ 컨테이너 목록도 수 MB. 넘으면 오류로 본다.
CONTENT_TYPE = 'text/plain; version=0.0.4; charset=utf-8'
ID_RE = re.compile(r'^[0-9a-f]{64}$')
COPIED_LABELS = (
    ('compose_project', 'com.docker.compose.project'),
    ('compose_service', 'com.docker.compose.service'),
    ('device', 'oht.qa915.device'),
)


class DockerError(Exception):
    """Docker Engine API 에 닿지 않았거나 응답 형식이 다르다."""


class UnixHTTPConnection(http.client.HTTPConnection):
    """HTTP/1.1 over a unix domain socket (Docker Engine API)."""

    def __init__(self, socket_path: str, timeout: float = DEFAULT_TIMEOUT):
        super().__init__('localhost', timeout=timeout)
        self.socket_path = socket_path

    def connect(self):
        family = getattr(socket, 'AF_UNIX', None)
        if family is None:
            raise OSError('AF_UNIX sockets are not available on this platform')
        sock = socket.socket(family, socket.SOCK_STREAM)
        sock.settimeout(self.timeout)
        try:
            sock.connect(self.socket_path)
        except OSError:
            sock.close()
            raise
        self.sock = sock


def escape_label(value) -> str:
    return str(value).replace('\\', '\\\\').replace('"', '\\"').replace('\n', '\\n')


def list_containers(socket_path: str, timeout: float = DEFAULT_TIMEOUT, connection_factory=UnixHTTPConnection):
    conn = connection_factory(socket_path, timeout=timeout)
    try:
        conn.request('GET', LIST_PATH, headers={'Host': 'docker', 'Accept': 'application/json'})
        resp = conn.getresponse()
        body = resp.read(MAX_RESPONSE_BYTES + 1)
        status = resp.status
    except (OSError, http.client.HTTPException) as e:
        raise DockerError(f'docker API unreachable: {e}') from None
    finally:
        conn.close()
    if status != 200:
        raise DockerError(f'docker API HTTP {status}')
    if len(body) > MAX_RESPONSE_BYTES:
        raise DockerError('docker API response too large')
    try:
        return json.loads(body.decode('utf-8'))
    except ValueError:
        raise DockerError('docker API response is not JSON') from None


def parse_containers(payload) -> list[dict]:
    """`/containers/json` 응답 → [{id, container, compose_project, compose_service, device}]. 필요한 값만 남긴다."""
    if not isinstance(payload, list):
        raise DockerError('docker API response is not a list')
    rows = []
    for item in payload:
        if not isinstance(item, dict):
            continue
        cid = item.get('Id')
        if not isinstance(cid, str) or not ID_RE.match(cid):
            continue
        state = item.get('State')
        if isinstance(state, str) and state != 'running':
            continue
        names = item.get('Names')
        name = names[0] if isinstance(names, list) and names and isinstance(names[0], str) else ''
        raw_labels = item.get('Labels') if isinstance(item.get('Labels'), dict) else {}
        row = {'id': '/docker/' + cid, 'container': name[1:] if name.startswith('/') else name}
        for out_key, docker_key in COPIED_LABELS:
            value = raw_labels.get(docker_key)
            row[out_key] = value if isinstance(value, str) else ''
        rows.append(row)
    rows.sort(key=lambda r: (r['container'], r['id']))
    return rows


def render(up: bool, rows: list[dict], errors: int) -> str:
    out = ['# HELP oht_container_info Running container id (as cAdvisor labels it) to name and compose labels.',
           '# TYPE oht_container_info gauge']
    for r in rows:
        labels = ','.join(f'{k}="{escape_label(r[k])}"'
                          for k in ('id', 'container', 'compose_project', 'compose_service', 'device'))
        out.append(f'oht_container_info{{{labels}}} 1')
    out += ['# HELP oht_container_info_up Last Docker Engine API listing succeeded (1) or failed (0).',
            '# TYPE oht_container_info_up gauge',
            f'oht_container_info_up {1 if up else 0}',
            '# HELP oht_container_info_scrape_errors_total Failed Docker Engine API listings since start.',
            '# TYPE oht_container_info_scrape_errors_total counter',
            f'oht_container_info_scrape_errors_total {errors}']
    return '\n'.join(out) + '\n'


class Exporter:
    """조회 결과(성공 · 실패 모두)를 CACHE_SEC 동안 재사용한다. Docker 를 긁힘마다 두드리지 않는다."""

    def __init__(self, socket_path: str = DEFAULT_SOCKET, timeout: float = DEFAULT_TIMEOUT,
                 cache_sec: float = CACHE_SEC, fetch=None, clock=time.monotonic):
        self.socket_path = socket_path
        self.timeout = timeout
        self.cache_sec = cache_sec
        self.fetch = fetch or (lambda: list_containers(self.socket_path, self.timeout))
        self.clock = clock
        self.errors = 0
        self.lock = threading.Lock()
        self._cached_at = None
        self._up = False
        self._rows: list[dict] = []

    def collect(self) -> str:
        with self.lock:
            now = self.clock()
            if self._cached_at is None or now - self._cached_at >= self.cache_sec:
                try:
                    self._rows, self._up = parse_containers(self.fetch()), True
                except DockerError:
                    self._rows, self._up = [], False
                    self.errors += 1
                self._cached_at = now
            return render(self._up, self._rows, self.errors)


def make_handler(exporter: Exporter):
    class Handler(BaseHTTPRequestHandler):
        server_version = 'oht-container-info'

        def do_GET(self):
            if self.path.split('?', 1)[0] != '/metrics':
                self.send_error(404)
                return
            data = exporter.collect().encode('utf-8')
            self.send_response(200)
            self.send_header('Content-Type', CONTENT_TYPE)
            self.send_header('Content-Length', str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, fmt, *args):
            pass   # 긁힘마다 남기지 않는다. 실패는 oht_container_info_scrape_errors_total 로 본다.

    return Handler


def serve(exporter: Exporter, bind: str, port: int) -> ThreadingHTTPServer:
    server = ThreadingHTTPServer((bind, port), make_handler(exporter))
    server.daemon_threads = True
    return server


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description='Docker container id → name/compose labels for cAdvisor joins (OPS-806)')
    p.add_argument('--docker-socket', default=DEFAULT_SOCKET)
    p.add_argument('--port', type=int, default=9188)
    p.add_argument('--bind', default='0.0.0.0')
    p.add_argument('--timeout', type=float, default=DEFAULT_TIMEOUT)
    p.add_argument('--cache-sec', type=float, default=CACHE_SEC)
    args = p.parse_args(argv)
    server = serve(Exporter(args.docker_socket, args.timeout, args.cache_sec), args.bind, args.port)
    # 컨테이너 PID 1 은 기본 SIGTERM 처리가 없어 docker stop 이 10초를 기다린다. 직접 받아 끝낸다.
    signal.signal(signal.SIGTERM, lambda *_: threading.Thread(target=server.shutdown).start())
    print(f'oht-container-info :{args.port}/metrics socket={args.docker_socket}', flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == '__main__':
    sys.exit(main())
