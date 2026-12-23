#!/usr/bin/env python3
"""OPS-806 · QA-911 발생기 실행기(bench/sim/runner.py)의 진행 수치를 Prometheus 지표로 내보낸다. 표준 라이브러리만 쓴다.

긁힐 때마다 실행기의 `GET /sim/v1/runs/current`(응답 `{"run": {...} | null}`)를 한 번 읽는다. 실행 중이 아니면
실행기는 마지막 실행을 돌려준다. 실행기는 숫자(줄 수 · MB)만 돌려주므로 로그 원문은 이 경로에 없다.

내보내는 지표 (text format 0.0.4, GET /metrics):
  oht_sim_up                              1 = 실행기 응답 + JSON 형식 정상, 0 = 아님
  oht_sim_running                         1 = 현재(마지막) 실행 state 가 running, 0 = 아님 (실행기가 안 보이면 생략)
  oht_sim_run_info{run_id,state,profile}  1   (현재 또는 마지막 실행. 실행 이력이 없으면 생략)
  oht_sim_vehicles{run_id}                params.vehicles
  oht_sim_lines_total{run_id}  (counter)  progress.lines — 값을 모르면(null) 표본 자체를 내지 않는다(0 을 쓰지 않음)
  oht_sim_bytes_total{run_id}  (counter)  progress.mb × 1,000,000 — 마찬가지로 null 이면 생략
  oht_sim_scrape_errors_total  (counter)  실행기 조회 실패 누적(이 프로세스 기준)

MB → byte 계수: 1 MB = 1,000,000 byte(10진).
  실행기는 발생기 표준출력 "누적 2,499줄 0.6MB" 의 숫자를 그대로 `progress.mb`(float)로 옮긴다
  (bench/sim/runner.py PROGRESS_RE). 단위 표기가 MiB 가 아닌 "MB" 이고, 실행기 계약 시험(bench/sim/test_runner.py)의
  가짜 발생기도 `n / 1e6` 로 MB 를 찍으므로 10진으로 본다. 발생기 원본(data/ 아래)은 열지 않았다.
  발생기는 소수 1자리(0.1MB) 정도로만 찍으므로 bytes 값은 대략치다. 정확한 바이트는 source-manifest 를 쓴다.

사용: python -I bench/obs/runner_exporter.py --runner http://simulator:8090 --port 9187
"""
from __future__ import annotations

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
import signal
import sys
import threading
import urllib.error
import urllib.request

CURRENT_PATH = '/sim/v1/runs/current'
BYTES_PER_MB = 1_000_000
DEFAULT_TIMEOUT = 3.0
MAX_RESPONSE_BYTES = 1 << 20      # 실행기 응답은 수 KB. 넘으면 형식 오류로 본다.
CONTENT_TYPE = 'text/plain; version=0.0.4; charset=utf-8'

FAMILIES = (
    ('oht_sim_up', 'gauge', 'QA-911 runner reachable and its JSON valid (1) or not (0).'),
    ('oht_sim_running', 'gauge', 'Current run state is running (1) or not (0).'),
    ('oht_sim_run_info', 'gauge', 'Current or last run of the runner.'),
    ('oht_sim_vehicles', 'gauge', 'Vehicles requested for the run.'),
    ('oht_sim_lines_total', 'counter', 'Lines written by the generator for the run (omitted while unknown).'),
    ('oht_sim_bytes_total', 'counter', 'Bytes written by the generator for the run, from its MB figure x 1e6 (approximate, omitted while unknown).'),
    ('oht_sim_scrape_errors_total', 'counter', 'Failed runner queries since the exporter started.'),
)


class RunnerError(Exception):
    """실행기에 닿지 않았거나 응답 형식이 계약과 다르다."""


def escape_label(value) -> str:
    """Prometheus text format 라벨 값 이스케이프: 역슬래시 · 큰따옴표 · 줄바꿈."""
    return str(value).replace('\\', '\\\\').replace('"', '\\"').replace('\n', '\\n')


def labels(**kv) -> str:
    return '{' + ','.join(f'{k}="{escape_label(v)}"' for k, v in kv.items()) + '}'


def _nonneg_int(value):
    return value if isinstance(value, int) and not isinstance(value, bool) and value >= 0 else None


def _nonneg_number(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return value if math.isfinite(value) and value >= 0 else None


def parse_current(payload) -> dict | None:
    """`/sim/v1/runs/current` 응답에서 필요한 값만 뽑는다. 실행 이력이 없으면 None. 형식이 틀리면 RunnerError."""
    if not isinstance(payload, dict) or 'run' not in payload:
        raise RunnerError('response lacks "run"')
    run = payload['run']
    if run is None:
        return None
    if not isinstance(run, dict):
        raise RunnerError('"run" is not an object')
    run_id, state = run.get('runId'), run.get('state')
    if not isinstance(run_id, str) or not run_id or not isinstance(state, str) or not state:
        raise RunnerError('run lacks runId/state')
    params = run.get('params') if isinstance(run.get('params'), dict) else {}
    progress = run.get('progress') if isinstance(run.get('progress'), dict) else {}
    profile = params.get('profile')
    mb = _nonneg_number(progress.get('mb'))
    return {
        'runId': run_id,
        'state': state,
        'profile': profile if isinstance(profile, str) else '',
        'vehicles': _nonneg_int(params.get('vehicles')),
        'lines': _nonneg_int(progress.get('lines')),
        'bytes': None if mb is None else int(round(mb * BYTES_PER_MB)),
    }


def fetch_current(runner_url: str, timeout: float = DEFAULT_TIMEOUT) -> dict | None:
    url = runner_url.rstrip('/') + CURRENT_PATH
    # 환경 프록시를 타지 않는다(컨테이너 내부 이름 · 루프백으로만 간다).
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(url, timeout=timeout) as resp:
            if resp.status != 200:
                raise RunnerError(f'HTTP {resp.status}')
            body = resp.read(MAX_RESPONSE_BYTES + 1)
    except urllib.error.HTTPError as e:
        raise RunnerError(f'HTTP {e.code}') from None
    except (urllib.error.URLError, OSError, ValueError) as e:
        raise RunnerError(f'unreachable: {e}') from None
    if len(body) > MAX_RESPONSE_BYTES:
        raise RunnerError('response too large')
    try:
        payload = json.loads(body.decode('utf-8'))
    except ValueError:
        raise RunnerError('response is not JSON') from None
    return parse_current(payload)


def render(up: bool, run: dict | None, errors: int) -> str:
    samples: dict[str, list[str]] = {name: [] for name, _, _ in FAMILIES}
    samples['oht_sim_up'].append(f'oht_sim_up {1 if up else 0}')
    if up:
        samples['oht_sim_running'].append(f'oht_sim_running {1 if run and run["state"] == "running" else 0}')
    if up and run:
        rid = run['runId']
        samples['oht_sim_run_info'].append(
            'oht_sim_run_info' + labels(run_id=rid, state=run['state'], profile=run['profile']) + ' 1')
        if run['vehicles'] is not None:
            samples['oht_sim_vehicles'].append('oht_sim_vehicles' + labels(run_id=rid) + f' {run["vehicles"]}')
        if run['lines'] is not None:
            samples['oht_sim_lines_total'].append('oht_sim_lines_total' + labels(run_id=rid) + f' {run["lines"]}')
        if run['bytes'] is not None:
            samples['oht_sim_bytes_total'].append('oht_sim_bytes_total' + labels(run_id=rid) + f' {run["bytes"]}')
    samples['oht_sim_scrape_errors_total'].append(f'oht_sim_scrape_errors_total {errors}')
    out = []
    for name, kind, help_text in FAMILIES:
        out.append(f'# HELP {name} {help_text}')
        out.append(f'# TYPE {name} {kind}')
        out.extend(samples[name])
    return '\n'.join(out) + '\n'


class Exporter:
    def __init__(self, runner_url: str, timeout: float = DEFAULT_TIMEOUT, fetch=fetch_current):
        self.runner_url = runner_url
        self.timeout = timeout
        self.fetch = fetch
        self.errors = 0
        self.lock = threading.Lock()

    def collect(self) -> str:
        try:
            run, up = self.fetch(self.runner_url, self.timeout), True
        except RunnerError:
            run, up = None, False
        with self.lock:
            if not up:
                self.errors += 1
            errors = self.errors
        return render(up, run, errors)


def make_handler(exporter: Exporter):
    class Handler(BaseHTTPRequestHandler):
        server_version = 'oht-runner-exporter'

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
            pass   # 15초마다 긁히므로 요청 줄은 남기지 않는다. 오류는 oht_sim_scrape_errors_total 로 본다.

    return Handler


def serve(exporter: Exporter, bind: str, port: int) -> ThreadingHTTPServer:
    server = ThreadingHTTPServer((bind, port), make_handler(exporter))
    server.daemon_threads = True
    return server


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description='QA-911 runner progress → Prometheus metrics (OPS-806)')
    p.add_argument('--runner', default='http://simulator:8090', help='runner base URL (default http://simulator:8090)')
    p.add_argument('--port', type=int, default=9187)
    p.add_argument('--bind', default='0.0.0.0')
    p.add_argument('--timeout', type=float, default=DEFAULT_TIMEOUT)
    args = p.parse_args(argv)
    if not args.runner.startswith(('http://', 'https://')):
        p.error('--runner must be an http(s) URL')
    server = serve(Exporter(args.runner, args.timeout), args.bind, args.port)
    # 컨테이너 PID 1 은 기본 SIGTERM 처리가 없어 docker stop 이 10초를 기다린다. 직접 받아 끝낸다.
    signal.signal(signal.SIGTERM, lambda *_: threading.Thread(target=server.shutdown).start())
    print(f'oht-runner-exporter :{args.port}/metrics runner={args.runner}', flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == '__main__':
    sys.exit(main())
