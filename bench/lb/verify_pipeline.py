"""실제 Fluent Bit → LB → Kafka → ClickHouse → 조회의 합성 검사.

기존 prototype smoke를 재사용하고 옵션으로 전용 oht-lb 프로젝트의 60초 중단을 검사한다.
HTTP 원문·기업 파일을 출력하지 않는다. --recovery만 LB stop/start를 수행한다.
"""
from __future__ import annotations

import argparse
import datetime as dt
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import time
import urllib.parse
import uuid

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location('prototype_smoke', ROOT / 'bench/prototype/smoke.py')
smoke = importlib.util.module_from_spec(spec)
spec.loader.exec_module(smoke)


def send_fixture(root, device, run, at):
    source = smoke.Source(root, run, f'{device}/SideLogger/SIDEA_{at.strftime("%Y%m%d_%H")}.jsonl')
    for i in range(20):
        source.append(smoke.record(at, 'INFO', 'LB_SYNTHETIC', 'RECOVERY', {'index': i}))
    return {(source.source, offset): raw for offset, raw in source.expected.items()}


def wait_for_identity_set(base, device, expected, at, timeout):
    query = urllib.parse.urlencode({'deviceId': device, 'from': smoke.iso_s(at - dt.timedelta(minutes=1)),
                                    'to': smoke.iso_s(at + dt.timedelta(minutes=30)), 'limit': 500})
    deadline = time.monotonic() + timeout
    prefix = next(iter(expected))[0].split('/')[0] + '/'
    while time.monotonic() < deadline:
        try:
            status, body = smoke.http('GET', base + '/api/v1/logs?' + query)
            if status == 200:
                rows = [r for r in json.loads(body)['items'] if r['source'].startswith(prefix)]
                identities = {(r['source'], int(r['offset'])) for r in rows}
                if identities == set(expected) and len(rows) == len(expected):
                    actual = {key: smoke.detail(base, device, key[0], key[1], 'stored')['raw']
                              for key in identities}
                    if actual == expected:
                        return
        except (OSError, ValueError):
            pass
        time.sleep(1)
    raise AssertionError('recovery identity/raw mismatch or timeout; raw values omitted')


def assert_recovery(args):
    # Project/service are deliberately fixed: never stop arbitrary user containers.
    compose = ['docker', 'compose', '--env-file', str(ROOT/'infra/lb/lb.env.example'),
               '-p', 'oht-lb', '-f', str(ROOT/'infra/compose.lb.yml')]
    at = smoke.utc_now()
    run = 'lb-recovery-' + uuid.uuid4().hex[:12]
    state = subprocess.run(compose + ['ps', '--status', 'running', '--services'], cwd=ROOT,
                           check=True, capture_output=True, text=True).stdout.splitlines()
    if 'lb' not in state:
        raise RuntimeError('oht-lb LB must already be running before recovery test')
    subprocess.run(compose + ['stop', 'lb'], cwd=ROOT, check=True, timeout=60)
    try:
        expected = send_fixture(Path(args.runs_root), args.device, run, at)
        time.sleep(60)
    finally:
        subprocess.run(compose + ['start', 'lb'], cwd=ROOT, check=True, timeout=60)
    wait_for_identity_set(args.base_url, args.device, expected, at, args.timeout)
    print(f'PASS LB 60s recovery: identity/raw match count={len(expected)}')


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--base-url', default='http://127.0.0.1:18000')
    ap.add_argument('--runs-root', default=str(ROOT/'data/scratch/OPS-804/runs'))
    ap.add_argument('--device', default='OHT-0001')
    ap.add_argument('--clickhouse', default='http://127.0.0.1:18223')
    ap.add_argument('--ch-user', default='oht')
    ap.add_argument('--ch-password', default='oht_local_dev')
    ap.add_argument('--timeout', type=float, default=180)
    ap.add_argument('--recovery', action='store_true', help='stop/start only oht-lb/lb for 60s')
    args = ap.parse_args()
    command = [sys.executable, str(ROOT/'bench/prototype/smoke.py'), '--runs-root', args.runs_root,
               '--device', args.device, '--api', args.base_url, '--clickhouse', args.clickhouse,
               '--ch-user', args.ch_user, '--ch-password', args.ch_password, '--timeout', str(args.timeout)]
    subprocess.run(command, cwd=ROOT, check=True)
    if args.recovery:
        assert_recovery(args)
    print('PASS pipeline suite' + (' with recovery' if args.recovery else ' (recovery NOT_RUN)'))


if __name__ == '__main__':
    main()
