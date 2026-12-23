"""OPS-814 · 호스트 간 연결 preflight. 이 노트북에서 **나가는** 연결과 **자기 바인드 주소**를 검사한다.

    python bench/dist/check_links.py --role app        --env infra/dist/s.env
    python bench/dist/check_links.py --role kafka      --env infra/dist/q.env
    python bench/dist/check_links.py --role clickhouse --env infra/dist/d.env
    python bench/dist/check_links.py --role generator  --lb http://192.168.0.11:18600

- app: Kafka bootstrap TCP → 메타데이터의 광고 주소가 bootstrap 호스트와 같은지(apache/kafka 이미지의
  kafka-broker-api-versions.sh 를 `docker run --rm` 으로) · ClickHouse /ping 과 계정 질의 · 피어 시계 차(HTTP Date).
  주소가 Docker 내부 이름(kafka · clickhouse)이면 같은 project 의 컨테이너가 떠 있는지만 본다.
- kafka / clickhouse: 바인드 IP 가 이 PC 의 NIC 주소인지(socket bind 로 확인), Kafka 는 광고 호스트 = 바인드 IP 인지,
  컨테이너가 떠 있으면 광고 주소로 실제 메타데이터를 읽는다.
- generator: LB /healthz 200 과 빈 POST → 400 EMPTY_BODY(= ingest 도달, 저장 없음). QA-915 preflight 와 같은 검사.

출력은 JSON 한 덩어리(원문 · 비밀번호 없음). 종료 코드 0 전부 통과 · 1 검사 실패 · 2 인자/환경 오류.
표준 라이브러리만 쓴다. 방화벽 · daemon · compose 파일은 바꾸지 않는다.
"""
from __future__ import annotations

import argparse
import base64
import json
import re
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[2]
KAFKA_IMAGE = 'apache/kafka:4.3.1'
INTERNAL_NAMES = {'kafka', 'clickhouse'}
DEFAULTS = {
    'OHT_DIST_KAFKA_BOOTSTRAP': 'kafka:9092',
    'OHT_DIST_CLICKHOUSE_URL': 'http://clickhouse:8123',
    'OHT_CLICKHOUSE_USER': 'oht',
    'OHT_CLICKHOUSE_PASSWORD': 'oht_local_dev',
    'OHT_LB_BIND_IP': '127.0.0.1',
    'OHT_LB_PORT': '18600',
    'OHT_DIST_KAFKA_BIND_IP': '127.0.0.1',
    'OHT_DIST_KAFKA_ADVERTISED_HOST': '127.0.0.1',
    'OHT_DIST_KAFKA_HOST_PORT': '19692',
    'OHT_DIST_CLICKHOUSE_BIND_IP': '127.0.0.1',
    'OHT_DIST_CLICKHOUSE_HOST_PORT': '18623',
}
BROKER_LINE = re.compile(r'^\s*(\S+?):(\d+)\s+\(id:', re.MULTILINE)
LOOPBACK = {'127.0.0.1', 'localhost'}
# 한 노트북 리허설(runbook §7): 컨테이너는 host.docker.internal 로 이 PC 의 127.0.0.1 에 묶인 포트에 닿지만, 호스트의 hosts 파일은
# 그 이름을 LAN IP 로 풀어 loopback 포트에 닿지 못한다. 호스트 쪽 TCP/HTTP 탐침만 127.0.0.1 로 바꾼다(docker run 안의 검사는 원래 이름).
REHEARSAL_NAME = 'host.docker.internal'


class UsageError(Exception):
    pass


# ── 순수 함수(단위 검사 대상) ──────────────────────────────────────────────

def load_env(path: Path) -> dict:
    """KEY=VALUE 줄만 읽는다. 주석 · 빈 줄 무시, 따옴표 한 겹 제거. compose --env-file 과 같은 모양."""
    values = dict(DEFAULTS)
    for lineno, raw in enumerate(path.read_text(encoding='utf-8').splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith('#'):
            continue
        if '=' not in line:
            raise UsageError(f'{path}:{lineno}: expected KEY=VALUE')
        key, value = line.split('=', 1)
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in '"\'':
            value = value[1:-1]
        values[key] = value
    return values


def split_hostport(text: str, default_port: int) -> tuple[str, int]:
    text = text.strip()
    if ':' in text:
        host, port = text.rsplit(':', 1)
        if not port.isdigit():
            raise UsageError(f'bad host:port {text!r}')
        return host, int(port)
    return text, default_port


def parse_url(url: str) -> tuple[str, str, int]:
    parts = urlsplit(url.strip())
    if parts.scheme not in ('http', 'https') or not parts.hostname:
        raise UsageError(f'bad URL {url!r}')
    return parts.scheme, parts.hostname, parts.port or (443 if parts.scheme == 'https' else 80)


def parse_broker_lines(text: str) -> list[tuple[str, int]]:
    """kafka-broker-api-versions.sh 출력의 `host:port (id: N …)` 줄에서 광고 주소를 뽑는다."""
    return [(h, int(p)) for h, p in BROKER_LINE.findall(text)]


def clock_offset_seconds(date_header: str | None, now: datetime | None = None) -> float | None:
    """피어의 HTTP Date(초 단위) − 이 PC 시각. 정밀 측정이 아니라 초 단위 어긋남 경고용."""
    if not date_header:
        return None
    try:
        remote = parsedate_to_datetime(date_header)
    except (TypeError, ValueError):
        return None
    if remote.tzinfo is None:
        remote = remote.replace(tzinfo=timezone.utc)
    now = now or datetime.now(timezone.utc)
    return round((remote - now).total_seconds(), 1)


def host_side(host: str) -> str:
    """호스트에서 탐침할 때 쓰는 주소. host.docker.internal 은 이 PC 자신이므로 127.0.0.1."""
    return '127.0.0.1' if host == REHEARSAL_NAME else host


def is_local_address(ip: str) -> bool:
    """이 PC 의 어떤 NIC 에 실제로 붙은 IPv4 인지 socket bind 로 확인한다(QA-915 server-b preflight 와 같은 방식)."""
    if ip in ('0.0.0.0', ''):
        return False
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.bind((ip, 0))
        return True
    except OSError:
        return False


# ── 바깥 세계 접근(검사에서 가짜로 바꾼다) ─────────────────────────────────

class Env:
    def __init__(self, timeout: float = 5.0, docker: str = 'docker'):
        self.timeout = timeout
        self.docker = docker

    def tcp(self, host: str, port: int) -> tuple[bool, str]:
        try:
            with socket.create_connection((host, port), timeout=self.timeout):
                return True, 'connected'
        except OSError as e:
            return False, f'{type(e).__name__}: {e}'

    def http(self, method: str, url: str, body: bytes | None = None, headers: dict | None = None) -> tuple[int | None, str, dict]:
        req = urllib.request.Request(url, data=body, method=method, headers=headers or {})
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                return resp.status, resp.read(400).decode('utf-8', 'replace'), dict(resp.headers)
        except urllib.error.HTTPError as e:
            return e.code, e.read(400).decode('utf-8', 'replace'), dict(e.headers)
        except (urllib.error.URLError, OSError) as e:
            return None, f'{type(e).__name__}: {getattr(e, "reason", e)}', {}

    def docker_run(self, args: list[str], timeout: float | None = None) -> tuple[int, str]:
        try:
            proc = subprocess.run([self.docker, *args], capture_output=True, text=True, encoding='utf-8',
                                  errors='replace', timeout=timeout or max(60.0, self.timeout * 6))
        except (OSError, subprocess.TimeoutExpired) as e:
            return 127, f'{type(e).__name__}: {e}'
        return proc.returncode, (proc.stdout or '') + (proc.stderr or '')

    def local_address(self, ip: str) -> bool:
        return is_local_address(ip)


class Report:
    def __init__(self, role: str):
        self.role = role
        self.checks: list[dict] = []

    def add(self, name: str, ok: bool, level: str = 'fail', **detail):
        self.checks.append({'name': name, 'ok': bool(ok), 'level': level, **detail})

    @property
    def failed(self) -> list[str]:
        return [c['name'] for c in self.checks if not c['ok'] and c['level'] == 'fail']

    @property
    def warned(self) -> list[str]:
        return [c['name'] for c in self.checks if not c['ok'] and c['level'] == 'warn']

    def to_dict(self) -> dict:
        return {'role': self.role, 'at': datetime.now(timezone.utc).isoformat(timespec='seconds'),
                'ok': not self.failed, 'failed': self.failed, 'warnings': self.warned, 'checks': self.checks}


# ── 검사 묶음 ────────────────────────────────────────────────────────────

def compose_container_running(env: Env, project: str, service: str) -> tuple[bool, str]:
    code, out = env.docker_run(['ps', '--filter', f'label=com.docker.compose.project={project}',
                                '--filter', f'label=com.docker.compose.service={service}', '--format', '{{.Names}}'])
    names = [n for n in out.split() if n]
    return (code == 0 and bool(names)), ', '.join(names) if names else out.strip()[:200]


def kafka_metadata_check(env: Env, report: Report, name: str, host: str, port: int):
    """bootstrap 뒤 메타데이터의 광고 주소가 접속 호스트와 같은지. 틀리면 produce 가 조용히 실패한다."""
    code, out = env.docker_run(['run', '--rm', KAFKA_IMAGE, '/opt/kafka/bin/kafka-broker-api-versions.sh',
                                '--bootstrap-server', f'{host}:{port}'])
    brokers = parse_broker_lines(out)
    if code != 0 or not brokers:
        report.add(name, False, bootstrap=f'{host}:{port}', brokers=brokers, note=out.strip()[-300:])
        return
    mismatched = [f'{h}:{p}' for h, p in brokers if h != host or p != port]
    report.add(name, not mismatched, bootstrap=f'{host}:{port}', advertised=[f'{h}:{p}' for h, p in brokers],
               note=None if not mismatched else 'advertised address differs from bootstrap host → set OHT_DIST_KAFKA_ADVERTISED_HOST on the kafka host')


def check_app(env: Env, values: dict, project: str) -> Report:
    r = Report('app')
    # 자기 바인드
    lb_ip = values['OHT_LB_BIND_IP']
    r.add('lb_bind_ip_is_local', lb_ip in LOOPBACK or env.local_address(lb_ip), ip=lb_ip)
    r.add('lb_bind_ip_not_wildcard', lb_ip != '0.0.0.0', ip=lb_ip)
    # Kafka
    host, port = split_hostport(values['OHT_DIST_KAFKA_BOOTSTRAP'], 9092)
    if host in INTERNAL_NAMES:
        ok, detail = compose_container_running(env, project, 'kafka')
        r.add('kafka_internal_container_running', ok, project=project, containers=detail,
              note=None if ok else 'bootstrap is the internal name but no kafka container in this project (profile kafka on this host?)')
    else:
        ok, detail = env.tcp(host_side(host), port)
        r.add('kafka_tcp', ok, target=f'{host}:{port}', probed=f'{host_side(host)}:{port}', detail=detail)
        if ok:
            kafka_metadata_check(env, r, 'kafka_advertised_matches_bootstrap', host, port)
    # ClickHouse
    scheme, ch_host, ch_port = parse_url(values['OHT_DIST_CLICKHOUSE_URL'])
    base = f'{scheme}://{host_side(ch_host)}:{ch_port}'
    if ch_host in INTERNAL_NAMES:
        ok, detail = compose_container_running(env, project, 'clickhouse')
        r.add('clickhouse_internal_container_running', ok, project=project, containers=detail)
    else:
        status, body, headers = env.http('GET', base + '/ping')
        r.add('clickhouse_ping', status == 200 and body.strip() == 'Ok.', target=base, status=status, body=body[:80])
        if status == 200:
            token = base64.b64encode(f"{values['OHT_CLICKHOUSE_USER']}:{values['OHT_CLICKHOUSE_PASSWORD']}".encode()).decode()
            s2, b2, _ = env.http('GET', base + '/?query=SELECT%201', headers={'Authorization': f'Basic {token}'})
            r.add('clickhouse_credentials', s2 == 200 and b2.strip() == '1', target=base, status=s2, user=values['OHT_CLICKHOUSE_USER'])
            offset = clock_offset_seconds(headers.get('Date'))
            r.add('clock_offset_vs_clickhouse_host', offset is not None and abs(offset) <= 2.0, level='warn',
                  offset_seconds=offset, note='HTTP Date 는 초 단위. 정밀 측정은 w32tm 으로')
    return r


def check_kafka_host(env: Env, values: dict, project: str) -> Report:
    r = Report('kafka')
    bind = values['OHT_DIST_KAFKA_BIND_IP']
    adv = values['OHT_DIST_KAFKA_ADVERTISED_HOST']
    port = int(values['OHT_DIST_KAFKA_HOST_PORT'])
    r.add('kafka_bind_ip_is_local', bind in LOOPBACK or env.local_address(bind), ip=bind)
    r.add('kafka_bind_ip_not_wildcard', bind != '0.0.0.0', ip=bind)
    if bind in LOOPBACK:
        r.add('kafka_advertised_is_loopback_only_for_same_host', adv in LOOPBACK, level='warn', bind=bind, advertised=adv,
              note='loopback bind: only Spring in the same project (kafka:9092) can reach this broker')
    else:
        r.add('kafka_advertised_matches_bind', adv == bind, bind=bind, advertised=adv,
              note=None if adv == bind else 'remote clients will be told the wrong address')
    running, names = compose_container_running(env, project, 'kafka')
    r.add('kafka_container_running', running, level='warn', project=project, containers=names,
          note=None if running else 'not up yet: metadata check skipped')
    if running and adv not in LOOPBACK:
        kafka_metadata_check(env, r, 'kafka_metadata_via_advertised_address', adv, port)
    return r


def check_clickhouse_host(env: Env, values: dict, project: str) -> Report:
    r = Report('clickhouse')
    bind = values['OHT_DIST_CLICKHOUSE_BIND_IP']
    port = int(values['OHT_DIST_CLICKHOUSE_HOST_PORT'])
    r.add('clickhouse_bind_ip_is_local', bind in LOOPBACK or env.local_address(bind), ip=bind)
    r.add('clickhouse_bind_ip_not_wildcard', bind != '0.0.0.0', ip=bind)
    running, names = compose_container_running(env, project, 'clickhouse')
    r.add('clickhouse_container_running', running, level='warn', project=project, containers=names)
    if running:
        status, body, _ = env.http('GET', f'http://{bind}:{port}/ping')
        r.add('clickhouse_ping_via_bind_address', status == 200 and body.strip() == 'Ok.', target=f'{bind}:{port}', status=status)
    return r


def check_generator(env: Env, lb: str) -> Report:
    r = Report('generator')
    scheme, host, port = parse_url(lb)
    base = f'{scheme}://{host_side(host)}:{port}'
    status, body, headers = env.http('GET', base + '/healthz')
    r.add('lb_healthz', status == 200, target=base, status=status, body=body[:40])
    status2, body2, _ = env.http('POST', base + '/api/v1/logs', body=b'', headers={'Content-Type': 'application/x-ndjson'})
    r.add('ingest_reachable_empty_post_400', status2 == 400 and 'EMPTY_BODY' in body2, target=base, status=status2, body=body2[:120],
          note='400 EMPTY_BODY = LB→ingest 도달, 저장 없음. 502/504 = LB 만 살아 있음')
    offset = clock_offset_seconds(headers.get('Date'))
    r.add('clock_offset_vs_lb_host', offset is not None and abs(offset) <= 2.0, level='warn', offset_seconds=offset)
    return r


def run(argv: list[str] | None = None, env: Env | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument('--role', required=True, choices=['app', 'kafka', 'clickhouse', 'generator'])
    ap.add_argument('--env', help='compose --env-file 로 넘기는 그 파일(app/kafka/clickhouse)')
    ap.add_argument('--lb', help='generator: LB 주소 http://<S LAN IP>:18600')
    ap.add_argument('--project', default='oht-dist', help='compose -p 값(기본 oht-dist)')
    ap.add_argument('--timeout', type=float, default=5.0)
    ap.add_argument('--output', help='JSON 을 이 파일에도 쓴다(data/ 아래 권장)')
    args = ap.parse_args(argv)
    env = env or Env(timeout=args.timeout)
    try:
        if args.role == 'generator':
            if not args.lb:
                raise UsageError('--lb is required for --role generator')
            report = check_generator(env, args.lb)
        else:
            if not args.env:
                raise UsageError('--env is required for this role')
            values = load_env(Path(args.env))
            report = {'app': check_app, 'kafka': check_kafka_host, 'clickhouse': check_clickhouse_host}[args.role](env, values, args.project)
    except UsageError as e:
        print(json.dumps({'ok': False, 'error': 'USAGE', 'message': str(e)}, ensure_ascii=False))
        return 2
    out = report.to_dict()
    text = json.dumps(out, ensure_ascii=False, indent=2)
    print(text)
    if args.output:
        Path(args.output).parent.mkdir(parents=True, exist_ok=True)
        Path(args.output).write_text(text + '\n', encoding='utf-8')
    return 0 if out['ok'] else 1


if __name__ == '__main__':
    sys.exit(run())
