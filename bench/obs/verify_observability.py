#!/usr/bin/env python3
"""OPS-811 · 관측 서버(Prometheus·Grafana)와 노트북 에이전트의 연결 검사. 표준 라이브러리만 쓴다.

무엇을 보나 (plan AC2~AC5 의 자동 판정 부분):
  S1 Prometheus 가 계정 없이는 401, 계정으로는 ready
  S2 Grafana health · 데이터소스(oht-prometheus) provisioning 과 실제 질의 성공 · 점검 대시보드가 익명에게 보임 · 익명 저장은 거부
  A1 (에이전트) 에이전트 자신의 targets 가 모두 up 이고 role 집합이 기대와 같음
  A2 서버에서 up{job="oht-backend",host=<라벨>} 이 role 마다 1 이고 표본이 신선함(--freshness 초 이내)
  A3 role 별 지표 존재: ingest/all → oht_ingest_* , store/all → oht_queue_* , api → JVM 공통 지표.
       oht_ingest_*/oht_pipeline_* 카운터는 트래픽이 한 번 지나야 생기므로 기본은 경고, --strict-oht 면 실패
  A4 익명 Grafana /api/ds/query 로 같은 up 이 보임
  L1 host=<라벨> 의 모든 series 라벨 값에 원문 · 경로 흔적(/, \\, .jsonl, .log, data/)이 없음 (대외비)
  R1 --range-check <시작 ISO> <끝 ISO>: 그 구간 up{job="oht-backend"} 표본 수를 보고한다(AC5 중단 구간 복원 확인용)

사용 (프로젝트 루트, 로컬 전 구간이 떠 있을 때):
  python bench/obs/verify_observability.py
  python bench/obs/verify_observability.py --host-label main-1 --expect-roles ingest,store,api --strict-oht
  python bench/obs/verify_observability.py --skip-agent               # EC2 쪽만(에이전트 docker 없이)
  python bench/obs/verify_observability.py --range-check 2026-10-26T14:00:00Z 2026-10-26T14:10:00Z

원문 · 비밀값을 출력하지 않는다. 종료 코드 0 = 모두 PASS(경고는 허용), 1 = 하나라도 FAIL.
"""
from __future__ import annotations

import argparse
import base64
import datetime as dt
import json
import re
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROLE_METRICS = {
    # role → (반드시 있어야 하는 지표 접두 / 트래픽 뒤에만 생기는 지표)
    'all': (['jvm_memory_used_bytes', 'oht_queue_lag'], ['oht_ingest_requests_total', 'oht_pipeline_records_total']),
    'ingest': (['jvm_memory_used_bytes'], ['oht_ingest_requests_total']),
    'store': (['jvm_memory_used_bytes', 'oht_queue_lag'], ['oht_pipeline_records_total']),
    'api': (['jvm_memory_used_bytes'], []),
}
# 라벨 값에 파일 경로 · 원문 파일 이름이 섞였는지 보는 거친 검사.
#  - 우리 지표(oht_*)의 라벨은 result · parse_status · reason 같은 짧은 코드여야 한다 → '/' · '\' · '.jsonl' 이 보이면 전부 의심.
#  - Spring · Kafka · JVM 기본 지표의 라벨(uri "/api/v1/logs", path "/", spring_id "…log-collector-producer" …)은 알려진 값이라
#    data/ · runs/ · 백슬래시 · .jsonl 처럼 원문 파일 위치를 가리키는 것만 본다.
SUSPICIOUS_OHT = re.compile(r'[/\\]|\.jsonl')
SUSPICIOUS_ANY = re.compile(r'data/|runs/|\\|\.jsonl')


class Report:
    def __init__(self) -> None:
        self.fail = 0
        self.warn = 0

    def ok(self, code: str, msg: str) -> None:
        print(f'PASS {code}: {msg}')

    def no(self, code: str, msg: str) -> None:
        self.fail += 1
        print(f'FAIL {code}: {msg}')

    def warning(self, code: str, msg: str) -> None:
        self.warn += 1
        print(f'WARN {code}: {msg}')


def http(method: str, url: str, user: str | None = None, password: str | None = None, body: dict | None = None,
         timeout: float = 10) -> tuple[int, str]:
    data = None
    headers = {}
    if body is not None:
        data = json.dumps(body).encode()
        headers['Content-Type'] = 'application/json'
    if user is not None:
        headers['Authorization'] = 'Basic ' + base64.b64encode(f'{user}:{password}'.encode()).decode()
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read().decode('utf-8', 'replace')
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode('utf-8', 'replace')
    except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
        return 0, str(e)


def prom_query(base: str, user: str, password: str, expr: str) -> list[dict]:
    status, text = http('GET', base + '/api/v1/query?' + urllib.parse.urlencode({'query': expr}), user, password)
    if status != 200:
        raise RuntimeError(f'query {expr!r} → http {status}')
    return json.loads(text)['data']['result']


def check_server(rep: Report, a: argparse.Namespace) -> bool:
    status, _ = http('GET', a.prometheus + '/-/ready')
    if status == 401:
        rep.ok('S1', 'Prometheus 는 계정 없이 401')
    else:
        rep.no('S1', f'Prometheus 계정 없는 /-/ready 가 {status} (401 이어야 함)')
    status, text = http('GET', a.prometheus + '/-/ready', a.prom_user, a.prom_password)
    if status == 200:
        rep.ok('S1', 'Prometheus 계정으로 ready')
    else:
        rep.no('S1', f'Prometheus 계정으로 /-/ready 가 {status}')
        return False
    # remote write 수신기가 켜져 있는지: 빈 본문 POST 는 400(형식 오류)이어야 하고, 꺼져 있으면 404.
    status, _ = http('POST', a.prometheus + '/api/v1/write', a.prom_user, a.prom_password, body={})
    if status in (400, 415):
        rep.ok('S1', f'remote write 수신기 켜짐(빈 요청 → {status})')
    else:
        rep.no('S1', f'remote write 수신기 응답 {status} (400/415 기대, 404 면 --web.enable-remote-write-receiver 누락)')
    return True


def check_grafana(rep: Report, a: argparse.Namespace) -> None:
    status, text = http('GET', a.grafana + '/api/health')
    if status == 200:
        rep.ok('S2', f'Grafana health 200 (version {json.loads(text).get("version")})')
    else:
        rep.no('S2', f'Grafana /api/health → {status}')
        return
    status, text = http('GET', a.grafana + f'/api/datasources/uid/{a.datasource_uid}/health', a.grafana_user, a.grafana_password)
    if status == 200 and json.loads(text).get('status') == 'OK':
        rep.ok('S2', f'데이터소스 {a.datasource_uid} provisioning 됨 · Prometheus 질의 성공')
    else:
        rep.no('S2', f'데이터소스 {a.datasource_uid} health → {status} {text[:120]}')
    status, text = http('GET', a.grafana + '/api/search?type=dash-db')
    uids = [d.get('uid') for d in json.loads(text)] if status == 200 else []
    if a.dashboard_uid in uids:
        rep.ok('S2', f'점검 대시보드 {a.dashboard_uid} 가 익명에게 보임')
    else:
        rep.no('S2', f'익명 /api/search → {status}, uid 목록 {uids}')
    status, _ = http('POST', a.grafana + '/api/dashboards/db', body={'dashboard': {'title': 'verify-anon', 'panels': []}, 'overwrite': False})
    if status in (401, 403):
        rep.ok('S2', f'익명 저장 거부({status})')
    else:
        rep.no('S2', f'익명 저장이 {status} 로 통과함')


def agent_targets(a: argparse.Namespace) -> list[dict]:
    cmd = ['docker', 'compose', '-p', a.agent_project, 'exec', '-T', 'agent', 'wget', '-qO-', 'http://localhost:9090/api/v1/targets']
    out = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
    if out.returncode != 0:
        raise RuntimeError(f'docker compose exec 실패: {out.stderr.strip()[:200]}')
    return json.loads(out.stdout)['data']['activeTargets']


def check_agent(rep: Report, a: argparse.Namespace, expect: set[str]) -> None:
    try:
        targets = agent_targets(a)
    except Exception as e:  # noqa: BLE001
        rep.no('A1', f'에이전트 targets 조회 실패: {e}')
        return
    backend = [t for t in targets if t['labels'].get('job') == 'oht-backend']
    roles = {t['labels'].get('role') for t in backend}
    down = [(t['labels'].get('role'), t.get('lastError', '')[:80]) for t in backend if t['health'] != 'up']
    if roles == expect and not down:
        rep.ok('A1', f'에이전트 targets 모두 up, role={sorted(roles)}')
    else:
        rep.no('A1', f'에이전트 targets role={sorted(roles)} (기대 {sorted(expect)}), down={down}')


def check_server_side(rep: Report, a: argparse.Namespace, expect: set[str]) -> None:
    now = time.time()
    try:
        # 즉시 질의의 value[0] 은 질의 시각이지 표본 시각이 아니다. 표본 시각은 timestamp() 로 따로 받는다.
        rows = prom_query(a.prometheus, a.prom_user, a.prom_password, f'up{{job="oht-backend",host="{a.host_label}"}}')
        stamps = prom_query(a.prometheus, a.prom_user, a.prom_password, f'timestamp(up{{job="oht-backend",host="{a.host_label}"}})')
    except RuntimeError as e:
        rep.no('A2', str(e))
        return
    sample_ts = {r['metric'].get('role'): float(r['value'][1]) for r in stamps}
    seen = {}
    for r in rows:
        role = r['metric'].get('role')
        seen[role] = (float(r['value'][1]), now - sample_ts.get(role, 0))
    # 기대한 role 만 판정한다. 직전 구성(예: all → split 전환 직후)의 series 가 staleness 창 안에 남아 있어도 무시한다.
    missing = expect - set(seen)
    bad = {k: v for k, v in seen.items() if k in expect and (v[0] != 1.0 or v[1] > a.freshness)}
    ages = {k: round(v[1]) for k, v in seen.items() if k in expect}
    if not missing and not bad:
        rep.ok('A2', f'서버 up{{host={a.host_label}}} role={sorted(ages)} 모두 1, 표본 나이(초)={ages} ≤ {a.freshness}')
    else:
        rep.no('A2', f'서버 up: 없음={sorted(missing)}, 이상={ {k: (v[0], round(v[1])) for k, v in bad.items()} }')
    for role in sorted(expect):
        must, after_traffic = ROLE_METRICS.get(role, ([], []))
        for m in must:
            try:
                rows = prom_query(a.prometheus, a.prom_user, a.prom_password, f'{m}{{job="oht-backend",host="{a.host_label}",role="{role}"}}')
            except RuntimeError as e:
                rep.no('A3', str(e))
                continue
            if rows:
                rep.ok('A3', f'{role}: {m} 있음({len(rows)} series)')
            else:
                rep.no('A3', f'{role}: {m} 없음')
        for m in after_traffic:
            rows = prom_query(a.prometheus, a.prom_user, a.prom_password, f'{m}{{job="oht-backend",host="{a.host_label}",role="{role}"}}')
            if rows:
                rep.ok('A3', f'{role}: {m} 있음({len(rows)} series)')
            elif a.strict_oht:
                rep.no('A3', f'{role}: {m} 없음 — 합성 입력을 먼저 흘렸는가')
            else:
                rep.warning('A3', f'{role}: {m} 아직 없음(트래픽 뒤 생성됨). --strict-oht 로 실패 처리 가능')
    # 익명 Grafana 질의
    body = {'queries': [{'refId': 'A', 'datasource': {'uid': a.datasource_uid},
                         'expr': f'up{{job="oht-backend",host="{a.host_label}"}}', 'instant': True}],
            'from': 'now-5m', 'to': 'now'}
    status, text = http('POST', a.grafana + '/api/ds/query', body=body)
    frames = json.loads(text).get('results', {}).get('A', {}).get('frames', []) if status == 200 else []
    if status == 200 and any(f.get('data', {}).get('values') for f in frames):
        rep.ok('A4', f'익명 Grafana /api/ds/query 로 up 이 보임({len(frames)} frames)')
    else:
        rep.no('A4', f'익명 Grafana /api/ds/query → {status}, frames={len(frames)}')


def check_labels(rep: Report, a: argparse.Namespace) -> None:
    # backend 가 내보낸 series 만 본다. 에이전트 자신의 지표(job=agent)는 remote_write url 같은 Prometheus 내부 라벨을 가지며 원문과 무관하다.
    status, text = http('GET', a.prometheus + '/api/v1/series?' + urllib.parse.urlencode({'match[]': f'{{host="{a.host_label}",job="oht-backend"}}'}),
                        a.prom_user, a.prom_password, timeout=30)
    if status != 200:
        rep.no('L1', f'/api/v1/series → {status}')
        return
    series = json.loads(text)['data']
    names: set[str] = set()
    hits = []
    for s in series:
        pattern = SUSPICIOUS_OHT if s.get('__name__', '').startswith('oht_') else SUSPICIOUS_ANY
        for k, v in s.items():
            names.add(k)
            if k == '__name__':
                continue
            if pattern.search(v):
                hits.append((s.get('__name__', '')[:30], k, v[:40]))
    if hits:
        rep.no('L1', f'라벨 값에 경로 · 원문 흔적 {len(hits)}건, 예 {hits[:3]}')
    else:
        rep.ok('L1', f'series {len(series)}개 · 라벨 이름 {len(names)}개, 경로 · 원문 흔적 없음: {sorted(names)[:20]}{" …" if len(names) > 20 else ""}')


def range_check(rep: Report, a: argparse.Namespace) -> None:
    start, end = a.range_check
    q = urllib.parse.urlencode({'query': f'up{{job="oht-backend",host="{a.host_label}"}}', 'start': start, 'end': end, 'step': '15s'})
    status, text = http('GET', a.prometheus + '/api/v1/query_range?' + q, a.prom_user, a.prom_password, timeout=30)
    if status != 200:
        rep.no('R1', f'query_range → {status}')
        return
    s = dt.datetime.fromisoformat(start.replace('Z', '+00:00'))
    e = dt.datetime.fromisoformat(end.replace('Z', '+00:00'))
    expected = int((e - s).total_seconds() // 15) + 1
    for r in json.loads(text)['data']['result']:
        vals = r['values']
        first = dt.datetime.fromtimestamp(vals[0][0], dt.timezone.utc).isoformat() if vals else '-'
        last = dt.datetime.fromtimestamp(vals[-1][0], dt.timezone.utc).isoformat() if vals else '-'
        rep.ok('R1', f'role={r["metric"].get("role")}: 구간 표본 {len(vals)}/{expected} (첫 {first} · 끝 {last})')


def main() -> int:
    # Windows 콘솔(cp949)에서도 한국어 출력이 깨지지 않게.
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, 'reconfigure'):
            stream.reconfigure(encoding='utf-8', errors='replace')
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    # localhost 로 두면 IPv4 · IPv6 어느 쪽에 묶인 터널이든 닿는다(Windows OpenSSH 터널이 [::1] 에만 묶이는 경우가 있음).
    p.add_argument('--prometheus', default='http://localhost:9090')
    p.add_argument('--grafana', default='http://localhost:3000')
    p.add_argument('--prom-user', default='grafana')
    p.add_argument('--prom-password', default='grafana_local_dev', help='로컬 시험용 기본값. EC2 에서는 secrets/ 의 값')
    p.add_argument('--grafana-user', default='admin')
    p.add_argument('--grafana-password', default='admin_local_dev')
    p.add_argument('--datasource-uid', default='oht-prometheus')
    p.add_argument('--dashboard-uid', default='oht-obs-check')
    p.add_argument('--host-label', default='main-1')
    p.add_argument('--expect-roles', default='all', help='all 또는 ingest,store,api')
    p.add_argument('--agent-project', default='oht-obs-agent')
    p.add_argument('--skip-agent', action='store_true', help='에이전트 docker 조회(A1)를 건너뛴다')
    p.add_argument('--strict-oht', action='store_true', help='트래픽 뒤 생기는 oht_* 카운터가 없으면 실패')
    p.add_argument('--freshness', type=float, default=60, help='서버 쪽 up 표본의 허용 나이(초)')
    p.add_argument('--range-check', nargs=2, metavar=('START', 'END'), help='ISO 8601 UTC. 구간 표본 수 보고')
    a = p.parse_args()
    expect = {r.strip() for r in a.expect_roles.split(',') if r.strip()}

    rep = Report()
    if check_server(rep, a):
        check_grafana(rep, a)
        if not a.skip_agent:
            check_agent(rep, a, expect)
        check_server_side(rep, a, expect)
        check_labels(rep, a)
        if a.range_check:
            range_check(rep, a)
    print(f'--- fail={rep.fail} warn={rep.warn}')
    return 1 if rep.fail else 0


if __name__ == '__main__':
    sys.exit(main())
