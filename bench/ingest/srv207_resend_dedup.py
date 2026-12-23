#!/usr/bin/env python3
"""SRV-207 재전송 중복 제거 실측 — 수신(LB → Spring) → Kafka → ClickHouse 전 구간.

두 경우를 지어낸 줄(장비 TEST-2071 · 2030년 시각 · 내용 합성)로 재현한다. 실행마다 run id가 달라 서로 섞이지 않는다.

  A. 응답 유실: 같은 요청을 두 번 보낸다(둘 다 200 — 첫 응답이 에이전트에 못 갔다고 보고 다시 보낸 상황).
  B. 부분 발행: 큰 요청을 보내는 도중 Kafka 컨테이너를 일시정지해 일부만 Kafka에 기록된 채 503을 받게 하고,
     Kafka를 되살린 뒤 같은 요청을 다시 보낸다(200).

ClickHouse의 non_replicated_deduplication_window가 0이 아니면 같은 블록 재삽입을 버려 A의 물리 건수가 1배로 나온다(실패로 드러남).

확인: 두 경우 모두 ClickHouse 논리 건수(FINAL) = 보낸 줄 수, 물리 건수 = 실제로 Kafka에 두 번 들어간 만큼,
조회 API(`/api/v1/logs/summary` total)도 논리 건수. 출력은 건수 · 상태 코드 · 시간뿐이다.

사용(로컬 스택 `compose.lb.yml`, 수집 에이전트 · 시뮬레이터는 꺼 둔다):
  python3 bench/ingest/srv207_resend_dedup.py --api http://127.0.0.1:18000 [--kafka oht-lb-kafka-1] [--json out.json]
**Kafka를 잠깐 멈추므로 로컬 검증 스택에서만** 쓴다.
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

DEVICE = 'TEST-2071'


def lines(run: str, case: str, n: int, device: str = DEVICE) -> tuple[bytes, str]:
    """지어낸 봉투 n줄. offset은 줄마다 97바이트씩 늘린다(파일 byte offset 흉내)."""
    source = f'/logs/{run}/{device}/MainLogger/MAIN_A/{case}_MAIN_A.jsonl'
    base = datetime(2030, 1, 1, tzinfo=timezone.utc)
    out = []
    for i in range(n):
        t = (base + timedelta(milliseconds=i)).strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3] + 'Z'
        raw = json.dumps({'time': t, 'lvl': 'INFO', 'grp': 'SEQ', 'ev': 'SYNTHETIC', 'data': {'n': i, 'case': case}},
                         separators=(',', ':'))
        out.append(json.dumps({'collected_at': t.replace('Z', '500Z'), 'source': source, 'offset': i * 97, 'raw': raw,
                               'device_id': device}, separators=(',', ':')))
    return ('\n'.join(out) + '\n').encode(), source.removeprefix('/logs/')


def post(api: str, body: bytes, timeout: float = 60) -> tuple[int, dict, float]:
    req = urllib.request.Request(api + '/api/v1/logs', data=body, method='POST',
                                 headers={'content-type': 'application/x-ndjson'})
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, dict(r.headers), time.perf_counter() - t0
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), time.perf_counter() - t0


def ch(container: str, sql: str) -> list[dict]:
    out = subprocess.run(['docker', 'exec', container, 'clickhouse-client', '--format', 'JSONEachRow', '-q', sql],
                         check=True, capture_output=True, text=True).stdout
    return [json.loads(x) for x in out.splitlines() if x.strip()]


def counts(container: str, source: str) -> tuple[int, int]:
    r = ch(container, f"SELECT count() AS p, (SELECT count() FROM oht.logs_v2 FINAL WHERE source = '{source}') AS l "
                      f"FROM oht.logs_v2 WHERE source = '{source}'")[0]
    return int(r['p']), int(r['l'])


def wait_counts(container: str, source: str, want_logical: int, settle_s: float = 6, limit_s: float = 120) -> tuple[int, int]:
    """논리 건수가 want에 닿고 물리 건수가 settle_s 동안 그대로일 때까지 기다린다(저장 워커가 따라잡기)."""
    end = time.time() + limit_s
    last, since = None, time.time()
    while time.time() < end:
        c = counts(container, source)
        if c != last:
            last, since = c, time.time()
        elif c[1] >= want_logical and time.time() - since >= settle_s:
            return c
        time.sleep(1)
    return last or (0, 0)


def summary_total(api: str) -> int:
    url = api + f'/api/v1/logs/summary?deviceId={DEVICE}&from=2030-01-01T00:00:00Z&to=2030-01-01T23:59:59Z'
    with urllib.request.urlopen(url, timeout=30) as r:
        return int(json.load(r)['total'])


def docker(*args: str) -> None:
    subprocess.run(['docker', *args], check=True, capture_output=True)


def wait_kafka(api: str, limit_s: float = 90) -> bool:
    """Kafka가 되살아나 수신이 다시 200을 줄 때까지(작은 별도 요청으로 확인 — 결과 집계에 섞이지 않는 source)."""
    end = time.time() + limit_s
    probe, _ = lines(f'probe-{int(time.time())}', 'probe', 1, device='TEST-2079')  # 집계 장비와 다른 장비
    while time.time() < end:
        if post(api, probe, timeout=30)[0] == 200:
            return True
        time.sleep(2)
    return False


def main() -> int:
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument('--api', default='http://127.0.0.1:18000')
    a.add_argument('--clickhouse', default='oht-lb-clickhouse-1')
    a.add_argument('--kafka', default='oht-lb-kafka-1')
    a.add_argument('--n-loss', type=int, default=2000, help='A(응답 유실) 줄 수')
    a.add_argument('--n-partial', type=int, default=20000, help='B(부분 발행) 줄 수(약 6.5MB — 7.9MB는 413) — 보내는 도중 멈출 만큼 크게')
    a.add_argument('--pause-after', type=float, nargs='+', default=[0.15, 0.1, 0.08, 0.12, 0.06, 0.04, 0.2],
                   help='B: 요청 시작 뒤 Kafka를 멈출 때까지(초). 요청이 먼저 끝나면 다음 값으로 다시 시도')
    a.add_argument('--json')
    args = a.parse_args()
    run = 'run-srv207-' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    res: dict = {'run': run, 'checks': []}

    def check(name: str, cond: bool, detail):
        res['checks'].append({'name': name, 'ok': bool(cond), 'detail': detail})
        print(('ok   ' if cond else 'FAIL ') + name + f'  {detail}', flush=True)

    before_total = summary_total(args.api)
    # 측정 동안만 이 테이블의 백그라운드 병합을 멈춘다 — 그대로 두면 물리 중복이 금방 합쳐져 셀 수 없다(논리 판정은 FINAL이라 무관)
    subprocess.run(['docker', 'exec', args.clickhouse, 'clickhouse-client', '-q', 'SYSTEM STOP MERGES oht.logs_v2'], check=True)
    try:
        return run_cases(args, run, res, check, before_total)
    finally:
        r = subprocess.run(['docker', 'exec', args.clickhouse, 'clickhouse-client', '-q', 'SYSTEM START MERGES oht.logs_v2'],
                           capture_output=True)
        print('# 병합 다시 켬' if r.returncode == 0 else '# 병합 다시 켜기 실패 — 직접 SYSTEM START MERGES oht.logs_v2')


def run_cases(args, run, res, check, before_total) -> int:

    # A. 응답 유실 — 같은 요청 두 번
    body, src_a = lines(run, 'loss', args.n_loss)
    s1, _, t1 = post(args.api, body)
    s2, _, t2 = post(args.api, body)
    check('A 응답 유실: 두 번 모두 200', (s1, s2) == (200, 200), {'status': [s1, s2], 'sec': [round(t1, 2), round(t2, 2)]})
    p, l = wait_counts(args.clickhouse, src_a, args.n_loss)
    res['A'] = {'sent_lines': args.n_loss, 'requests': 2, 'physical': p, 'logical': l}
    check(f'A 논리 = 보낸 줄 수({args.n_loss}), 물리 = 2배', l == args.n_loss and p == 2 * args.n_loss, {'physical': p, 'logical': l})

    # B. 부분 발행 — 보내는 도중 Kafka 일시정지 → 503 → 되살린 뒤 재전송.
    # 요청이 멈추기 전에 끝나면(200) 멈추는 시점을 당겨 다시 시도한다(시도마다 다른 파일 이름 — 끝난 시도는 정상 저장으로 남음).
    attempts = []
    chosen = None
    for k, delay in enumerate(args.pause_after):
        body_b, src_b = lines(run, f'partial{k}', args.n_partial)
        first: dict = {}
        th = threading.Thread(target=lambda b: first.update(zip(('status', 'headers', 'sec'), post(args.api, b, timeout=120))),
                              args=(body_b,), daemon=True)
        th.start()
        time.sleep(delay)
        paused_at = time.time()
        try:
            docker('pause', args.kafka)
            th.join(120)
        finally:
            subprocess.run(['docker', 'unpause', args.kafka], capture_output=True)  # 이미 풀렸으면 실패해도 무시
        paused_s = round(time.time() - paused_at, 1)
        if not wait_kafka(args.api):
            check('B Kafka 되살아남', False, {'attempt': k})
            return 1
        # 되살린 뒤 저장 워커가 다시 붙고 밀린 줄을 다 쓸 때까지 — 저장 간격보다 넉넉히 그대로인지 본다
        p_mid, l_mid = wait_counts(args.clickhouse, src_b, 0, settle_s=15)
        retry_after = {h.lower(): v for h, v in (first.get('headers') or {}).items()}.get('retry-after')
        a_ = {'attempt': k, 'pause_after_s': delay, 'status': first.get('status'), 'retry_after': retry_after,
              'sec': round(first.get('sec', 0), 1), 'kafka_paused_s': paused_s, 'written_before_resend': l_mid}
        attempts.append(a_)
        print('# B 시도', a_, flush=True)
        # 진짜 부분 발행(일부만 기록된 채 실패)만 받아들인다. 0줄이면(멈춤이 첫 send보다 먼저) 다음 값으로 다시
        if first.get('status') != 200 and 0 < l_mid < args.n_partial:
            chosen = (a_, body_b, src_b, p_mid, l_mid)
            break
    res['B_attempts'] = attempts
    if not chosen:
        check('B 요청이 Kafka 멈춤에 걸림(모든 시도가 먼저 끝남 — --pause-after를 더 당기거나 --n-partial을 키울 것)', False, attempts)
        return 1
    a_, body_b, src_b, p_mid, l_mid = chosen
    check('B 부분 발행: 멈춘 동안의 첫 요청은 200이 아님(503 · Retry-After)', a_['status'] == 503 and a_['retry_after'] is not None, a_)
    check('B 첫 요청에서 일부만 기록됨(0 < 기록 < 전체) — 진짜 부분 발행', 0 < l_mid < args.n_partial, {'physical': p_mid, 'logical': l_mid})
    s3, _, t3 = post(args.api, body_b)
    check('B 재전송 200', s3 == 200, {'status': s3, 'sec': round(t3, 1)})
    p, l = wait_counts(args.clickhouse, src_b, args.n_partial)
    res['B'] = {'sent_lines': args.n_partial, 'first_status': a_['status'], 'partially_written_before_resend': l_mid,
                'physical_after_resend': p, 'logical_after_resend': l}
    check(f'B 논리 = 보낸 줄 수({args.n_partial}), 물리 = 전체 + 첫 요청에서 들어간 만큼({p_mid})',
          l == args.n_partial and p == args.n_partial + p_mid, {'physical': p, 'logical': l})
    # 고르지 않은 시도도 기록된 만큼은 조회 건수에 들어간다(200은 전부, 실패는 그때 기록된 만큼)
    finished = sum(x['written_before_resend'] for x in attempts if x is not a_)

    total = summary_total(args.api)
    check('조회 API summary.total도 논리 건수만큼 늘어남', total - before_total == args.n_loss + args.n_partial + finished,
          {'before': before_total, 'after': total, 'expected_delta': args.n_loss + args.n_partial + finished})

    ok = all(c['ok'] for c in res['checks'])
    if args.json:
        with open(args.json, 'w', encoding='utf-8') as fp:
            json.dump(res, fp, ensure_ascii=False, indent=1)
    print(f"\n{'모두 통과' if ok else '실패 있음'} · run {run}")
    return 0 if ok else 1


if __name__ == '__main__':
    sys.exit(main())
