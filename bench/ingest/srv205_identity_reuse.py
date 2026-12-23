#!/usr/bin/env python3
"""SRV-205 파일 재사용 · truncate 때 identity 충돌 실측 — 수신(LB → Spring) → Kafka → ClickHouse.

identity = (device_id, 정규화 source, 파일 byte offset). 이 조합은 **경로가 고유하고 파일에 덧붙이기만 할 때** 유일하다.
같은 경로를 비우고(truncate) 다시 쓰거나 같은 이름으로 새 파일을 만들면, 다른 줄이 같은 offset에 와서 같은 identity가 된다.
이 스크립트는 그 상황을 지어낸 줄(장비 TEST-2051 · 2030년 시각 · 합성 내용)로 수신 API에 직접 보내 무엇이 남는지 센다.

  C1 같은 길이로 다시 씀: 1세대 n줄 → 같은 경로를 비우고 2세대 n줄(줄 길이 같음 → offset 전부 겹침), 연달아 보냄
  C1b C1과 같되 1세대가 저장된 뒤 시간 차를 두고 2세대를 보냄(서로 다른 INSERT)
  C2 다른 길이로 다시 씀: 1세대 n줄 → 같은 경로에 2세대 줄(길이가 달라 offset 일부만 겹침)
  C3 새 이름으로 교체(전제를 지킨 경우): 1세대 · 2세대를 서로 다른 경로로

각 경우 논리(FINAL) 건수 · 세대별 남은 건수 · 물리 건수를 기록한다. 출력은 건수뿐이다(내용 없음).
측정 동안만 `logs_v2` 병합을 멈춘다(물리 건수 확인용, 끝나면 항상 다시 켬). **로컬 검증 스택에서만** 쓴다.

사용: python3 bench/ingest/srv205_identity_reuse.py --api http://127.0.0.1:18000 [--json out.json]
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

DEVICE = 'TEST-2051'


def generation(run: str, path: str, gen: int, n: int, pad: int, t0: datetime) -> tuple[bytes, list[int]]:
    """한 세대의 n줄. 줄 길이를 pad로 맞춰 offset 간격을 정한다(파일 byte offset 흉내 — 줄 길이 + 개행)."""
    source = f'/logs/{run}/{DEVICE}/MainLogger/MAIN_A/{path}'
    out, offsets, off = [], [], 0
    for i in range(n):
        t = (t0 + timedelta(milliseconds=i)).strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3] + 'Z'
        raw = json.dumps({'time': t, 'lvl': 'INFO', 'grp': 'SEQ', 'ev': 'SYNTHETIC', 'data': {'gen': gen, 'n': i, 'pad': 'x' * pad}},
                         separators=(',', ':'))
        out.append(json.dumps({'collected_at': t.replace('Z', '500Z'), 'source': source, 'offset': off, 'raw': raw,
                               'device_id': DEVICE}, separators=(',', ':')))
        offsets.append(off)
        off += len(raw.encode()) + 1
    return ('\n'.join(out) + '\n').encode(), offsets


def post(api: str, body: bytes) -> int:
    req = urllib.request.Request(api + '/api/v1/logs', data=body, method='POST', headers={'content-type': 'application/x-ndjson'})
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code


def ch(container: str, sql: str) -> list[dict]:
    out = subprocess.run(['docker', 'exec', container, 'clickhouse-client', '--format', 'JSONEachRow', '-q', sql],
                         check=True, capture_output=True, text=True).stdout
    return [json.loads(x) for x in out.splitlines() if x.strip()]


def tally(container: str, like: str) -> dict:
    """source LIKE 조건의 물리 · 논리 · 세대별 논리 건수(data의 gen 값 — 내용이 아니라 지어낸 표식)"""
    r = ch(container, f"""SELECT
        (SELECT count() FROM oht.logs_v2 WHERE source LIKE '{like}') AS physical,
        count() AS logical,
        countIf(JSONExtractInt(data_json, 'gen') = 1) AS gen1,
        countIf(JSONExtractInt(data_json, 'gen') = 2) AS gen2
        FROM oht.logs_v2 FINAL WHERE source LIKE '{like}'""")[0]
    return {k: int(v) for k, v in r.items()}


def wait_tally(container: str, like: str, want_physical: int, limit_s: float = 120) -> dict:
    end, t = time.time() + limit_s, {}
    while time.time() < end:
        t = tally(container, like)
        if t['physical'] >= want_physical:
            time.sleep(2)
            return tally(container, like)
        time.sleep(1)
    return t


def summary_total(api: str, run_note: str) -> int:
    url = api + f'/api/v1/logs/summary?deviceId={DEVICE}&from=2030-01-01T00:00:00Z&to=2030-01-01T23:59:59Z'
    with urllib.request.urlopen(url, timeout=30) as r:
        return int(json.load(r)['total'])


def main() -> int:
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument('--api', default='http://127.0.0.1:18000')
    a.add_argument('--clickhouse', default='oht-lb-clickhouse-1')
    a.add_argument('--n', type=int, default=1000)
    a.add_argument('--gap', type=float, default=5, help='C1b: 1세대가 저장된 뒤 2세대를 보내기까지(초)')
    a.add_argument('--json')
    args = a.parse_args()
    run = 'run-srv205-' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    base = datetime(2030, 1, 1, tzinfo=timezone.utc)
    later = base + timedelta(hours=1)  # 2세대는 1시간 뒤에 쓴 것으로
    n = args.n
    res: dict = {'run': run, 'n': n, 'cases': {}, 'checks': []}

    def check(name: str, cond: bool, detail):
        res['checks'].append({'name': name, 'ok': bool(cond), 'detail': detail})
        print(('ok   ' if cond else 'FAIL ') + name + f'  {detail}', flush=True)

    subprocess.run(['docker', 'exec', args.clickhouse, 'clickhouse-client', '-q', 'SYSTEM STOP MERGES oht.logs_v2'], check=True)
    try:
        before = summary_total(args.api, run)
        # C1 같은 길이로 다시 씀 — offset 전부 겹침
        b1, o1 = generation(run, 'c1_MAIN_A.jsonl', 1, n, 40, base)
        b2, o2 = generation(run, 'c1_MAIN_A.jsonl', 2, n, 40, later)
        s = (post(args.api, b1), post(args.api, b2))
        overlap = len(set(o1) & set(o2))
        t = wait_tally(args.clickhouse, f'{run}/%/c1\\_%', 2 * n)
        res['cases']['C1_same_length_rewrite'] = {'status': s, 'offset_overlap': overlap, **t}
        check('C1 같은 길이로 다시 씀: 두 요청 다 200, offset 전부 겹침', s == (200, 200) and overlap == n, {'status': s, 'overlap': overlap})
        # 물리 2n = 두 세대가 서로 다른 INSERT로 들어감(같은 INSERT면 삽입 때 같은 키가 합쳐져 물리가 줄어든다).
        # 연달아 보내면 두 INSERT가 거의 동시라 DB 블록 순서가 보낸 순서와 다를 수 있고, 버전 열이 없으면 옛 줄이 남을 수 있다(추정)
        check(f'C1 논리 = {n} · 물리 {2 * n}(병합 전, 서로 다른 INSERT)', t['logical'] == n and t['physical'] == 2 * n, t)
        res['cases']['C1_same_length_rewrite']['old_survived'] = t['gen1']
        print(f"# 관찰 C1: 옛 줄(1세대)이 새 줄 대신 남은 수 = {t['gen1']} / {n}", flush=True)

        # C1b 같은 길이로, 1세대가 저장된 뒤 시간 차를 두고 다시 씀(다른 INSERT) — 나중 INSERT가 남는지
        b1, o1 = generation(run, 'c1b_MAIN_A.jsonl', 1, n, 40, base)
        b2, _ = generation(run, 'c1b_MAIN_A.jsonl', 2, n, 40, later)
        s1 = post(args.api, b1)
        wait_tally(args.clickhouse, f'{run}/%/c1b\\_%', n)
        time.sleep(args.gap)
        s = (s1, post(args.api, b2))
        t = wait_tally(args.clickhouse, f'{run}/%/c1b\\_%', 2 * n)
        res['cases']['C1b_same_length_rewrite_after_gap'] = {'status': s, 'gap_s': args.gap, **t}
        check(f'C1b 1세대 저장 뒤 {args.gap}초 지나 다시 씀: 논리 = {n}, 나중 INSERT(2세대)만 남음 · 1세대 {n}줄 사라짐',
              s == (200, 200) and t['logical'] == n and t['gen2'] == n and t['gen1'] == 0 and t['physical'] == 2 * n, t)

        # C2 다른 길이로 다시 씀 — 2세대 줄이 짧아 offset 일부만 겹침
        b1, o1 = generation(run, 'c2_MAIN_A.jsonl', 1, n, 40, base)
        b2, o2 = generation(run, 'c2_MAIN_A.jsonl', 2, n, 10, later)
        s = (post(args.api, b1), post(args.api, b2))
        overlap = len(set(o1) & set(o2))
        t = wait_tally(args.clickhouse, f'{run}/%/c2\\_%', 2 * n)
        res['cases']['C2_different_length_rewrite'] = {'status': s, 'offset_overlap': overlap, **t}
        # 두 세대 모두 offset 0에서 시작하므로 겹침은 최소 1 — 나머지 겹침은 줄 길이 누적합이 우연히 같은 곳
        check(f'C2 다른 길이로 다시 씀: offset 일부만 겹침(0 < {overlap} < {n})', s == (200, 200) and 0 < overlap < n, {'status': s, 'overlap': overlap})
        check(f'C2 논리 = 2n − 겹침({2 * n - overlap}) · 겹친 {overlap}줄은 한 세대만, 나머지는 두 세대가 한 파일에 섞여 남음',
              t['logical'] == 2 * n - overlap and t['gen1'] + t['gen2'] == 2 * n - overlap
              and t['gen1'] >= n - overlap and t['gen2'] >= n - overlap, t)

        # C3 새 이름으로 교체 — 전제를 지키면 충돌 없음
        b1, _ = generation(run, 'c3a_MAIN_A.jsonl', 1, n, 40, base)
        b2, _ = generation(run, 'c3b_MAIN_A.jsonl', 2, n, 40, later)
        s = (post(args.api, b1), post(args.api, b2))
        t = wait_tally(args.clickhouse, f'{run}/%/c3%', 2 * n)
        res['cases']['C3_new_path'] = {'status': s, **t}
        check(f'C3 새 경로: 논리 = {2 * n}, 두 세대 모두 남음', s == (200, 200) and t['logical'] == 2 * n and t['gen1'] == n and t['gen2'] == n, t)

        after = summary_total(args.api, run)
        c1, c2 = res['cases']['C1_same_length_rewrite'], res['cases']['C2_different_length_rewrite']
        expect = c1['logical'] + res['cases']['C1b_same_length_rewrite_after_gap']['logical'] + c2['logical'] + 2 * n
        check('조회 API summary.total 증가분 = 세 경우 논리 건수 합(사라진 줄은 조회에도 없음)', after - before == expect,
              {'before': before, 'after': after, 'expected_delta': expect})
    finally:
        r = subprocess.run(['docker', 'exec', args.clickhouse, 'clickhouse-client', '-q', 'SYSTEM START MERGES oht.logs_v2'], capture_output=True)
        merges_ok = r.returncode == 0
        print('# 병합 다시 켬' if merges_ok else '# 병합 다시 켜기 실패 — 직접 SYSTEM START MERGES oht.logs_v2')

    ok = merges_ok and all(c['ok'] for c in res['checks'])
    if args.json:
        with open(args.json, 'w', encoding='utf-8') as fp:
            json.dump(res, fp, ensure_ascii=False, indent=1)
    print(f"\n{'모두 통과' if ok else '실패 있음'} · run {run}")
    return 0 if ok else 1


if __name__ == '__main__':
    sys.exit(main())
