#!/usr/bin/env python3
"""DSH-501 조회 계약 검증 — 실행 중인 API와 같은 ClickHouse 직접 쿼리를 맞대 본다.

대상(Java 기본 compose):
  GET  /api/v1/logs          UTC [from, to), 최대 24시간, limit 1~500, 시간 오름차순, 커서 없음
  GET  /api/v1/logs/summary  기간의 논리 건수(total)
  POST /api/v1/logs/search   기본 1일 · 최대 7일, limit 1~500, 4키 내림차순 + 커서

확인: 경계값(400/200) · 정렬(직접 쿼리와 identity 순서까지) · 건수 · 중복(물리 중복 행을 넣은 상태).
출력은 건수 · 참거짓 · 시각뿐이다(로그 내용 없음). 표준 라이브러리만 쓴다.

사용(로컬 스택):
  python3 bench/api/dsh501_query_contract.py --api http://127.0.0.1:18000 \
      --from 2026-11-09T05:15:00Z --to 2026-11-09T05:16:00Z [--inject-duplicates 50] [--json out.json]

--inject-duplicates N: 기간 안 논리 행 N개를 같은 identity로 한 번 더 넣는다(재전송 흉내).
  병합을 잠시 멈춰 물리 중복을 유지한 채 검사하고, 끝나면 넣은 파트를 지우고 병합을 다시 켠다.
  그사이 다른 쓰기(수집)가 있으면 그 파트도 지워지므로 **수집을 멈춘 로컬 검증용 DB에서만** 쓴다.
ClickHouse는 `docker exec <컨테이너> clickhouse-client`로 부른다(기본 oht-lb-clickhouse-1, 테이블 oht.logs_v2).
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

ORDER_ASC = 'event_time, device_id, source, `offset`'
ORDER_DESC = 'event_time DESC, device_id DESC, source DESC, `offset` DESC'


def iso(t: datetime) -> str:
    return t.astimezone(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.') + f'{t.microsecond // 1000:03d}Z'


def parse(s: str) -> datetime:
    t = datetime.fromisoformat(s.replace('Z', '+00:00'))
    if t.tzinfo is None:
        raise ValueError(f'시간대가 없는 시각: {s} (예: 2026-11-09T05:15:00Z)')
    return t


class Ctx:
    def __init__(self, a: argparse.Namespace):
        self.api, self.container, self.table = a.api.rstrip('/'), a.container, a.table
        self.results: list[dict] = []
        self.timings: list[float] = []

    # ---------------------------------------------------------------- 호출
    def http(self, method: str, path: str, params: dict | None = None, body: dict | None = None):
        url = self.api + path + ('?' + urllib.parse.urlencode(params) if params else '')
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(url, data=data, method=method,
                                     headers={'content-type': 'application/json'} if data else {})
        t0 = time.perf_counter()
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                status, text = r.status, r.read().decode()
        except urllib.error.HTTPError as e:
            status, text = e.code, e.read().decode()
        self.timings.append(time.perf_counter() - t0)
        try:
            return status, json.loads(text) if text else None
        except json.JSONDecodeError:
            return status, None

    def get(self, **params):
        return self.http('GET', '/api/v1/logs', {k: v for k, v in params.items() if v is not None})

    def post(self, body: dict):
        return self.http('POST', '/api/v1/logs/search', body=body)

    def ch(self, sql: str) -> list[dict]:
        out = subprocess.run(['docker', 'exec', self.container, 'clickhouse-client', '--format', 'JSONEachRow', '-q', sql],
                             check=True, capture_output=True, text=True).stdout
        return [json.loads(line) for line in out.splitlines() if line.strip()]

    def ch_exec(self, sql: str) -> None:
        subprocess.run(['docker', 'exec', self.container, 'clickhouse-client', '-q', sql], check=True, capture_output=True)

    # ---------------------------------------------------------------- 기록
    def check(self, name: str, ok: bool, expected=None, actual=None):
        self.results.append({'name': name, 'ok': bool(ok), 'expected': expected, 'actual': actual})
        mark = 'ok  ' if ok else 'FAIL'
        extra = '' if ok else f'  (기대 {expected!r} · 실제 {actual!r})'
        print(f'{mark} {name}{extra}', flush=True)

    # ---------------------------------------------------------------- 직접 쿼리
    def where(self, f: datetime, t: datetime, device: str | None) -> str:
        w = (f"event_time >= toDateTime64('{iso(f)[:-1]}', 3, 'UTC') "
             f"AND event_time < toDateTime64('{iso(t)[:-1]}', 3, 'UTC')")
        if device:
            w += f" AND device_id = '{device}'"
        return w

    def ids(self, f, t, device=None, order=ORDER_ASC, limit=None) -> list[tuple]:
        sql = (f"SELECT device_id, source, toUInt64(`offset`) AS o FROM {self.table} FINAL "
               f"WHERE {self.where(f, t, device)} ORDER BY {order}" + (f' LIMIT {limit}' if limit else ''))
        return [(r['device_id'], r['source'], int(r['o'])) for r in self.ch(sql)]

    def counts(self, f, t, device=None) -> tuple[int, int]:
        r = self.ch(f"SELECT count() AS physical, (SELECT count() FROM {self.table} FINAL WHERE {self.where(f, t, device)}) AS logical "
                    f"FROM {self.table} WHERE {self.where(f, t, device)}")[0]
        return int(r['physical']), int(r['logical'])


def get_ids(items) -> list[tuple]:
    return [(r['deviceId'], r['source'], int(r['offset'])) for r in items]


def post_ids(rows) -> list[tuple]:
    return [(r['device_id'], r['source'], int(r['offset'])) for r in rows]


def sorted_by(rows, key, reverse=False) -> bool:
    keys = [key(r) for r in rows]
    return keys == sorted(keys, reverse=reverse)


# -------------------------------------------------------------------- GET /api/v1/logs
def check_get(c: Ctx, f: datetime, t: datetime, device: str | None, tag: str):
    F, T = iso(f), iso(t)
    for lim in ('0', '501', 'x', '-1'):
        s, _ = c.get(deviceId=device, **{'from': F, 'to': T}, limit=lim, noise='include')
        c.check(f'GET{tag} limit={lim} → 400', s == 400, 400, s)
    for f2, t2, why in ((T, F, '음수 기간'), (F, F, '0 기간'), (iso(f), iso(f + timedelta(hours=24, milliseconds=1)), '24시간+1ms'),
                        (F[:-1], T, '시간대 없는 from'), ('nope', T, '형식 오류')):
        s, _ = c.get(deviceId=device, **{'from': f2, 'to': t2}, limit='10', noise='include')
        c.check(f'GET{tag} {why} → 400', s == 400, 400, s)
    s, _ = c.get(deviceId=device, **{'from': iso(t - timedelta(hours=24)), 'to': T}, limit='1', noise='include')
    c.check(f'GET{tag} 정확히 24시간 → 200', s == 200, 200, s)
    s, _ = c.get(deviceId='bad id!', **{'from': F, 'to': T}, limit='1')
    c.check(f'GET{tag} 장비 형식 오류 → 400', s == 400, 400, s)

    direct = c.ids(f, t, device)
    for lim in (1, 500):
        s, body = c.get(deviceId=device, **{'from': F, 'to': T}, limit=str(lim), noise='include')
        got = get_ids(body['items']) if s == 200 else None
        c.check(f'GET{tag} limit={lim} 건수 = min(limit, 직접 {len(direct)})', s == 200 and body['count'] == len(got) == min(lim, len(direct)),
                min(lim, len(direct)), None if got is None else len(got))
        c.check(f'GET{tag} limit={lim} 순서 = 직접 쿼리(오름차순 4키) 앞 {lim}건', got == direct[:lim], 'same', 'diff')
        if got:
            c.check(f'GET{tag} limit={lim} 같은 identity 두 번 없음', len(set(got)) == len(got), len(got), len(set(got)))
            c.check(f'GET{tag} limit={lim} 응답 자체도 오름차순', sorted_by(body['items'], lambda r: (parse(r['eventTime']), r['deviceId'], r['source'], int(r['offset']))))

    # [from, to) 끝점: 기간 안 첫 행의 시각 T0
    if direct:
        t0 = c.ch(f"SELECT toString(min(event_time), 'UTC') AS t FROM {c.table} FINAL WHERE {c.where(f, t, device)}")[0]['t']
        t0 = datetime.fromisoformat(t0).replace(tzinfo=timezone.utc)
        at_t0 = c.ids(t0, t0 + timedelta(milliseconds=1), device)
        s, body = c.get(deviceId=device, **{'from': iso(t0), 'to': iso(t0 + timedelta(milliseconds=1))}, limit='500', noise='include')
        c.check(f'GET{tag} from 끝점 포함(첫 시각 1ms 구간 {len(at_t0)}건)', s == 200 and get_ids(body['items']) == at_t0[:500] and len(at_t0) > 0,
                len(at_t0), body and body.get('count'))
        # [t0-1ms, t0): 직접 쿼리로는 0건(t0가 기간 안 첫 시각)이 아닐 수 있으므로 직접 결과와 같고 t0 행이 섞이지 않는지 본다
        before_t0 = c.ids(t0 - timedelta(milliseconds=1), t0, device)
        s, body = c.get(deviceId=device, **{'from': iso(t0 - timedelta(milliseconds=1)), 'to': iso(t0)}, limit='500', noise='include')
        got = get_ids(body['items']) if s == 200 else None
        c.check(f'GET{tag} to 끝점 제외([t0-1ms, t0) = 직접 {len(before_t0)}건, t0 행 없음)',
                got is not None and got == before_t0[:500] and not set(got) & set(at_t0), len(before_t0), None if got is None else len(got))

    # 건수: summary total = 직접 논리 건수
    phys, logical = c.counts(f, t, device)
    s, body = c.http('GET', '/api/v1/logs/summary', {k: v for k, v in {'deviceId': device, 'from': F, 'to': T}.items() if v})
    c.check(f'GET{tag} summary.total = 직접 논리 건수 {logical}(물리 {phys})', s == 200 and body['total'] == logical, logical, body and body.get('total'))


# -------------------------------------------------------------------- POST /api/v1/logs/search
def check_post(c: Ctx, f: datetime, t: datetime, device: str | None, tag: str, page: int):
    F, T = iso(f), iso(t)
    base = {'from': F, 'to': T, 'noise': 'include', **({'device_ids': [device]} if device else {})}
    for lim in (0, 501, -1):
        s, _ = c.post({**base, 'limit': lim})
        c.check(f'POST{tag} limit={lim} → 400', s == 400, 400, s)
    for body, why in (({**base, 'from': T, 'to': F}, '음수 기간'), ({**base, 'to': F}, '0 기간'),
                      ({**base, 'to': iso(f + timedelta(days=7, milliseconds=1))}, '7일+1ms'),
                      ({**base, 'what': 1}, '모르는 필드'), ({**base, 'from': 'nope'}, '형식 오류'),
                      ({**base, 'cursor': {'event_time': iso(t), 'device_id': 'OHT-0001', 'source': 's', 'offset': 1}}, '커서 시각이 to 이상'),
                      ({**base, 'cursor': {'event_time': iso(f - timedelta(milliseconds=1)), 'device_id': 'OHT-0001', 'source': 's', 'offset': 1}}, '커서 시각이 from 앞')):
        s, _ = c.post(body)
        c.check(f'POST{tag} {why} → 400', s == 400, 400, s)
    s, _ = c.post({**base, 'from': iso(t - timedelta(days=7)), 'limit': 1})
    c.check(f'POST{tag} 정확히 7일 → 200', s == 200, 200, s)
    # 기간 생략 → to=지금, from=to-1일. 서버 시계 기준이라 응답 행이 [지금-1일, 지금) 안인지만 본다
    now = datetime.now(timezone.utc)
    s, body = c.post({'noise': 'include', 'limit': 500})
    rows = body['rows'] if s == 200 else []
    recent = c.ids(now - timedelta(days=1, minutes=5), now + timedelta(minutes=5), None, ORDER_DESC, 1)
    inside = s == 200 and all(now - timedelta(days=1, minutes=5) <= parse(r['event_time']) <= now + timedelta(minutes=5) for r in rows)
    # 최근 1일에 데이터가 있으면 응답도 비면 안 된다(빈 응답으로 통과하지 않게)
    c.check(f'POST{tag} 기간 생략 → 200, 행이 최근 1일 안({len(rows)}행, 직접 최근 1일 행 있음={bool(recent)})',
            inside and (len(rows) > 0) == bool(recent), True, inside)
    # limit 생략 → 기본 100: 기간 안 직접 건수와 비교
    s, body = c.post(dict(base))
    n_direct = len(c.ids(f, t, device, ORDER_DESC, 101))
    c.check(f'POST{tag} limit 생략 → 기본 100(직접 {n_direct}건 중 min(100))', s == 200 and len(body['rows']) == min(100, n_direct),
            min(100, n_direct), body and len(body.get('rows', [])))

    # 커서로 끝까지 = 직접 쿼리 전체(내림차순 4키)
    direct = c.ids(f, t, device, ORDER_DESC)
    got, cursor, pages, ok_sorted = [], None, 0, True
    while True:
        s, body = c.post({**base, 'limit': page, **({'cursor': cursor} if cursor else {})})
        if s != 200:
            c.check(f'POST{tag} 페이지 {pages + 1} → 200', False, 200, s)
            break
        pages += 1
        ok_sorted &= sorted_by(body['rows'], lambda r: (parse(r['event_time']), r['device_id'], r['source'], int(r['offset'])), reverse=True)
        got += post_ids(body['rows'])
        if len(body['rows']) > page:
            c.check(f'POST{tag} 페이지 크기 ≤ limit', False, page, len(body['rows']))
        nxt = body['next_cursor']
        if nxt and (nxt == cursor or not body['rows']):
            c.check(f'POST{tag} 커서가 앞으로 나아감(같은 커서 · 빈 쪽 반복 없음)', False, 'advance', nxt)
            break
        cursor = nxt
        if not cursor or pages > len(direct) // max(page, 1) + 10:
            break
    c.check(f'POST{tag} limit={page}로 {pages}쪽 넘긴 합 {len(got)}건 = 직접 {len(direct)}건(순서까지)', got == direct, len(direct), len(got))
    c.check(f'POST{tag} 넘긴 결과에 같은 identity 두 번 없음', len(set(got)) == len(got), len(got), len(set(got)))
    c.check(f'POST{tag} 각 쪽 응답 내림차순', ok_sorted)
    s, body = c.post({**base, 'limit': 500})
    c.check(f'POST{tag} limit=500 한 번 = 직접 앞 500건', s == 200 and post_ids(body['rows']) == direct[:500], min(500, len(direct)), body and len(body['rows']))


def main() -> int:
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument('--api', default='http://127.0.0.1:18000')
    a.add_argument('--container', default='oht-lb-clickhouse-1')
    a.add_argument('--table', default='oht.logs_v2')
    a.add_argument('--from', dest='frm', required=True)
    a.add_argument('--to', required=True)
    a.add_argument('--device', help='장비 하나로 한 번 더(생략하면 기간에서 가장 많은 장비)')
    a.add_argument('--page', type=int, default=97, help='POST 커서 검사 페이지 크기(경계가 행 사이에 떨어지게 기본 97)')
    a.add_argument('--inject-duplicates', type=int, default=0)
    a.add_argument('--json', help='결과(건수 · 참거짓)를 저장할 파일')
    args = a.parse_args()
    c = Ctx(args)
    f, t = parse(args.frm), parse(args.to)
    device = args.device or c.ch(f"SELECT device_id FROM {c.table} FINAL WHERE {c.where(f, t, None)} "
                                 f"GROUP BY device_id ORDER BY count() DESC LIMIT 1")[0]['device_id']
    phys, logical = c.counts(f, t)
    print(f'# 기간 {iso(f)} ~ {iso(t)} · 논리 {logical}행 · 물리 {phys}행 · 장비 하나 검사: {device}')

    def run(tag: str):
        check_get(c, f, t, None, tag + '(전체)')
        check_get(c, f, t, device, tag + '(장비)')
        check_post(c, f, t, None, tag + '(전체)', args.page)
        check_post(c, f, t, device, tag + '(장비)', args.page)

    run('')
    injected = None
    if args.inject_duplicates > 0:
        db, tb = c.table.split('.')
        parts_sql = f"SELECT name, rows FROM system.parts WHERE database='{db}' AND table='{tb}' AND active"
        before: set[str] = set()
        try:
            c.ch_exec(f'SYSTEM STOP MERGES {c.table}')
            before = {r['name'] for r in c.ch(parts_sql)}
            # 재전송과 같게: 저장 열(기본값 없는 열)은 그대로, 수신 입력(raw_input · data_input)은 원래 값으로 다시 넣어
            # data · search_text 같은 계산 열이 다시 만들어지게 한다. `SELECT *` 복사는 입력 열이 빠져 내용이 빈 행이 된다.
            plain = [r['name'] for r in c.ch(f"SELECT name FROM system.columns WHERE database='{db}' AND table='{tb}' "
                                             f"AND default_kind = '' ORDER BY position")]
            cols = ', '.join(f'`{n}`' for n in plain)
            # 검사가 실제로 보는 곳에 중복이 들어가게: 전체 오름차순 앞(GET) · 전체 내림차순 앞(POST 첫 쪽) · 고른 장비 앞, 각 N/3
            k = max(1, args.inject_duplicates // 3)
            idsql = ' UNION DISTINCT '.join(
                f"(SELECT device_id, source, `offset` FROM {c.table} FINAL WHERE {c.where(f, t, dev)} ORDER BY {order} LIMIT {k})"
                for dev, order in ((None, ORDER_ASC), (None, ORDER_DESC), (device, ORDER_ASC)))
            want = int(c.ch(f"SELECT count() AS n FROM ({idsql})")[0]['n'])
            c.ch_exec(f"INSERT INTO {c.table} ({cols}, raw_input, data_input) SELECT {cols}, raw, data_json FROM {c.table} FINAL "
                      f"WHERE {c.where(f, t, None)} AND (device_id, source, `offset`) IN ({idsql})")
            # 응답에 나오는 열은 원본과 같아야 한다. stored_at(다시 저장한 시각)과 raw_bytes · search_text(원래 수신 입력이 아니라
            # 복원값에서 다시 계산)는 달라도 된다 — 같은 identity의 다른 버전이 있는 상태로 FINAL 중복 제거를 보는 것이 목적
            same = c.ch(f"SELECT count() AS n FROM (SELECT device_id, source, `offset` FROM {c.table} WHERE {c.where(f, t, None)} "
                        f"GROUP BY device_id, source, `offset` HAVING count() > 1 AND uniqExact(raw, data_json, level, event_time, "
                        f"log_type, logger, toString(is_error)) > 1)")[0]
            c.check('[중복] 복사본의 응답 열(원문 · data · 레벨 · 시각 · 종류)이 원본과 같음', int(same['n']) == 0, 0, int(same['n']))
            phys2, logical2 = c.counts(f, t)
            injected = {'requested': args.inject_duplicates, 'inserted': want, 'physical_before': phys, 'physical_after': phys2,
                        'logical_before': logical, 'logical_after': logical2}
            print(f'# 물리 중복 넣음({want}행 — 오름차순 앞 · 내림차순 앞 · 장비 앞): 물리 {phys} → {phys2}, 논리 {logical} → {logical2}')
            c.check('[중복] 물리 행은 늘고 논리 행은 그대로', want > 0 and phys2 == phys + want and logical2 == logical,
                    (phys + want, logical), (phys2, logical2))
            run('[중복]')
        finally:
            try:
                # 넣은 복사본만 든 새 파트를 지운다. 새 파트 행 합이 넣은 행 수와 다르면(그사이 다른 쓰기 · 병합) 지우지 않고 실패로 남긴다
                new_parts = [r for r in c.ch(parts_sql) if r['name'] not in before] if before else []
                new_rows = sum(int(r['rows']) for r in new_parts)
                expect = (injected or {}).get('inserted', 0)
                if new_parts and new_rows == expect:
                    for r in new_parts:
                        c.ch_exec(f"ALTER TABLE {c.table} DROP PART '{r['name']}'")
                    dropped = len(new_parts)
                else:
                    dropped = 0
                    c.check('[정리] 새 파트가 넣은 행만 담음(아니면 지우지 않음 — 직접 확인 필요)', not new_parts, expect, new_rows)
            finally:
                c.ch_exec(f'SYSTEM START MERGES {c.table}')
            phys3, logical3 = c.counts(f, t)
            print(f'# 정리: 새 파트 {dropped}개 삭제 → 물리 {phys3} · 논리 {logical3}')
            c.check('[정리] 넣은 중복을 지워 원래 행 수로', (phys3, logical3) == (phys, logical), (phys, logical), (phys3, logical3))

    failed = [r for r in c.results if not r['ok']]
    tm = sorted(c.timings)
    timing = {'calls': len(tm), 'p50_ms': round(tm[len(tm) // 2] * 1000, 1), 'max_ms': round(tm[-1] * 1000, 1)} if tm else {}
    print(f'\n{len(c.results) - len(failed)}/{len(c.results)} 통과 · API 호출 {timing.get("calls")}번 '
          f'응답 중간값 {timing.get("p50_ms")}ms · 최대 {timing.get("max_ms")}ms(참고)')
    if args.json:
        with open(args.json, 'w', encoding='utf-8') as fp:
            json.dump({'from': iso(f), 'to': iso(t), 'logical_rows': logical, 'physical_rows': phys, 'device_checked': device,
                       'page': args.page, 'injected': injected, 'timing': timing,
                       'checks': c.results}, fp, ensure_ascii=False, indent=1)
    return 1 if failed else 0


if __name__ == '__main__':
    sys.exit(main())
