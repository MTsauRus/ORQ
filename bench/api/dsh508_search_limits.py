#!/usr/bin/env python3
"""DSH-508 검색 범위 · 자원 제한 검증 — 정상/실패 POST 검색(STO-403)의 입력 경계 · 정확성 · 상한 · 시간 초과 · 취소.

하위 명령:
  bounds    입력 경계(배열 · 텍스트 · 식별자 · 숫자 · data 조건 · 모르는 필드(정규식) · limit · Content-Type)를
            정상 · 실패 검색 두 곳에서 400/200으로 검사한다. 옛 계약(GET 목록 24시간 · /search/legacy contains)은 구분용으로 기록.
  accuracy  허용 조건(전체 장비 / 장비 하나 × 1자 · 2자 · 흔한 값 · 드문 값 · LIKE 특수문자)의 결과를
            ClickHouse 직접 쿼리(position(search_text, 값) > 0, FINAL, 최신순 4키)와 순서까지 맞대 본다.
  synth     지어낸 줄(장비 TEST-5080~5087 · 2031년 시각)을 대량으로 넣거나(--rows N) 지운다(--drop). 상한 · 시간 초과를
            재현하려는 무거운 데이터다. 원문 · 시뮬레이터 내용은 쓰지 않는다.
  interfere 시뮬레이터 수집이 도는 동안 검색 없음 → 무거운 검색 동시 N개 → 검색 없음 구간의 수신 → 저장 지연을 비교한다.
  limits    무거운 검색으로 동시 상한(503 · Retry-After) · 시간 초과(상태 · 걸린 시간 · DB에서 같은 검색이 몇 번 돌았나) ·
            요청을 끊은 뒤 DB 쿼리가 계속 도는지 · 실패를 빈/일부 결과로 바꾸지 않는지를 잰다.

출력은 건수 · 상태 코드 · 시간 · 참거짓뿐이다(검색어 · 로그 내용은 찍지 않는다 — 검색어는 길이와 종류로만 표시).
표준 라이브러리만 쓴다. ClickHouse는 `docker exec <컨테이너> clickhouse-client`로 부른다. **로컬 검증 스택 전용.**

사용 예:
  python3 bench/api/dsh508_search_limits.py bounds
  python3 bench/api/dsh508_search_limits.py accuracy --from 2026-11-03T00:00:00Z --to 2026-11-10T00:00:00Z
  python3 bench/api/dsh508_search_limits.py synth --rows 20000000
  python3 bench/api/dsh508_search_limits.py limits --text gamma --concurrency 8
  python3 bench/api/dsh508_search_limits.py synth --drop
"""
from __future__ import annotations

import argparse
import http.client
import json
import pathlib
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from datetime import datetime, timedelta, timezone

SEARCH = '/api/v1/logs/search'
FAILURES = '/api/v1/logs/failures/search'
ORDER_DESC = 'event_time DESC, device_id DESC, source DESC, `offset` DESC'
SYNTH_PREFIX = 'TEST-508'
SYNTH_FROM = datetime(2031, 1, 1, tzinfo=timezone.utc)
SYNTH_DAYS = 7
REPO = pathlib.Path(__file__).resolve().parents[2]


def iso(t: datetime) -> str:
    return t.astimezone(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.') + f'{t.microsecond // 1000:03d}Z'


def parse(s: str) -> datetime:
    t = datetime.fromisoformat(s.replace('Z', '+00:00'))
    if t.tzinfo is None:
        raise ValueError(f'시간대가 없는 시각: {s}')
    return t


class Ctx:
    def __init__(self, a: argparse.Namespace):
        self.api, self.container, self.table = a.api.rstrip('/'), a.container, a.table
        self.results: list[dict] = []
        self.extra: dict = {}

    # ---------------------------------------------------------------- 호출
    def http(self, method: str, path: str, body=None, raw: bytes | None = None, ctype='application/json', timeout=120):
        data = raw if raw is not None else (json.dumps(body).encode() if body is not None else None)
        req = urllib.request.Request(self.api + path, data=data, method=method,
                                     headers={'content-type': ctype} if data is not None else {})
        t0 = time.perf_counter()
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                status, text, headers = r.status, r.read().decode(), dict(r.headers)
        except urllib.error.HTTPError as e:
            status, text, headers = e.code, e.read().decode(), dict(e.headers)
        ms = round((time.perf_counter() - t0) * 1000, 1)
        try:
            payload = json.loads(text) if text else None
        except json.JSONDecodeError:
            payload = None
        return status, payload, headers, ms

    def post(self, path: str, body: dict, **kw):
        return self.http('POST', path, body, **kw)

    def ch(self, sql: str, params: dict | None = None) -> list[dict]:
        args = ['docker', 'exec', self.container, 'clickhouse-client', '--format', 'JSONEachRow']
        for k, v in (params or {}).items():
            args.append(f'--param_{k}={v}')
        out = subprocess.run(args + ['-q', sql], check=True, capture_output=True, text=True).stdout
        return [json.loads(line) for line in out.splitlines() if line.strip()]

    def ch_exec(self, sql: str) -> None:
        subprocess.run(['docker', 'exec', self.container, 'clickhouse-client', '-q', sql], check=True, capture_output=True)

    # ---------------------------------------------------------------- 기록
    def check(self, name: str, ok: bool, expected=None, actual=None, **info):
        self.results.append({'name': name, 'ok': bool(ok), 'expected': expected, 'actual': actual, **info})
        extra = '' if ok else f'  (기대 {expected!r} · 실제 {actual!r})'
        print(f"{'ok  ' if ok else 'FAIL'} {name}{extra}", flush=True)

    def note(self, name: str, **info):
        self.results.append({'name': name, 'ok': True, 'note': True, **info})
        print(f'note {name} {json.dumps(info, ensure_ascii=False)}', flush=True)

    def where(self, f: datetime, t: datetime, device: str | None = None) -> str:
        w = (f"event_time >= toDateTime64('{iso(f)[:-1]}', 3, 'UTC') "
             f"AND event_time < toDateTime64('{iso(t)[:-1]}', 3, 'UTC')")
        return w + (f" AND device_id = '{device}'" if device else '')


def row_ids(rows) -> list[tuple]:
    return [(r['device_id'], r['source'], int(r['offset'])) for r in rows]


# ==================================================================== bounds
def data_paths() -> list[str]:
    return json.loads((REPO / 'backend/src/main/resources/log-data-paths.json').read_text())


def cmd_bounds(c: Ctx, a) -> None:
    t = datetime.now(timezone.utc).replace(microsecond=0)
    base = {'from': iso(t - timedelta(hours=1)), 'to': iso(t), 'noise': 'include', 'limit': 1}
    paths = data_paths()
    devices = [f'BND-{i:04d}' for i in range(101)]
    cases = [
        ('device_ids 빈 배열', {'device_ids': []}, 400), ('device_ids 1개', {'device_ids': devices[:1]}, 200),
        ('device_ids 100개', {'device_ids': devices[:100]}, 200), ('device_ids 101개', {'device_ids': devices}, 400),
        ('device_ids 형식 오류', {'device_ids': ['bad id!']}, 400), ('device_ids 65자', {'device_ids': ['A' * 65]}, 400),
        ('loggers 32개', {'loggers': [f'l{i}' for i in range(32)]}, 200), ('loggers 33개', {'loggers': [f'l{i}' for i in range(33)]}, 400),
        ('levels 16개', {'levels': [f'L{i}' for i in range(16)]}, 200), ('levels 17개', {'levels': [f'L{i}' for i in range(17)]}, 400),
        ('groups 32개', {'groups': [f'g{i}' for i in range(32)]}, 200), ('groups 33개', {'groups': [f'g{i}' for i in range(33)]}, 400),
        ('types 100개', {'types': [f't{i}' for i in range(100)]}, 200), ('types 101개', {'types': [f't{i}' for i in range(101)]}, 400),
        ('배열 값 129자', {'types': ['t' * 129]}, 400), ('배열 값 공백', {'types': [' ']}, 400),
        ('text 1자', {'text': 'a'}, 200), ('text 2자', {'text': 'ab'}, 200), ('text 256자', {'text': 'a' * 256}, 200),
        ('text 257자', {'text': 'a' * 257}, 400), ('text 빈 문자열', {'text': ''}, 400), ('text 공백만', {'text': '   '}, 400),
        ('text LIKE 특수문자(%_\\)', {'text': '%_\\'}, 200),
        ('message 256자', {'message': 'm' * 256}, 200), ('message 257자', {'message': 'm' * 257}, 400),
        ('method 257자', {'method': 'x' * 257}, 400),
        ('carrier_id exact', {'carrier_id': {'value': 'C1', 'match': 'exact'}}, 200),
        ('carrier_id prefix', {'carrier_id': {'value': 'C', 'match': 'prefix'}}, 200),
        ('carrier_id match=regex', {'carrier_id': {'value': 'C.*', 'match': 'regex'}}, 400),
        ('port_id match 없음', {'port_id': {'value': 'P1'}}, 400),
        ('node Int32 최소', {'node': -2 ** 31}, 200), ('node Int32 초과', {'node': 2 ** 31}, 400),
        ('alarm_code Int32 초과', {'alarm_code': 2 ** 31}, 400),
        ('data 10개', {'data': [{'path': paths[0], 'op': '=', 'value': i} for i in range(10)]}, 200),
        ('data 11개', {'data': [{'path': paths[0], 'op': '=', 'value': i} for i in range(11)]}, 400),
        ('data 허용 안 된 경로', {'data': [{'path': 'no_such_path_dsh508', 'op': '=', 'value': 1}]}, 400),
        ('data 연산자 ~', {'data': [{'path': paths[0], 'op': '~', 'value': 'a'}]}, 400),
        ('data 문자열에 > ', {'data': [{'path': paths[0], 'op': '>', 'value': 'a'}]}, 400),
        ('data 값이 객체', {'data': [{'path': paths[0], 'op': '=', 'value': {'a': 1}}]}, 400),
        ('data 숫자 2^53', {'data': [{'path': paths[0], 'op': '=', 'value': 2 ** 53}]}, 400),
        ('정규식 필드 regex', {'regex': 'a.*b'}, 400), ('정규식 text_mode=regex', {'text_mode': 'regex'}, 400),
        ('noise 잘못된 값', {'noise': 'none'}, 400),
        ('limit 0', {'limit': 0}, 400), ('limit 1', {'limit': 1}, 200), ('limit 500', {'limit': 500}, 200),
        ('limit 501', {'limit': 501}, 400),
        ('기간 7일+1ms', {'from': iso(t - timedelta(days=7, milliseconds=1))}, 400),
        ('기간 7일', {'from': iso(t - timedelta(days=7))}, 200),
        ('시각 μs 정밀도', {'to': iso(t)[:-1] + '001Z'}, 400),
        ('시각 +09:00', {'to': t.astimezone(timezone(timedelta(hours=9))).isoformat()}, 400),
    ]
    for path, tag in ((SEARCH, '정상'), (FAILURES, '실패')):
        for name, override, want in cases:
            s, body, _, ms = c.post(path, {**base, **override})
            ok = s == want and (want != 400 or (body or {}).get('error') == 'INVALID_QUERY')
            c.check(f'[{tag}] {name} → {want}', ok, want, (s, (body or {}).get('error')), ms=ms)
        s, body, _, _ = c.http('POST', path, raw=b'{}', ctype='text/plain')
        c.check(f'[{tag}] Content-Type text/plain → 415', s == 415, 415, s)
        s, body, _, _ = c.http('POST', path, raw=b'{"from":', ctype='application/json')
        c.check(f'[{tag}] 깨진 JSON → 400 INVALID_QUERY', s == 400 and (body or {}).get('error') == 'INVALID_QUERY', 400, s)

    # 이 계약으로 풀리지 않는 옛 계약(구분 기록)
    s, _, _, _ = c.http('GET', '/api/v1/logs?' + urllib.parse.urlencode(
        {'from': iso(t - timedelta(hours=24, milliseconds=1)), 'to': iso(t), 'limit': 1}))
    c.check('[구분] GET 목록은 여전히 최대 24시간(24시간+1ms → 400)', s == 400, 400, s)
    s, _, _, _ = c.post('/api/v1/logs/search/legacy', {'from': base['from'], 'to': base['to'], 'text': 'a', 'textMode': 'contains'})
    c.check('[구분] /search/legacy contains는 여전히 장비 필수(장비 없이 → 400)', s == 400, 400, s)
    s, _, _, _ = c.post(SEARCH, {**base, 'text': 'a'})
    c.check('[구분] 같은 조건(장비 없음 · 1자)이 정상 POST 검색에서는 200', s == 200, 200, s)


# ==================================================================== accuracy
def pick_texts(c: Ctx, f, t) -> list[tuple[str, str]]:
    """검색어를 데이터에서 고른다. 값은 출력하지 않고 종류 이름만 쓴다."""
    sample = c.ch(f"SELECT search_text AS s FROM {c.table} FINAL WHERE {c.where(f, t)} AND search_text != '' "
                  f"AND device_id NOT LIKE 'TEST-%' ORDER BY cityHash64(device_id, source, `offset`) LIMIT 400")
    words = Counter(w for r in sample for w in r['s'].split() if len(w) >= 3 and w.isascii())
    chars = Counter(ch for r in sample for ch in r['s'] if ch.isalnum() and ch.isascii())
    common = words.most_common(1)[0][0]
    one = chars.most_common(1)[0][0]
    two = next(w[:2] for w, _ in words.most_common(20) if w[:2].isalnum())
    # 드문 값: 표본에서 한 번 나온 낱말 중 기간 전체에서 가장 적은 것(0건이 아닌 것)
    cand = [w for w, n in words.items() if n == 1 and w.isalnum()][:30]
    counts = []
    for w in cand:
        n = int(c.ch(f"SELECT count() AS n FROM {c.table} FINAL WHERE {c.where(f, t)} AND position(search_text, {{w:String}}) > 0",
                     {'w': w})[0]['n'])
        if n > 0:
            counts.append((n, w))
    rare = min(counts)[1] if counts else common
    return [('1자', one), ('2자', two), ('흔한 낱말', common), ('드문 낱말', rare), ('LIKE 특수문자 %', '%'),
            ('LIKE 특수문자 _', '_'), ('없는 값', 'zz#dsh508#none')]


def cmd_accuracy(c: Ctx, a) -> None:
    f, t = parse(a.frm), parse(a.to)
    device = c.ch(f"SELECT device_id FROM {c.table} FINAL WHERE {c.where(f, t)} AND device_id NOT LIKE 'TEST-%' "
                  f"GROUP BY device_id ORDER BY count() DESC LIMIT 1")[0]['device_id']
    texts = pick_texts(c, f, t)
    print(f'# 기간 {iso(f)} ~ {iso(t)} · 장비 하나: {device} · 쪽 크기 {a.page} · 비교 상한 {a.cap}행')
    timings = []
    for kind, text in texts:
        for scope, dev in (('전체 장비', None), ('장비 하나', device)):
            cond = 'position(search_text, {x:String}) > 0'
            w = c.where(f, t, dev)
            total = int(c.ch(f'SELECT count() AS n FROM {c.table} FINAL WHERE {w} AND {cond}', {'x': text})[0]['n'])
            direct = [(r['device_id'], r['source'], int(r['o'])) for r in c.ch(
                f'SELECT device_id, source, toUInt64(`offset`) AS o FROM {c.table} FINAL WHERE {w} AND {cond} '
                f'ORDER BY {ORDER_DESC} LIMIT {a.cap}', {'x': text})]
            body = {'from': iso(f), 'to': iso(t), 'noise': 'include', 'text': text, 'limit': a.page,
                    **({'device_ids': [dev]} if dev else {})}
            got, cursor, pages, status, first_ms = [], None, 0, 200, None
            while len(got) < a.cap:
                s, res, _, ms = c.post(SEARCH, {**body, **({'cursor': cursor} if cursor else {})})
                first_ms = first_ms if first_ms is not None else ms
                if s != 200:
                    status = s
                    break
                pages += 1
                got += row_ids(res['rows'])
                cursor = res.get('next_cursor')
                if not cursor:
                    break
            timings.append(first_ms)
            # 직접 쿼리는 cap행까지. cap이 쪽 크기의 배수라 API도 min(전체, cap)행에서 멈춘다.
            ok = status == 200 and got[:a.cap] == direct and len(got) == min(total, a.cap)
            c.check(f'{scope} · {kind}(길이 {len(text)}): API {len(got)}행({pages}쪽) = 직접 {len(direct)}행(전체 {total}, 순서까지)',
                    ok, len(direct), (status, len(got)), first_page_ms=first_ms, total=total, kind=kind, scope=scope)
            if got:
                c.check(f'{scope} · {kind}: 중복 identity 없음', len(set(got)) == len(got), len(got), len(set(got)))
    ts = sorted(timings)
    c.extra['accuracy'] = {'from': iso(f), 'to': iso(t), 'device': device, 'page': a.page, 'cap': a.cap,
                           'first_page_ms_p50': ts[len(ts) // 2], 'first_page_ms_max': ts[-1]}


# ==================================================================== synth
def cmd_synth(c: Ctx, a) -> None:
    if a.drop:
        before = int(c.ch(f"SELECT count() AS n FROM {c.table} WHERE device_id LIKE '{SYNTH_PREFIX}%'")[0]['n'])
        c.ch_exec(f"ALTER TABLE {c.table} DELETE WHERE device_id LIKE '{SYNTH_PREFIX}%' SETTINGS mutations_sync = 2")
        after = int(c.ch(f"SELECT count() AS n FROM {c.table} WHERE device_id LIKE '{SYNTH_PREFIX}%'")[0]['n'])
        c.check(f'지어낸 줄 지움({before} → {after})', after == 0, 0, after)
        return
    n = a.rows
    span_ms = SYNTH_DAYS * 86400 * 1000
    t0 = int(SYNTH_FROM.timestamp() * 1000)
    words = "alpha beta gamma delta epsilon zeta eta theta iota kappa lambda mu nu xi omicron pi rho sigma tau"
    # 한 줄 ≈ 160바이트. 줄마다 숫자 · 코드가 달라 검색어마다 일치 수가 다르다(gamma: 전부, k17: 1/97, v4242: 1/10000).
    data = (f"concat('{{\"msg\":\"synthetic {words} v', toString(number % 10000), '\",\"code\":\"k', toString(number % 97), "
            f"'\",\"result\":\"', if(number % 50 = 0, 'fail', 'ok'), '\"}}')")
    t = time.perf_counter()
    c.ch_exec(f"""
        INSERT INTO {c.table} (schema_version, device_id, source, `offset`, log_family, log_type, collected_at, received_at,
            event_time, event_time_source, level, event_group, event_name, parse_status, parse_error, shape, raw_input, data_input)
        SELECT 1, concat('{SYNTH_PREFIX}', toString(number % 8)), concat('/synthetic/dsh508/run-', toString(number % 8), '/main.log'),
            intDiv(number, 8) * 200, 'synthetic', 'synthetic', fromUnixTimestamp64Micro(toInt64(({t0} + intDiv(number * {span_ms}, {n})) * 1000), 'UTC'),
            fromUnixTimestamp64Milli(toInt64({t0} + intDiv(number * {span_ms}, {n})), 'UTC'),
            fromUnixTimestamp64Milli(toInt64({t0} + intDiv(number * {span_ms}, {n})), 'UTC'), 'line',
            multiIf(number % 1000 = 0, 'ERROR', number % 20 = 0, 'WARN', 'INFO'), 'synthetic', 'SYNTH_EVENT', 'ok', '', '',
            {data}, {data}
        FROM numbers({n}) SETTINGS max_insert_threads = 4, max_block_size = 1000000""")
    secs = round(time.perf_counter() - t, 1)
    got = int(c.ch(f"SELECT count() AS n FROM {c.table} WHERE device_id LIKE '{SYNTH_PREFIX}%'")[0]['n'])
    c.check(f'지어낸 줄 {n}행 넣음({secs}s, 장비 8대 · {iso(SYNTH_FROM)}부터 {SYNTH_DAYS}일)', got == n, n, got)


# ==================================================================== limits
def query_log(c: Ctx, since: datetime) -> dict:
    """since 이후 검색 쿼리를 검색 하나(searchId)마다 묶는다. 서버가 query_id를 sto403-search-<searchId>-<단계>-<uuid>로 붙인다(SQL 주석은 query_log에서 빠진다)."""
    c.ch_exec('SYSTEM FLUSH LOGS')
    rows = c.ch(f"""
        SELECT substring(query_id, 15, 36) AS sid, count() AS runs, uniqExact(query_id) AS ids,
               countIf(exception_code != 0) AS errors, groupUniqArray(exception_code) AS codes,
               max(query_duration_ms) AS max_ms, sum(query_duration_ms) AS sum_ms,
               toUnixTimestamp64Milli(min(query_start_time_microseconds)) AS first_ms,
               toUnixTimestamp64Milli(max(event_time_microseconds)) AS last_ms
        FROM system.query_log
        WHERE event_time >= toDateTime('{since.strftime('%Y-%m-%d %H:%M:%S')}', 'UTC') - 1
          AND type IN ('QueryFinish', 'ExceptionWhileProcessing', 'ExceptionBeforeStart')
          AND query_id LIKE 'sto403-search-%'
        GROUP BY sid ORDER BY first_ms""")
    return {r['sid']: r for r in rows}


def running(c: Ctx) -> int:
    return int(c.ch("SELECT count() AS n FROM system.processes WHERE query_id LIKE 'sto403-search-%'")[0]['n'])


def cmd_limits(c: Ctx, a) -> None:
    f = SYNTH_FROM
    t = f + timedelta(days=SYNTH_DAYS)
    seq = iter(range(1_000_000))

    def heavy() -> dict:
        # VARY: 요청마다 지어낸 줄에 없는 한글 한 글자를 쓴다. 같은 조건을 되풀이하면 ClickHouse 조건 캐시가
        # 걸러 둔 결과를 다시 써서 두 번째부터 빨라지므로, 매번 끝까지 읽는(무거운) 검색이 되게 한다.
        # SPARSE: 요청마다 다른, 1/10000만 맞는 값('v<n> ' — 지어낸 줄 10,000줄마다 한 줄). 결과가 limit을 채우려면
        # 묶음(128행)을 여러 번 돌아야 하는 검색이다.
        i = next(seq)
        text = (chr(0xAC00 + i) if a.text == 'VARY' else f'v{1000 + i} ' if a.text == 'SPARSE' else a.text)
        return {'from': iso(f), 'to': iso(t), 'noise': 'include', 'limit': a.limit, 'text': text}
    n = int(c.ch(f"SELECT count() AS n FROM {c.table} WHERE {c.where(f, t)} AND device_id LIKE '{SYNTH_PREFIX}%'")[0]['n'])
    print(f'# 무거운 검색: 지어낸 줄 {n}행 · 7일 · 전체 장비 · text {a.text if a.text in ("VARY", "SPARSE") else f"길이 {len(a.text)}"} · limit {a.limit}')
    if n == 0:
        c.check('지어낸 줄이 있음(synth --rows 먼저)', False, '>0', 0)
        return

    # ① 하나만: 상태 · 걸린 시간 · DB에서 몇 번 돌았나
    since = datetime.now(timezone.utc)
    singles = []
    for i in range(a.repeat):
        s, body, headers, ms = c.post(SEARCH, heavy(), timeout=300)
        singles.append({'status': s, 'ms': ms, 'error': (body or {}).get('error'), 'rows': len((body or {}).get('rows') or []),
                        'retry_after': headers.get('Retry-After')})
    log = query_log(c, since)
    for i, r in enumerate(singles):
        print(f"  단독 {i + 1}: {r['status']} {r['error'] or ''} {r['ms']}ms 행 {r['rows']}")
    c.extra['single'] = {'requests': singles, 'searches': list(log.values())}
    for r in singles:
        if r['status'] == 200 and a.text in ('VARY', 'SPARSE'):
            if a.text == 'SPARSE':
                c.check('단독 200이면 limit만큼 채움(일치 10,000행 중)', r['rows'] == a.limit, a.limit, r['rows'])
                break
            c.check('단독 200이면 결과 = 직접 쿼리(없는 글자 → 0행)', r['rows'] == 0, 0, r['rows'])
            break
        if r['status'] == 200:
            direct = [(x['device_id'], x['source'], int(x['o'])) for x in c.ch(
                f"SELECT device_id, source, toUInt64(`offset`) AS o FROM {c.table} FINAL WHERE {c.where(f, t)} "
                f"AND position(search_text, {{x:String}}) > 0 ORDER BY {ORDER_DESC} LIMIT {a.limit}", {'x': a.text})]
            c.check('단독 200이면 결과 = 직접 쿼리(일부 결과 아님)', r['rows'] == len(direct), len(direct), r['rows'])
            break
    for r in singles:
        if r['status'] != 200:
            c.check('실패는 200 빈/일부 결과가 아니라 오류 응답', r['status'] >= 500 and r['rows'] == 0, '5xx', r['status'])
    c.note('단독 검색의 DB 실행', searches=len(log), runs=[x['runs'] for x in log.values()],
           query_ids=[x['ids'] for x in log.values()], errors=[x['errors'] for x in log.values()],
           codes=[x['codes'] for x in log.values()], max_ms=[x['max_ms'] for x in log.values()])

    # ② 동시: concurrency개를 한꺼번에
    since = datetime.now(timezone.utc)
    out: list[dict] = []
    lock = threading.Lock()

    def one():
        s, body, headers, ms = c.post(SEARCH, heavy(), timeout=300)
        with lock:
            out.append({'status': s, 'ms': ms, 'error': (body or {}).get('error'), 'retry_after': headers.get('Retry-After'),
                        'rows': len((body or {}).get('rows') or [])})
    threads = [threading.Thread(target=one) for _ in range(a.concurrency)]
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    by = Counter((r['status'], r['error']) for r in out)
    c.extra['concurrent'] = {'n': a.concurrency, 'requests': out, 'searches': list(query_log(c, since).values())}
    c.note(f'동시 {a.concurrency}개', statuses={f'{k[0]} {k[1] or ""}'.strip(): v for k, v in by.items()},
           retry_after=sorted({str(r['retry_after']) for r in out if r['status'] == 503}),
           ms_max=max(r['ms'] for r in out))
    rejected = [r for r in out if r['status'] == 503 and r['ms'] < 1000]
    c.check(f'동시 {a.concurrency}개 중 상한(4) 넘친 것은 바로 503(1초 안)', len(rejected) >= max(0, a.concurrency - 4), a.concurrency - 4, len(rejected))
    c.check('200이 아닌 응답에 행 없음', all(r['rows'] == 0 for r in out if r['status'] != 200), 0,
            [r['rows'] for r in out if r['status'] != 200])

    # ③ 끊기: 보내고 cut초 뒤 연결을 닫는다 → DB 쿼리가 계속 도는지
    u = urllib.parse.urlparse(c.api)
    since = datetime.now(timezone.utc)
    conn = http.client.HTTPConnection(u.hostname, u.port or 80, timeout=300)
    conn.request('POST', SEARCH, body=json.dumps(heavy()), headers={'content-type': 'application/json'})
    time.sleep(a.cut)
    cut_at = time.time()
    conn.sock.close()
    conn.close()
    seen, last_running = [], cut_at
    while time.time() - cut_at < a.watch:
        k = running(c)
        seen.append(k)
        if k:
            last_running = time.time()
        elif time.time() - last_running > 2:
            break
        time.sleep(0.2)
    log = query_log(c, since)
    started_after = sum(1 for x in log.values() if x['last_ms'] / 1000 > cut_at)
    c.extra['cancel'] = {'cut_s': a.cut, 'running_samples': seen, 'searches': list(log.values())}
    c.note('끊은 뒤', ran_more_s=round(max(0.0, last_running - cut_at), 1),
           runs=[x['runs'] for x in log.values()], finished_after_cut=started_after,
           codes=[x['codes'] for x in log.values()])


# ==================================================================== interfere
def ingest_delay(c: Ctx, start: float, end: float) -> dict:
    """[start, end)에 받은 실제 장비 줄의 수신 → 저장 지연(stored_at - received_at)과 받은 줄 수."""
    r = c.ch(f"""
        SELECT count() AS n, round(count() / {end - start}, 1) AS per_s,
               quantile(0.5)(d) AS p50_ms, quantile(0.95)(d) AS p95_ms, max(d) AS max_ms
        FROM (SELECT toUnixTimestamp64Milli(stored_at) - toUnixTimestamp64Milli(received_at) AS d FROM {c.table}
              WHERE received_at >= fromUnixTimestamp64Milli({int(start * 1000)}, 'UTC')
                AND received_at < fromUnixTimestamp64Milli({int(end * 1000)}, 'UTC')
                AND device_id NOT LIKE 'TEST-%')""")[0]
    return {k: (round(float(v), 1) if k != 'n' else int(v)) for k, v in r.items()}


def cmd_interfere(c: Ctx, a) -> None:
    """수집이 도는 동안: 검색 없음 → 무거운 검색을 동시 N개로 계속 → 검색 없음. 구간마다 수신 → 저장 지연을 비교한다."""
    f = SYNTH_FROM
    t = f + timedelta(days=SYNTH_DAYS)
    seq = iter(range(100_000, 10_000_000))
    phases, searches = [], []

    def run_phase(name: str, load: bool):
        start = time.time()
        stop = threading.Event()
        lock = threading.Lock()

        def worker():
            while not stop.is_set():
                with lock:
                    text = chr(0xAC00 + next(seq) % 11000)
                s, body, _, ms = c.post(SEARCH, {'from': iso(f), 'to': iso(t), 'noise': 'include', 'limit': 500, 'text': text},
                                        timeout=300)
                with lock:
                    searches.append({'phase': name, 'status': s, 'ms': ms})
        threads = [threading.Thread(target=worker) for _ in range(a.concurrency)] if load else []
        for th in threads:
            th.start()
        time.sleep(a.phase_sec)
        stop.set()
        for th in threads:
            th.join()
        end = time.time()
        phases.append({'phase': name, 'search_load': load, 'start': start, 'end': end})
        print(f'  {name}: {round(end - start)}s', flush=True)

    print(f'# 수집 중 검색 간섭: 구간 {a.phase_sec}s × 3, 검색 동시 {a.concurrency}개(지어낸 줄 7일 끝까지 읽기)')
    run_phase('검색 없음 1', False)
    run_phase('무거운 검색', True)
    run_phase('검색 없음 2', False)
    time.sleep(a.settle)  # 마지막 구간 줄이 저장될 시간
    rows = []
    for ph in phases:
        d = ingest_delay(c, ph['start'], ph['end'])
        ss = [x for x in searches if x['phase'] == ph['phase']]
        row = {'phase': ph['phase'], **d, 'searches': len(ss), 'search_200': sum(1 for x in ss if x['status'] == 200),
               'search_503': sum(1 for x in ss if x['status'] == 503),
               'search_ms_p50': sorted(x['ms'] for x in ss)[len(ss) // 2] if ss else None}
        rows.append(row)
        c.note(ph['phase'], **row)
    c.extra['interfere'] = {'phase_sec': a.phase_sec, 'concurrency': a.concurrency, 'phases': rows}
    c.check('세 구간 모두 수집된 줄이 있음(수집이 돌고 있었음)', all(r['n'] > 0 for r in rows), '>0', [r['n'] for r in rows])


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('--api', default='http://127.0.0.1:18000')
    p.add_argument('--container', default='oht-lb-clickhouse-1')
    p.add_argument('--table', default='oht.logs_v2')
    p.add_argument('--json', help='결과(건수 · 상태 · 시간)를 저장할 파일')
    sub = p.add_subparsers(dest='cmd', required=True)
    sub.add_parser('bounds')
    s = sub.add_parser('accuracy')
    s.add_argument('--from', dest='frm', required=True)
    s.add_argument('--to', required=True)
    s.add_argument('--page', type=int, default=500)
    s.add_argument('--cap', type=int, default=3000, help='커서로 넘겨 비교할 최대 행 수(--page의 배수)')
    s = sub.add_parser('synth')
    s.add_argument('--rows', type=int, default=20_000_000)
    s.add_argument('--drop', action='store_true')
    s = sub.add_parser('limits')
    s.add_argument('--text', default='gamma', help='지어낸 줄 검색어(gamma: 전부 일치, k17: 1/97, v4242: 1/10000, VARY: 요청마다 없는 한글 한 글자 — 끝까지 읽음)')
    s.add_argument('--limit', type=int, default=500)
    s.add_argument('--repeat', type=int, default=3)
    s.add_argument('--concurrency', type=int, default=8)
    s.add_argument('--cut', type=float, default=0.5, help='보내고 몇 초 뒤 끊을지')
    s.add_argument('--watch', type=float, default=60)
    s = sub.add_parser('interfere')
    s.add_argument('--phase-sec', type=int, default=120)
    s.add_argument('--concurrency', type=int, default=4)
    s.add_argument('--settle', type=int, default=15)
    a = p.parse_args()
    c = Ctx(a)
    {'bounds': cmd_bounds, 'accuracy': cmd_accuracy, 'synth': cmd_synth, 'limits': cmd_limits, 'interfere': cmd_interfere}[a.cmd](c, a)
    checks = [r for r in c.results if not r.get('note')]
    failed = [r for r in checks if not r['ok']]
    print(f'\n{len(checks) - len(failed)}/{len(checks)} 통과')
    if a.json:
        pathlib.Path(a.json).parent.mkdir(parents=True, exist_ok=True)
        with open(a.json, 'w', encoding='utf-8') as fp:
            json.dump({'cmd': a.cmd, 'at': iso(datetime.now(timezone.utc)), 'checks': c.results, **c.extra},
                      fp, ensure_ascii=False, indent=1)
    return 1 if failed else 0


if __name__ == '__main__':
    sys.exit(main())
