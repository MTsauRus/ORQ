#!/usr/bin/env python3
"""B-3 로그 검색 집계 성능 측정기(P1~P13). 표준 라이브러리만 쓴다. (B-2판은 stats_bench.b2.py로 보존)

SQL은 templates.json(B-1에서 검증한 DocumentedLogReader.build() + 집계 감싸기를 StatsSqlDump가 뽑은 것)을 그대로 쓰고
실행할 때 파라미터 값만 바꾼다. 쿼리는 순차 실행, 사례마다 3회. 한도는 LIMITS로 고정이며 어떤 쿼리도 이 값을 넘지 못한다.

안전장치
- 보낼 수 있는 쿼리 종류는 ALLOWED_KINDS뿐이다(종류마다 허용 플래그가 다름). 다른 종류는 보내기 전에 막는다.
- 측정 쿼리(case-*)의 총 횟수는 계획 수를 넘을 수 없다.
- 접속 정보는 환경 변수 CH_USER · CH_PASSWORD. 결과 파일에 검색어 원문을 남기지 않는다(길이 · 해시만).
- --test-* · --write-resolved · --keep-agg는 --allow-test-options가 있어야 쓸 수 있다(격리 DB dry-run 전용).
"""
import argparse, hashlib, http.client, json, re, statistics, sys, time, urllib.error, urllib.parse, urllib.request, uuid, os
from datetime import datetime, timezone

LIMIT_MS = 10_000
LIMIT_MEM = 268_435_456
LIMITS = {  # 모든 쿼리(측정 · 준비 · 지표)에 붙는 설정
    'max_execution_time': '10',
    'max_memory_usage': str(LIMIT_MEM),
    'max_threads': '2',
    'use_skip_indexes_if_final_exact_mode': '1',
    'optimize_move_to_prewhere_if_final': '0',
    'use_query_condition_cache': '0',
    'max_result_bytes': '8388608',
    'result_overflow_mode': 'throw',
    'output_format_json_quote_64bit_integers': '0',
}
FIXED = {'use_skip_indexes_if_final_exact_mode': '1', 'optimize_move_to_prewhere_if_final': '0', 'use_query_condition_cache': '0'}
CAPPED = {'max_execution_time': 10, 'max_memory_usage': LIMIT_MEM, 'max_threads': 2}
RUNS = 3
DEVICES_NEEDED = 100
STAGES = {'1': ['P4', 'P1']}
ACCURACY_SCOPE = {
    'A_isolated_java_compare': '완료 — 격리 ClickHouse(26.8.34.13 · 26.10.3.7) · 가짜 데이터에서 실제 DocumentedLogReader.search() 목록과 집계 비교 '
                               '(B-1: 이름 붙인 42 · 무작위 120 · 병합 전/후, B-2 dry-run: 46/46)',
    'B_ssd_internal_sums': '이번 실행에서 확인 — 사례별 accuracy.internal_invariants(전체 = 장비별 합 = 시간대별 합[= 사유별 합]) · 3회 결과 동일 · P13 A=B',
    'C_ssd_java_independent': '미실시 — 측정 DB에는 검색 API가 없어 독립 비교를 하지 않았다. 내부 합계 일치는 독립 검증이 아니다',
}


class Blocked(Exception):
    pass


class Ch:
    """ClickHouse HTTP. 모든 요청은 run()을 지나며 종류 허용 · 한도 강제 · 감사 기록을 거친다."""

    def __init__(self, url, database, http_timeout, allowed, heavy_budget, lower=None):
        self.url, self.database, self.http_timeout = url.rstrip('/') + '/', database, http_timeout
        self.user, self.password = os.environ.get('CH_USER', 'default'), os.environ.get('CH_PASSWORD', '')
        self.allowed, self.heavy_budget, self.heavy_used = set(allowed), heavy_budget, 0
        self.settings = dict(LIMITS)
        for k, v in (lower or {}).items():  # 시험용: 측정 쿼리 한도를 낮추는 것만 허용
            if int(v) > CAPPED[k]: raise SystemExit('한도를 올릴 수 없음')
            self.settings[k] = str(v)
        self.audit = []

    @staticmethod
    def esc(v):  # ClickHouse HTTP 파라미터는 Escaped 형식(LogReader.query와 같은 처리)
        if isinstance(v, bool): return '1' if v else '0'
        if not isinstance(v, str): return str(v)
        return v.replace('\\', '\\\\').replace('\t', '\\t').replace('\n', '\\n').replace('\r', '\\r').replace('\0', '\\0')

    def effective(self, kind, extra):
        base = dict(LIMITS) if not kind.startswith('case-') else dict(self.settings)  # 낮춘 시험 한도는 측정 쿼리에만
        for k, v in (extra or {}).items():
            if k in CAPPED: base[k] = str(min(int(v), int(base[k])))   # extra는 한도를 낮출 수만 있다
            elif k in FIXED: continue                                    # 고정값은 바꿀 수 없다
            else: base[k] = str(v)
        for k, cap in CAPPED.items():
            if int(base[k]) > cap: raise Blocked(f'{k} 한도 초과 시도')
        for k, v in FIXED.items():
            if base[k] != v: raise Blocked(f'{k} 고정값 변경 시도')
        return base

    def run(self, kind, sql, params=None, query_id=None, extra=None):
        if kind not in self.allowed: raise Blocked(f'허용되지 않은 쿼리 종류: {kind}')
        if kind.startswith('case-'):
            if self.heavy_used >= self.heavy_budget: raise Blocked('측정 쿼리 계획 수 초과')
            self.heavy_used += 1
        s = self.effective(kind, extra)
        # wait_end_of_query=1: 서버가 결과를 다 만든 뒤 보낸다 → 실행 중 오류(159 · 241)가 200 헤더 뒤 끊김이 아니라 HTTP 오류 + 코드로 온다
        qs = {'database': self.database, 'default_format': 'JSONEachRow', 'wait_end_of_query': '1', **s}
        if query_id: qs['query_id'] = query_id
        for k, v in (params or {}).items(): qs['param_' + k] = self.esc(v)
        req = urllib.request.Request(self.url + '?' + urllib.parse.urlencode(qs), data=sql.encode(), method='POST')
        req.add_header('X-ClickHouse-User', self.user); req.add_header('X-ClickHouse-Key', self.password)
        t0 = time.monotonic()
        try:
            with urllib.request.urlopen(req, timeout=self.http_timeout) as r:
                body = r.read().decode()
            out = {'status': 'OK', 'rows': [json.loads(l) for l in body.splitlines() if l.strip()], 'code': 0}
        except urllib.error.HTTPError as e:
            body = e.read().decode(errors='replace')
            code = e.headers.get('X-ClickHouse-Exception-Code')
            if not code:
                m = re.search(r'Code: (\d+)', body); code = m.group(1) if m else None
            code = int(code) if code else -1
            name = re.search(r'\(([A-Z_]+)\)', body)  # 메시지에는 조건 값이 섞일 수 있어 코드 이름만 남긴다
            out = {'status': {159: 'TIMEOUT', 241: 'MEMORY'}.get(code, 'DB_ERROR'), 'rows': None, 'code': code,
                   'message': name.group(1) if name else 'HTTP ' + str(e.code)}
        except (urllib.error.URLError, ConnectionError, TimeoutError, http.client.HTTPException, OSError) as e:
            out = {'status': 'CONNECTION', 'rows': None, 'code': None, 'message': type(e).__name__}
        out['client_ms'] = round((time.monotonic() - t0) * 1000, 1); out['query_id'] = query_id
        self.audit.append({'kind': kind, 'query_id': query_id, 'status': out['status'], 'code': out['code'], 'client_ms': out['client_ms'],
                           'limits': {k: s[k] for k in ('max_execution_time', 'max_memory_usage', 'max_threads', *FIXED)}})
        return out


def iso_ms(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).isoformat(timespec='milliseconds').replace('+00:00', 'Z')


def to_ms(s):
    return int(datetime.fromisoformat(s.replace('Z', '+00:00')).timestamp() * 1000)


def escape_like(t):  # DocumentedLogReader.escapeLike와 같음
    return t.replace('\\', '\\\\').replace('%', '\\%').replace('_', '\\_')


def h8(s):
    return hashlib.sha256(s.encode()).hexdigest()[:8]


def qid(tag):
    return f'b3-{tag}-{uuid.uuid4().hex[:8]}'


# ---------------------------------------------------------------- 실행 값 정하기
def pick_devices(ch, anchor_ms, a, log):
    """서로 다른 장비 100대. 모자라면 채우지 않고 None(→ P4 · P5 INSUFFICIENT_SAMPLE)."""
    if a.devices_file:
        ids = [l.strip() for l in open(a.devices_file) if l.strip()]
        log['devices'] = {'source': 'file', 'listed': len(ids)}
    else:
        f = anchor_ms - a.devices_window_min * 60_000
        r = ch.run('prep-devices', 'SELECT DISTINCT device_id FROM logs_v2 WHERE event_time >= fromUnixTimestamp64Milli({f:Int64}, \'UTC\') '
                   'AND event_time < fromUnixTimestamp64Milli({t:Int64}, \'UTC\') LIMIT 100', {'f': f, 't': anchor_ms}, qid('prep-devices'))
        log['devices'] = {'source': f'auto(DISTINCT · LIMIT 100 · [{iso_ms(f)}, {iso_ms(anchor_ms)}))', 'status': r['status'], 'code': r['code'], 'client_ms': r['client_ms']}
        if r['status'] != 'OK': log['devices']['distinct'] = 'N/A'; return None
        ids = [x['device_id'] for x in r['rows']]
    uniq = sorted(set(ids))
    log['devices']['distinct'] = len(uniq)
    log['devices']['used'] = DEVICES_NEEDED if len(uniq) >= DEVICES_NEEDED else 0
    return uniq[:DEVICES_NEEDED] if len(uniq) >= DEVICES_NEEDED else None


TOKEN = re.compile(r'[A-Za-z][A-Za-z0-9_]{3,}')


def pick_texts(ch, anchor_ms, a, log):
    """표본에서 흔한 · 드문 검색어를 고른다. 기록은 기간 · 표본 행 수 · 빈도 · 비율뿐(원문 없음)."""
    f = anchor_ms - a.text_sample_min * 60_000
    info = {'sample_window': [iso_ms(f), iso_ms(anchor_ms)], 'sample_window_min': a.text_sample_min,
            'sample_unit': '물리 행(FINAL 없음) · LIMIT 20000 · 순서 미지정(창 전체를 고르게 대표한다는 보장 없음)',
            'match_rule': '검색은 search_text 부분 일치(LIKE)라 다른 토큰 안에 들어 있어도 맞는다 → 실측 비율은 표본 빈도보다 클 수 있음'}
    common, rare = a.common_text, a.rare_text
    if common and rare: info['sample_window'] = 'N/A(직접 지정 · 표본 쿼리 없음)'
    freq, n = {}, 0
    if not (common and rare):
        r = ch.run('prep-texts', 'SELECT search_text FROM logs_v2 WHERE event_time >= fromUnixTimestamp64Milli({f:Int64}, \'UTC\') '
                   'AND event_time < fromUnixTimestamp64Milli({t:Int64}, \'UTC\') LIMIT 20000', {'f': f, 't': anchor_ms}, qid('prep-texts'))
        info['query'] = {'status': r['status'], 'code': r['code'], 'client_ms': r['client_ms']}
        if r['status'] == 'OK':
            n = len(r['rows'])
            for row in r['rows']:
                for tok in set(TOKEN.findall(row.get('search_text') or '')): freq[tok] = freq.get(tok, 0) + 1
            if freq:
                common = common or max(sorted(freq), key=lambda k: freq[k])
                # 드문 검색어: 표본에 한 번 나온 토큰 중 흔한 검색어와 다르고, 흔한 검색어를 포함하지도 포함되지도 않는 것
                singles = sorted(k for k, v in freq.items() if v == 1 and k != common and common not in k and k not in common)
                rare = rare or (singles[len(singles) // 2] if singles else None)
                if not singles and not a.rare_text: info['rare_pick'] = '표본에 한 번만 나온 다른 토큰이 없어 고르지 못함 → P9 SKIPPED'
    info['sample_rows'] = n if not (a.common_text and a.rare_text) else 'N/A(직접 지정)'
    if isinstance(info['sample_rows'], int):
        info['sample_sufficient'] = info['sample_rows'] >= a.text_min_sample
        if not info['sample_sufficient']: info['sample_note'] = f'표본 {n}줄 < {a.text_min_sample}줄 — 흔함 · 드묾 판단 근거가 약함'
    for name, w, given in (('common', common, a.common_text), ('rare', rare, a.rare_text)):
        if not w: info[name] = None; continue
        e = {'len': len(w), 'sha8': h8(w), 'source': 'args' if given else 'auto'}
        if not given and n:
            e['sample_count'] = freq.get(w, 0); e['sample_rate'] = round(freq.get(w, 0) / n, 6)
        else:
            e['sample_count'] = e['sample_rate'] = 'N/A(직접 지정 · 표본 없음)'
        info[name] = e
    log['texts'] = info
    return common, rare


def representativeness(report, a):
    """측정에 이미 실행한 쿼리 결과만으로 실제 기간의 일치 비율을 계산(추가 쿼리 없음): P8/P9 total ÷ P1/P2 total."""
    by = {c['id']: c for c in report['cases']}
    out = {'rule': f'흔함 = 실측 비율 ≥ {a.common_min_rate}, 드묾 = 실측 비율 ≤ {a.rare_max_rate} '
                   '(분모: 같은 기간 · 같은 noise(include) · 조건 없는 P1/P2 논리 행 수, 분자: P8/P9 논리 행 수)'}
    t = report['prep'].get('texts', {})
    out['sample'] = {'window': t.get('sample_window'), 'rows': t.get('sample_rows'), 'sufficient': t.get('sample_sufficient', 'N/A')}
    out['note'] = '실측 비율은 측정에 이미 실행한 집계 결과로 계산했다(추가 쿼리 없음). 표본과 측정 기간이 달라 표본 빈도는 참고값이다'
    for name, cases, ok in (('common', (('1h', 'P8a', 'P1'), ('24h', 'P8b', 'P2')), lambda x: x >= a.common_min_rate),
                            ('rare', (('1h', 'P9a', 'P1'), ('24h', 'P9b', 'P2')), lambda x: x <= a.rare_max_rate)):
        r = {}
        for span, num, den in cases:
            n_, d_ = by.get(num, {}), by.get(den, {})
            if n_.get('verdict') in ('PASS', 'FAIL') and isinstance(n_.get('logical_total'), int) and isinstance(d_.get('logical_total'), int) and d_['logical_total'] > 0:
                rate = n_['logical_total'] / d_['logical_total']
                r[span] = {'measured_rate': round(rate, 6), 'window_vs_sample': f"{ {'1h': 60, '24h': 1440}[span] / a.text_sample_min:.0f}배",
                           'confirmed': '확인됨' if ok(rate) else '기준 미달 — 대표성 없음'}
            else:
                r[span] = {'measured_rate': 'N/A', 'confirmed': f'미확인 — {num} 또는 {den} 결과 없음({n_.get("verdict")}/{d_.get("verdict")})'}
        out[name] = r
    return out


# ---------------------------------------------------------------- 결과 해석
def parse_A(rows, failed):
    g = {'total': None, 'errors': None, 'last_error_ms': None, 'devices': {}, 'buckets': {}, 'reasons': {}}
    for r in rows:
        gd, gb, gr = int(r['g_device']), int(r['g_bucket']), int(r.get('g_reason', 1))
        if gd == 1 and gb == 1 and gr == 1:
            g['total'], g['errors'] = int(r['total']), int(r['errors'])
            g['last_error_ms'] = int(r['last_error_ms']) if g['errors'] else None
        elif gd == 0: g['devices'][r['device_id']] = [int(r['total']), int(r['errors'])]
        elif gb == 0: g['buckets'][int(r['bucket_ms'])] = [int(r['total']), int(r['errors'])]
        elif gr == 0: g['reasons'][r['failure_reason']] = int(r['total'])
    if g['total'] is None: g['total'], g['errors'] = 0, 0  # 입력 0행이면 GROUPING SETS 결과가 비어 있을 수 있음 → 0
    if failed: g.pop('errors'); g.pop('last_error_ms')
    return g


def parse_B(parts, failed):
    g = {'devices': {}, 'buckets': {}, 'reasons': {}}
    t = parts['total'][0] if parts['total'] else {'total': 0, 'errors': 0, 'last_error_ms': 0}
    g['total'], g['errors'] = int(t['total']), int(t['errors'])
    g['last_error_ms'] = int(t['last_error_ms']) if g['errors'] else None
    for r in parts['device']: g['devices'][r['device_id']] = [int(r['total']), int(r['errors'])]
    for r in parts['bucket']: g['buckets'][int(r['bucket_ms'])] = [int(r['total']), int(r['errors'])]
    for r in parts.get('reason', []): g['reasons'][r['failure_reason']] = int(r['total'])
    if failed: g.pop('errors'); g.pop('last_error_ms')
    return g


def invariants(g, failed, from_ms, to_ms, bucket_s):
    bad = []
    if sum(v[0] for v in g['devices'].values()) != g['total']: bad.append('장비 합≠total')
    if sum(v[0] for v in g['buckets'].values()) != g['total']: bad.append('칸 합≠total')
    if not failed:
        if sum(v[1] for v in g['devices'].values()) != g['errors']: bad.append('장비 오류 합≠errors')
        if sum(v[1] for v in g['buckets'].values()) != g['errors']: bad.append('칸 오류 합≠errors')
    elif sum(g['reasons'].values()) != g['total']: bad.append('사유 합≠total')
    bms = bucket_s * 1000; first = from_ms // bms * bms
    n = -(-(to_ms - first) // bms)
    if n > 200: bad.append(f'칸 수 {n} > 200')
    if set(g['buckets']) - {first + i * bms for i in range(n)}: bad.append('계약 칸 밖의 집계 칸')
    return bad


def comparable(g):
    return {k: g[k] for k in ('total', 'errors', 'devices', 'buckets', 'reasons') if k in g}


# ---------------------------------------------------------------- 지표
METRIC_SQL = """SELECT query_id, type, query_duration_ms, memory_usage, read_rows, read_bytes,
 ProfileEvents['SelectedParts'] AS selected_parts, ProfileEvents['SelectedMarks'] AS selected_marks, exception_code
FROM system.query_log WHERE event_date >= yesterday() AND type != 'QueryStart' AND has({ids:Array(String)}, query_id)"""
METRIC_KEYS = ('duration_ms', 'memory_bytes', 'read_rows', 'read_bytes', 'selected_parts', 'selected_marks', 'log_exception_code')


def collect_metrics(ch, ids, wait_s, flush):
    if flush: ch.run('flush', 'SYSTEM FLUSH LOGS', None, qid('flush'))
    deadline, found = time.monotonic() + wait_s, {}
    while True:
        r = ch.run('metrics', METRIC_SQL, {'ids': '[' + ','.join("'" + i + "'" for i in ids) + ']'}, None)
        if r['status'] == 'OK':
            for row in r['rows']: found[row['query_id']] = row
        if len(found) == len(ids) or time.monotonic() >= deadline: break
        time.sleep(1)
    return found


def metric_view(m):
    if not m: return {k: 'N/A' for k in METRIC_KEYS}
    return {'duration_ms': int(m['query_duration_ms']), 'memory_bytes': int(m['memory_usage']), 'read_rows': int(m['read_rows']),
            'read_bytes': int(m['read_bytes']), 'selected_parts': int(m['selected_parts']), 'selected_marks': int(m['selected_marks']),
            'log_exception_code': int(m['exception_code'])}


def med(vals):
    v = [x for x in vals if x != 'N/A']
    return statistics.median(v) if v else 'N/A'


# ---------------------------------------------------------------- 본체
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--url', required=True, help='ClickHouse HTTP 주소')
    ap.add_argument('--database', default='oht')
    ap.add_argument('--anchor', required=True, help="'최근' 기준 시각(ISO UTC) 또는 now")
    ap.add_argument('--stage', choices=['1', '2'], help='1 = 초기 점검(P4, P1만), 2 = 전체 23사례. --only가 없으면 꼭 줘야 함')
    ap.add_argument('--only', default='', help='쉼표로 사례 id 제한')
    ap.add_argument('--templates', default=os.path.join(os.path.dirname(os.path.abspath(__file__)), 'templates.json'))
    ap.add_argument('--devices-file', help='한 줄에 장비 ID 하나. 서로 다른 100대 이상이어야 P4 · P5 실행')
    ap.add_argument('--devices-window-min', type=int, default=5, choices=range(1, 61), metavar='1..60', help='자동 장비 고르기 창(분)')
    ap.add_argument('--common-text'); ap.add_argument('--rare-text')
    ap.add_argument('--text-sample-min', type=int, default=5, choices=range(1, 61), metavar='1..60', help='검색어 표본 창(분)')
    ap.add_argument('--common-min-rate', type=float, default=0.01); ap.add_argument('--rare-max-rate', type=float, default=0.001)
    ap.add_argument('--text-min-sample', type=int, default=1000, help='표본 행 수가 이보다 적으면 표본 부족으로 기록')
    ap.add_argument('--data-path', default='held_ms', choices=['held_ms', 'speed']); ap.add_argument('--data-value', type=float, default=1000)
    ap.add_argument('--physical', action='store_true', help='사례마다 FINAL 없는 count() 1회 추가(별도 승인 필요)')
    ap.add_argument('--flush-logs', action='store_true', help='SYSTEM FLUSH LOGS 사용(권한 · 승인 필요)')
    ap.add_argument('--log-wait', type=float, default=15)
    ap.add_argument('--pause', type=float, default=5)
    ap.add_argument('--http-timeout', type=float, default=30)
    ap.add_argument('--out', required=True)
    ap.add_argument('--label', default='')
    ap.add_argument('--allow-test-options', action='store_true', help='격리 DB dry-run 전용 옵션 허용')
    ap.add_argument('--write-resolved', action='store_true'); ap.add_argument('--keep-agg', action='store_true')
    ap.add_argument('--test-lower-memory', type=int); ap.add_argument('--test-lower-timeout', type=int)
    ap.add_argument('--test-timeout-probe', action='store_true'); ap.add_argument('--test-corrupt-b', action='store_true')
    a = ap.parse_args()
    test_opts = [o for o in ('write_resolved', 'keep_agg', 'test_lower_memory', 'test_lower_timeout', 'test_timeout_probe', 'test_corrupt_b') if getattr(a, o)]
    if test_opts and not a.allow_test_options: ap.error(f'{test_opts}는 --allow-test-options(격리 DB dry-run)에서만 쓸 수 있음')
    if not a.stage and not a.only: ap.error('--stage 1|2 또는 --only를 줘야 함')

    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    from pcases import CASES
    only = set(filter(None, a.only.split(','))) or (set(STAGES[a.stage]) if a.stage == '1' else set())
    plan = [c for c in CASES if not only or c[0] in only]
    templates = {t['key']: t for t in json.load(open(a.templates))}
    budget = sum(RUNS * (len(templates[c[0] if c[5].get('data') != 'PATH' else f'{c[0]}:{a.data_path}']['sql_B']) if c[4] == 'B' else 1)
                 + (1 if a.physical else 0) for c in plan)
    allowed = {'prep-version', 'prep-parts', 'prep-devices', 'prep-texts', 'metrics', 'case-A', 'case-B'}
    if a.physical: allowed.add('case-physical')
    if a.flush_logs: allowed.add('flush')
    if a.test_timeout_probe: allowed.add('test-timeout-probe')
    lower = {}
    if a.test_lower_memory: lower['max_memory_usage'] = a.test_lower_memory
    if a.test_lower_timeout: lower['max_execution_time'] = a.test_lower_timeout
    ch = Ch(a.url, a.database, a.http_timeout, allowed, budget, lower)
    os.makedirs(a.out, exist_ok=True)
    anchor_ms = int(time.time() * 1000) if a.anchor == 'now' else to_ms(a.anchor)
    report = {'label': a.label, 'tool': 'stats_bench B-3', 'started_at': iso_ms(int(time.time() * 1000)),
              'url_host': urllib.parse.urlparse(a.url).hostname, 'anchor': iso_ms(anchor_ms), 'stage': a.stage, 'only': sorted(only),
              'limits': ch.settings, 'runs_per_case': RUNS, 'planned_case_queries': budget, 'allowed_query_kinds': sorted(allowed),
              'accuracy_scope': ACCURACY_SCOPE, 'prep': {}, 'cases': []}

    def finish(code):
        report['finished_at'] = iso_ms(int(time.time() * 1000))
        report['query_audit'] = {'by_kind': {k: sum(1 for x in ch.audit if x['kind'] == k) for k in sorted({x['kind'] for x in ch.audit})},
                                 'case_queries_used': ch.heavy_used, 'all_within_limits': all(
                                     int(x['limits']['max_execution_time']) <= 10 and int(x['limits']['max_memory_usage']) <= LIMIT_MEM
                                     and int(x['limits']['max_threads']) <= 2 and all(x['limits'][k] == v for k, v in FIXED.items()) for x in ch.audit),
                                 'entries': ch.audit}
        json.dump(report, open(os.path.join(a.out, 'results.json'), 'w'), ensure_ascii=False, indent=1)
        if a.write_resolved: json.dump(resolved, open(os.path.join(a.out, 'resolved_cases.json'), 'w'), ensure_ascii=False, indent=1)
        write_summary(report, a.out)
        return code

    resolved = []
    v = ch.run('prep-version', "SELECT version() AS v, getSetting('max_execution_time') AS met, getSetting('max_memory_usage') AS mem, "
               "getSetting('max_threads') AS thr, getSetting('use_skip_indexes_if_final_exact_mode') AS exact, "
               "getSetting('optimize_move_to_prewhere_if_final') AS pw, getSetting('use_query_condition_cache') AS qcc", None, qid('prep-version'))
    report['prep']['server'] = v['rows'][0] if v['status'] == 'OK' else {k: v.get(k) for k in ('status', 'code', 'message')}
    if v['status'] != 'OK':
        print('사전 점검 실패:', v['status'], v.get('message')); return finish(2)
    parts_sql = ("SELECT table, count() AS parts, sum(rows) AS rows FROM system.parts WHERE database = {db:String} AND active "
                 "AND table IN ('logs_v2', 'log_failures') GROUP BY table")
    pv = ch.run('prep-parts', parts_sql, {'db': a.database}, qid('prep-parts'))
    report['prep']['parts_before'] = pv['rows'] if pv['status'] == 'OK' else 'N/A'

    need_dev = any('device_ids' in c[5] for c in plan)
    need_txt = any('text' in c[5] for c in plan)
    devices = pick_devices(ch, anchor_ms, a, report['prep']) if need_dev else None
    common, rare = pick_texts(ch, anchor_ms, a, report['prep']) if need_txt else (None, None)
    report['prep']['data_condition'] = {'path': a.data_path, 'op': '>=', 'value': a.data_value}
    if a.test_timeout_probe:
        r = ch.run('test-timeout-probe', 'SELECT sleepEachRow(0.5) FROM numbers(6)', None, qid('probe-timeout'), {'max_execution_time': '1', 'max_block_size': '1'})
        report['prep']['timeout_probe'] = {k: r[k] for k in ('status', 'code', 'client_ms')}

    mem_fail, conn_fail, done_A = {}, 0, {}
    for cid, fam, rng, track, form, extra, desc in plan:
        key = f'{cid}:{a.data_path}' if extra.get('data') == 'PATH' else cid
        t = templates[key]
        failed = track == 'failed'
        to_ms_, from_ms = anchor_ms, anchor_ms - rng * 1000
        bucket_s = t['params']['stats_bucket_s']
        case = {'id': cid, 'family': fam, 'desc': desc, 'track': track, 'form': form, 'range_s': rng, 'bucket_s': bucket_s,
                'from': iso_ms(from_ms), 'to': iso_ms(to_ms_)}
        p = dict(t['params']); p['from'], p['to'] = from_ms, to_ms_
        skip = None
        if 'device_ids' in extra:
            case['device_count'] = report['prep'].get('devices', {}).get('distinct', 'N/A')
            if not devices:
                case.update(verdict='INSUFFICIENT_SAMPLE', reason=f"서로 다른 장비 {case['device_count']}대 < {DEVICES_NEEDED}대 — 중복으로 채우지 않고 실행하지 않음")
                report['cases'].append(case); print(cid, case['verdict'], case['reason']); continue
            for i in range(DEVICES_NEEDED): p[f'device_id{i}'] = devices[i]
        if 'text' in extra:
            word = common if fam in ('common', 'splitP8') else rare
            case['text'] = 'common' if fam in ('common', 'splitP8') else 'rare'
            if not word: skip = '검색어 없음(표본에서 고르지 못함)'
            else: p['text'] = '%' + escape_like(word) + '%'
        if extra.get('data') == 'PATH': p['value0'] = a.data_value
        if a.write_resolved:
            req = {'from': case['from'], 'to': case['to'], 'noise': extra.get('noise', 'include')}
            for k in ('only_errors', 'levels', 'groups'):
                if k in extra: req[k] = extra[k]
            if 'device_ids' in extra: req['device_ids'] = devices
            if 'text' in extra and not skip: req['text'] = word
            if extra.get('data') == 'PATH': req['data'] = [{'path': a.data_path, 'op': '>=', 'value': a.data_value}]
            resolved.append({'name': cid, 'track': track, 'bucket_s': bucket_s, 'request': req, 'expect': {}})
        if not skip and fam in mem_fail and rng > mem_fail[fam][0]: skip = f'같은 계열 {mem_fail[fam][1]}에서 메모리 초과(241)'
        if not skip and conn_fail >= 2: skip = '연결 실패 2회 연속 — 나머지 중단'
        if skip:
            case.update(verdict='SKIPPED', reason=skip); report['cases'].append(case); print(cid, 'SKIPPED', skip); continue
        pr = ch.run('prep-parts', "SELECT count() AS parts FROM system.parts WHERE database = {db:String} AND table = {t:String} AND active",
                    {'db': a.database, 't': 'log_failures' if failed else 'logs_v2'}, qid('prep-parts'))
        case['parts_active'] = int(pr['rows'][0]['parts']) if pr['status'] == 'OK' else 'N/A'
        runs, ids = [], []
        for n in range(RUNS):
            q = qid(f'{cid}-{n + 1}')
            if form == 'A':
                r = ch.run('case-A', t['sql_A'], p, q); r['subs'] = [q]; ids.append(q)
                if r['status'] == 'OK': r['agg'] = parse_A(r['rows'], failed)
            else:
                parts, bad, subs, cms = {}, None, [], 0.0
                for part, sql in t['sql_B'].items():
                    sq = f'{q}-{part}'; subs.append(sq); ids.append(sq)
                    rr = ch.run('case-B', sql, p, sq); cms += rr['client_ms']
                    if rr['status'] != 'OK': bad = rr; break
                    parts[part] = rr['rows']
                r = dict(bad) if bad else {'status': 'OK', 'code': 0}
                r['client_ms'], r['subs'] = round(cms, 1), subs
                if r['status'] == 'OK':
                    r['agg'] = parse_B(parts, failed)
                    if a.test_corrupt_b: r['agg']['total'] += 1
            runs.append(r)
            conn_fail = conn_fail + 1 if r['status'] == 'CONNECTION' else 0
            if r['status'] != 'OK': break  # 실패한 사례는 반복하지 않는다
        metrics = collect_metrics(ch, ids, a.log_wait, a.flush_logs)
        for r in runs:  # 응답 도중 끊긴 경우 query_log 코드로 다시 분류
            if r['status'] == 'CONNECTION':
                codes = [int(metrics[s]['exception_code']) for s in r['subs'] if s in metrics and int(metrics[s]['exception_code'])]
                if codes:
                    r['code'], r['status'] = codes[0], {159: 'TIMEOUT', 241: 'MEMORY'}.get(codes[0], 'DB_ERROR')
                    r['message'] = (r.get('message') or '') + ' → query_log 코드로 재분류'; conn_fail = 0
        view = []
        for r in runs:
            ms = [metric_view(metrics.get(s)) for s in r['subs']]
            agg_m = {}
            for k in METRIC_KEYS:
                vals = [m[k] for m in ms]
                agg_m[k] = 'N/A' if any(x == 'N/A' for x in vals) else (max(vals) if k in ('memory_bytes', 'log_exception_code') else sum(vals))
            view.append({'query_ids': r['subs'], 'status': r['status'], 'code': r.get('code'), 'error': r.get('message'), 'client_ms': r['client_ms'], **agg_m})
        case['runs'] = view
        ok = [r for r in runs if r['status'] == 'OK']
        case['median_duration_ms'] = med([v_['duration_ms'] for v_ in view if v_['status'] == 'OK'])
        case['median_client_ms'] = med([v_['client_ms'] for v_ in view if v_['status'] == 'OK'])
        acc = {'independent_compare': '미실시(측정 DB에 검색 API 없음 — accuracy_scope.C)'}
        if ok:
            aggs = [r['agg'] for r in ok]
            acc['runs_identical'] = all(comparable(x) == comparable(aggs[0]) for x in aggs)
            acc['internal_invariants'] = invariants(aggs[0], failed, from_ms, to_ms_, bucket_s) or 'OK'
            case['logical_total'] = aggs[0]['total']; case['devices_in_result'] = len(aggs[0]['devices']); case['buckets'] = len(aggs[0]['buckets'])
            if failed: case['reasons'] = len(aggs[0]['reasons'])
            else: case['errors'] = aggs[0]['errors']
            if form == 'A': done_A[(fam, rng)] = aggs[0]
            base = {'P13a': ('all', 3600), 'P13b': ('all', 86400), 'P13c': ('common', 3600)}.get(cid)
            if base:
                ref = done_A.get(base)
                acc['A_vs_B'] = 'N/A(A 기준 사례 결과 없음)' if ref is None else ('일치' if comparable(ref) == comparable(aggs[0]) else '불일치')
            if a.keep_agg: case['agg'] = {**aggs[0], 'buckets': {iso_ms(k): v for k, v in aggs[0]['buckets'].items()}}
        case['accuracy'] = acc
        if a.physical and ok:
            pq = qid(f'{cid}-physical')
            rp = ch.run('case-physical', t['sql_physical'], p, pq)
            pm = metric_view(collect_metrics(ch, [pq], a.log_wait, a.flush_logs).get(pq))
            case['physical_total'] = int(rp['rows'][0]['physical']) if rp['status'] == 'OK' else 'N/A'
            case['physical_query'] = {'status': rp['status'], 'code': rp.get('code'), 'client_ms': rp['client_ms'], **pm}
        else:
            case['physical_total'] = 'N/A(--physical 아님)' if not a.physical else 'N/A'
        last = runs[-1]
        if last['status'] == 'CONNECTION': case['verdict'], case['reason'] = 'FAIL', '연결 실패'
        elif last['status'] == 'MEMORY': case['verdict'], case['reason'] = 'FAIL', '메모리 초과(241)'; mem_fail.setdefault(fam, (rng, cid))
        elif last['status'] == 'TIMEOUT': case['verdict'], case['reason'] = 'FAIL', '시간 초과(159)'
        elif last['status'] != 'OK': case['verdict'], case['reason'] = 'FAIL', f"DB 오류({last.get('code')} {last.get('message')})"
        else:
            na = any(v_['duration_ms'] == 'N/A' or v_['memory_bytes'] == 'N/A' for v_ in view)
            over = [v_ for v_ in view if not na and (v_['duration_ms'] > LIMIT_MS or v_['memory_bytes'] > LIMIT_MEM or v_['client_ms'] > LIMIT_MS)]
            if acc.get('internal_invariants') != 'OK' or not acc.get('runs_identical') or acc.get('A_vs_B') == '불일치':
                case['verdict'], case['reason'] = 'FAIL', '정확성 불일치(내부 합계 · 반복 · A=B)'
            elif na: case['verdict'], case['reason'] = 'FAIL', '지표 N/A — 한도 충족을 확인할 수 없음'
            elif over: case['verdict'], case['reason'] = 'FAIL', '한도 초과(측정값)'
            else: case['verdict'], case['reason'] = 'PASS', ''
        report['cases'].append(case)
        print(cid, case['verdict'], case['reason'], 'median', case['median_duration_ms'], 'ms', flush=True)
        time.sleep(a.pause)

    pv = ch.run('prep-parts', parts_sql, {'db': a.database}, qid('prep-parts'))
    report['prep']['parts_after'] = pv['rows'] if pv['status'] == 'OK' else 'N/A'
    if need_txt: report['text_representativeness'] = representativeness(report, a)
    counts = {}
    for c in report['cases']: counts[c['verdict']] = counts.get(c['verdict'], 0) + 1
    report['verdict_counts'] = counts
    print('summary', counts)
    return finish(0)


def write_summary(report, out):
    with open(os.path.join(out, 'summary.tsv'), 'w') as f:
        f.write('id\tverdict\treason\tmedian_ms\tpeak_mem_MiB\tread_rows\tsel_parts\tsel_marks\tparts\tdevice_count\tlogical\tphysical\tinternal_accuracy\n')
        for c in report['cases']:
            rs = c.get('runs') or []
            mems = [r['memory_bytes'] for r in rs if r['memory_bytes'] != 'N/A']
            acc = c.get('accuracy', {})
            f.write('\t'.join(str(x) for x in (c['id'], c['verdict'], c.get('reason', ''), c.get('median_duration_ms', ''),
                    round(max(mems) / 1048576, 1) if mems else 'N/A', med([r['read_rows'] for r in rs]), med([r['selected_parts'] for r in rs]),
                    med([r['selected_marks'] for r in rs]), c.get('parts_active', ''), c.get('device_count', ''), c.get('logical_total', ''),
                    c.get('physical_total', ''), json.dumps({k: v for k, v in acc.items() if k != 'independent_compare'}, ensure_ascii=False))) + '\n')
        f.write('\n# 정확성 범위\n')
        for k, v in report['accuracy_scope'].items(): f.write(f'# {k}: {v}\n')
        if 'text_representativeness' in report: f.write('# 검색어 대표성: ' + json.dumps(report['text_representativeness'], ensure_ascii=False) + '\n')


if __name__ == '__main__':
    try:
        sys.exit(main())
    except Blocked as e:
        print('차단됨:', e); sys.exit(3)
