"""BUF-304 end-to-end 대조. 시뮬레이터 파일(정답)과 실제 파이프라인을 거쳐 저장된 결과 · 조회 API를 맞춰 본다.

  E1 identity 전후 보존   파일의 모든 줄 = ClickHouse FINAL 행(장비별 개수 · (source, offset, raw) 해시 합)
  E2 분류 일치            /summary · /noise의 장비별 분류 · 종류별 건수 · 원문 바이트 · 처음/마지막 시각 · 대기 구간 = 파일 기준
  E3 나눔                 표본 구간에서 include = exclude ∪ only, 겹침 없음, 각 행의 분류 = 파일 기준
  E4 원문                 표본 구간의 모든 행(숨긴 줄 포함) raw = 파일의 그 위치 줄(바이트 단위)
  E6 경계 사례            합성 줄을 수집 API로 넣어 ERROR · approved · INFO blocked · 숫자 값 · 형식 오류 · 모르는 이벤트가 none인지
  E7 화면 기본값 효과      1시간 조회에서 limit 500이 덮는 시간과 그 안의 신호 줄 수(include vs exclude)
  E8 조회 비용            API 응답 시간, 같은 SQL을 ClickHouse에 직접(변경 전 SQL vs 후 SQL) 돌린 query_log 값
  E9 저장 바이트           분류별로 나눠 담은 임시 테이블의 압축 후 바이트(측정 뒤 삭제)

결과 JSON에는 숫자 · 종류 이름 · 성공 여부만 남긴다(원문 없음). 표준 라이브러리만 쓴다.
"""

import argparse
import collections
import datetime
import hashlib
import json
import os
import statistics
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from noise_rules import NONE, PERIODIC, REPEAT, Rules, iso_ms, parse_line, split_episodes  # noqa: E402

MASK = (1 << 64) - 1
CLASSES = (NONE, PERIODIC, REPEAT)


def http(url, data=None, headers=None, timeout=120):
    req = urllib.request.Request(url, data=data, headers=headers or {})
    t = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            body = r.read()
            return r.status, body, (time.perf_counter() - t) * 1000
    except urllib.error.HTTPError as e:
        return e.code, e.read(), (time.perf_counter() - t) * 1000


class CH:
    def __init__(self, base, user, password):
        self.base, self.h = base, {'X-ClickHouse-User': user, 'X-ClickHouse-Key': password}

    def q(self, sql, settings=None):
        params = {'use_query_cache': '0', **(settings or {})}
        st, body, _ = http(self.base + '/?' + urllib.parse.urlencode(params), sql.encode(), self.h, timeout=600)
        if st != 200:
            raise RuntimeError(f'clickhouse {st}: {body[:300]!r}')
        return body.decode()

    def rows(self, sql, settings=None):
        out = self.q(sql + '\nFORMAT JSONEachRow', settings).strip()
        return [json.loads(x) for x in out.splitlines()] if out else []


def api(base, path, **params):
    st, body, ms = http(f'{base}{path}?{urllib.parse.urlencode(params)}')
    if st != 200:
        raise RuntimeError(f'api {path} {st}: {body[:300]!r}')
    return json.loads(body), ms


def iso(ms):
    return datetime.datetime.fromtimestamp(ms / 1000, datetime.UTC).strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3] + 'Z'


def iso_z(ms):  # 조회 API에 주는 from/to(초 단위)
    return datetime.datetime.fromtimestamp(ms / 1000, datetime.UTC).strftime('%Y-%m-%dT%H:%M:%SZ')


def api_ms(s):
    return int(datetime.datetime.fromisoformat(s.replace('Z', '+00:00')).timestamp() * 1000)


# ── 파일 기준(정답) ─────────────────────────────────────────────────────────

def read_files(runs_root, run, rules, windows):
    """장비별 정답 집계. windows = [(from_ms, to_ms)] 표본 구간 안의 줄은 원문까지 보관한다."""
    root = os.path.join(runs_root, run)
    dev = {}
    for d in sorted(os.listdir(root)):
        g = {'count': 0, 'hash': 0, 'cls': collections.Counter(), 'types': {}, 'ep': collections.defaultdict(
            lambda: collections.defaultdict(list)), 't_min': None, 't_max': None, 'sample': {}}
        files = []
        for r, _, fs in os.walk(os.path.join(root, d)):
            files += [os.path.join(r, f) for f in fs if f.endswith('.jsonl')]
        for p in sorted(files):
            source = run + '/' + os.path.relpath(p, root).replace(os.sep, '/')
            off = 0
            with open(p, 'rb') as fh:
                for line in fh:
                    raw = line[:-1] if line.endswith(b'\n') else line
                    h = hashlib.md5(source.encode() + b'\t' + str(off).encode() + b'\t' + raw).digest()
                    g['hash'] = (g['hash'] + int.from_bytes(h[:8], 'little')) & MASK
                    g['count'] += 1
                    rec = parse_line(raw)
                    cls, rule = rules.classify(rec)
                    g['cls'][cls] += 1
                    if rec is not None:
                        ms = iso_ms(rec['time'])
                        g['t_min'] = ms if g['t_min'] is None else min(g['t_min'], ms)
                        g['t_max'] = ms if g['t_max'] is None else max(g['t_max'], ms)
                        if cls != NONE:
                            k = (cls, rec['grp'], rec['ev'], rec['lvl'])
                            t = g['types'].setdefault(k, {'count': 0, 'bytes': 0, 'first': ms, 'last': ms})
                            t['count'] += 1
                            t['bytes'] += len(raw)
                            t['first'] = min(t['first'], ms)
                            t['last'] = max(t['last'], ms)
                            if rule['episode']:
                                ep = rule['episode']
                                key = json.dumps(rec['data'].get(ep['key']), separators=(',', ':')) \
                                    if ep['key'] in rec['data'] else ''
                                g['ep'][k][key].append(ms)
                        if any(a <= ms < b for a, b in windows):
                            g['sample'][(source, off)] = (raw, cls)
                    off += len(line)
        dev[d] = g
    return dev


# ── 검사 ───────────────────────────────────────────────────────────────────

def e1_identity(ch, run, files):
    rows = ch.rows(f"""
        SELECT device_id, count() AS n,
               toString(sum(reinterpretAsUInt64(substring(MD5(concat(source, '\\t', toString(`offset`), '\\t', raw)), 1, 8)))) AS h
        FROM oht.logs FINAL WHERE startsWith(source, '{run}/') GROUP BY device_id ORDER BY device_id""")
    physical = int(ch.q(f"SELECT count() FROM oht.logs WHERE startsWith(source, '{run}/')").strip())
    got = {r['device_id']: (int(r['n']), int(r['h'])) for r in rows}
    per = {d: {'file_lines': g['count'], 'stored_final': got.get(d, (0, 0))[0],
               'hash_equal': got.get(d, (0, 0))[1] == g['hash']} for d, g in files.items()}
    ok = all(v['file_lines'] == v['stored_final'] and v['hash_equal'] for v in per.values()) and set(got) == set(files)
    return {'ok': ok, 'file_lines': sum(g['count'] for g in files.values()),
            'stored_final': sum(v[0] for v in got.values()), 'stored_physical_rows': physical, 'per_device': per}


def device_window(g):
    hour = 3_600_000
    lo = g['t_min'] // hour * hour
    hi = (g['t_max'] // hour + 1) * hour
    assert hi - lo <= 24 * hour
    return lo, hi


def e2_classes(base, files, rules):
    per, ok = {}, True
    for d, g in files.items():
        lo, hi = device_window(g)
        s, _ = api(base, '/api/v1/logs/summary', deviceId=d, **{'from': iso_z(lo), 'to': iso_z(hi)})
        n, _ = api(base, '/api/v1/logs/noise', deviceId=d, **{'from': iso_z(lo), 'to': iso_z(hi)})
        mism = []
        if s['total'] != g['count'] or n['total'] != g['count']:
            mism.append('total')
        for c in CLASSES:
            if s['byNoiseClass'].get(c) != g['cls'][c]:
                mism.append(f'byNoiseClass.{c}')
        if n['hidden'] != g['cls'][PERIODIC] + g['cls'][REPEAT]:
            mism.append('hidden')
        got = {(x['noiseClass'], x['eventGroup'], x['eventName'], x['level']): x for x in n['groups']}
        if set(got) != set(g['types']):
            mism.append('group keys')
        for k, t in g['types'].items():
            x = got.get(k)
            if x is None:
                continue
            if (x['count'], x['rawBytes'], api_ms(x['firstEventTime']), api_ms(x['lastEventTime'])) != \
                    (t['count'], t['bytes'], t['first'], t['last']):
                mism.append('group ' + '/'.join(k))
            if k in g['ep']:
                rule = next(r for r in rules.rules if r['class'] == k[0] and (k[1], k[2]) in r['events'])
                eps = split_episodes(g['ep'][k], rule['episode']['maxGapMs'])
                if (x['episodes'], x['longestEpisodeMs']) != (len(eps), max(e[1] for e in eps)):
                    mism.append('episodes ' + '/'.join(k))
            elif x['episodes'] is not None:
                mism.append('unexpected episodes ' + '/'.join(k))
        per[d] = {'total': s['total'], 'byNoiseClass': s['byNoiseClass'], 'groups': len(n['groups']),
                  'episodes': {'/'.join(k[1:]): x['episodes'] for k, x in got.items() if x['episodes'] is not None},
                  'mismatch': mism}
        ok = ok and not mism
    return {'ok': ok, 'per_device': per}


def e3_e4_partition(base, files, windows):
    checked = truncated = raw_mismatch = class_mismatch = 0
    problems = []
    hidden_checked = 0
    for d, g in files.items():
        for a, b in windows:
            q = dict(deviceId=d, limit=500, **{'from': iso_z(a), 'to': iso_z(b)})
            pages = {f: api(base, '/api/v1/logs', noise=f, **q)[0]['items'] for f in ('include', 'exclude', 'only')}
            if any(len(p) >= 500 for p in pages.values()):
                truncated += 1
                continue
            ids = {f: {(r['source'], r['offset']) for r in p} for f, p in pages.items()}
            inc = ids['include']
            if ids['exclude'] & ids['only'] or ids['exclude'] | ids['only'] != inc:
                problems.append(f'{d} {iso(a)} partition')
            for r in pages['include']:
                k = (r['source'], r['offset'])
                checked += 1
                if k not in g['sample']:
                    problems.append(f'{d} {iso(a)} row not in file sample')
                    continue
                raw, cls = g['sample'][k]
                if r['raw'].encode() != raw:
                    raw_mismatch += 1
                if r['noiseClass'] != cls:
                    class_mismatch += 1
                if cls != NONE:
                    hidden_checked += 1
            for r in pages['exclude']:
                if r['noiseClass'] != NONE:
                    problems.append(f'{d} {iso(a)} exclude has noise')
            for r in pages['only']:
                if r['noiseClass'] == NONE:
                    problems.append(f'{d} {iso(a)} only has signal')
    # 표본 구간 안의 파일 줄이 하나도 빠짐없이 include로 왔는지(행마다 표본에 있는지는 위에서 봄)
    file_sample = sum(len(g['sample']) for g in files.values())
    ok = not problems and raw_mismatch == 0 and class_mismatch == 0 and truncated == 0 and checked == file_sample
    return {'ok': ok, 'windows_per_device': len(windows), 'rows_checked': checked, 'file_rows_in_windows': file_sample,
            'hidden_rows_checked': hidden_checked, 'raw_mismatch': raw_mismatch, 'class_mismatch': class_mismatch,
            'truncated_windows': truncated, 'problems': problems[:20]}


EDGE = [  # (설명, raw, 기대 분류)
    ('주기 종류 DEBUG', '{"time":"T","lvl":"DEBUG","grp":"DEV","ev":"LOOP_STATS","data":{"mth":"M","spent_ms":1}}', PERIODIC),
    ('주행 상태 DEBUG', '{"time":"T","lvl":"DEBUG","grp":"MOT","ev":"RUN_SAMPLE","data":{"mth":"M"}}', PERIODIC),
    ('주기 종류인데 WARN', '{"time":"T","lvl":"WARN","grp":"DEV","ev":"LOOP_STATS","data":{"mth":"M"}}', NONE),
    ('주기 종류인데 ERROR', '{"time":"T","lvl":"ERROR","grp":"DEV","ev":"LOOP_STATS","data":{"mth":"M"}}', NONE),
    ('통과 대기 WARN blocked', '{"time":"T","lvl":"WARN","grp":"MOT","ev":"GATE_CHECK","data":{"mth":"M","node":7,"gate":"blocked","by":"speed"}}', REPEAT),
    ('교착 강제 허가 WARN', '{"time":"T","lvl":"WARN","grp":"MOT","ev":"GATE_CHECK","data":{"mth":"M","node":7,"gate":"approved","by":"deadlock_timeout"}}', NONE),
    ('통과 대기 INFO blocked', '{"time":"T","lvl":"INFO","grp":"MOT","ev":"GATE_CHECK","data":{"mth":"M","gate":"blocked"}}', NONE),
    ('gate가 숫자', '{"time":"T","lvl":"WARN","grp":"MOT","ev":"GATE_CHECK","data":{"mth":"M","gate":1}}', NONE),
    ('드문 DEBUG(반송 재시도)', '{"time":"T","lvl":"DEBUG","grp":"TRF","ev":"PICK_RETRY","data":{"mth":"M"}}', NONE),
    ('모르는 이벤트 DEBUG', '{"time":"T","lvl":"DEBUG","grp":"NEW","ev":"THING","data":{"mth":"M"}}', NONE),
    ('JSON 아님', 'not a json line T', NONE),
    ('lvl 없음', '{"time":"T","grp":"DEV","ev":"LOOP_STATS","data":{"mth":"M"}}', NONE),
]


def e6_edge(base, ch, rules):
    dev, run = 'TEST-B304', 'buf304-edge-' + str(int(time.time()))
    src = f'/logs/{run}/{dev}/SideLogger/SIDEA_20300101_00.jsonl'
    t0 = 1_893_456_000_000  # 2030-01-01T00:00:00Z
    lines, off = [], 0
    for i, (_, raw, _) in enumerate(EDGE):
        raw = raw.replace('"T"', '"' + iso(t0 + i * 10) + '"')
        lines.append(json.dumps({'device_id': dev, 'source': src, 'offset': off,
                                 'collected_at': '2030-01-01T00:00:05Z', 'raw': raw}, ensure_ascii=False))
        off += len(raw.encode()) + 1
    st, body, _ = http(base + '/api/v1/logs', ('\n'.join(lines) + '\n').encode(),
                       {'Content-Type': 'application/x-ndjson'})
    if st != 200:
        return {'ok': False, 'error': f'ingest {st} {body[:200]!r}'}
    for _ in range(60):
        n = int(ch.q(f"SELECT count() FROM oht.logs FINAL WHERE startsWith(source, '{run}/')").strip())
        if n >= len(EDGE):
            break
        time.sleep(1)
    page, _ = api(base, '/api/v1/logs', deviceId=dev, limit=500, noise='include',
                  **{'from': '2030-01-01T00:00:00Z', 'to': '2030-01-01T00:01:00Z'})
    got = {r['offset']: r for r in page['items'] if r['source'].startswith(run + '/')}
    cases, off = [], 0
    for i, (name, raw, want) in enumerate(EDGE):
        raw = raw.replace('"T"', '"' + iso(t0 + i * 10) + '"')
        r = got.get(off)
        py = rules.classify(parse_line(raw.encode()))[0]
        cases.append({'case': name, 'expected': want, 'api': r and r['noiseClass'],
                      'parse_status': r and r['parseStatus'], 'python': py})
        off += len(raw.encode()) + 1
    ok = all(c['expected'] == c['api'] == c['python'] for c in cases)
    return {'ok': ok, 'cases': cases}


def e7_default_view(base, files, hour_from, hour_to):
    per = {}
    for d in files:
        q = dict(deviceId=d, limit=500, **{'from': hour_from, 'to': hour_to})
        inc = api(base, '/api/v1/logs', noise='include', **q)[0]['items']
        exc = api(base, '/api/v1/logs', noise='exclude', **q)[0]['items']

        def span(items):
            return (api_ms(items[-1]['eventTime']) - api_ms(items[0]['eventTime'])) / 1000 if items else 0
        per[d] = {'include_span_s': span(inc), 'include_signal_rows': sum(r['noiseClass'] == NONE for r in inc),
                  'exclude_span_s': span(exc), 'exclude_rows': len(exc)}
    med = lambda k: statistics.median(v[k] for v in per.values())  # noqa: E731
    return {'window': [hour_from, hour_to], 'limit': 500,
            'median': {k: med(k) for k in ('include_span_s', 'include_signal_rows', 'exclude_span_s')},
            'per_device': per}


OLD_FIND = """SELECT device_id, source, toInt64(`offset`) AS offset_value, log_family, log_type,
       toUnixTimestamp64Milli(event_time) AS event_ms, event_time_source, level, event_group, event_name,
       parse_status, parse_error, toUnixTimestamp64Micro(collected_at) AS collected_us,
       toUnixTimestamp64Milli(stored_at) AS stored_ms, data_json, raw{extra}
FROM oht.logs FINAL
WHERE device_id = '{dev}' AND event_time >= toDateTime64('{a}', 3, 'UTC') AND event_time < toDateTime64('{b}', 3, 'UTC'){cond}
ORDER BY event_time, source, `offset` LIMIT 500"""
OLD_SUMMARY = """SELECT parse_status{extra}, count() AS n FROM oht.logs FINAL
WHERE device_id = '{dev}' AND event_time >= toDateTime64('{a}', 3, 'UTC') AND event_time < toDateTime64('{b}', 3, 'UTC')
GROUP BY parse_status{group}"""


def e8_cost(base, ch, rules, dev, a, b, repeats):
    expr = rules.class_expression()
    win = dict(dev=dev, a=a.replace('T', ' ').rstrip('Z'), b=b.replace('T', ' ').rstrip('Z'))
    sqls = {
        'list_before(dev)': OLD_FIND.format(extra='', cond='', **win),
        'list_include': OLD_FIND.format(extra=f', {expr} AS noise_class', cond='', **win),
        'list_exclude': OLD_FIND.format(extra=f', {expr} AS noise_class', cond=" AND noise_class = 'none'", **win),
        'list_only': OLD_FIND.format(extra=f', {expr} AS noise_class', cond=" AND noise_class != 'none'", **win),
        'summary_before(dev)': OLD_SUMMARY.format(extra='', group='', **win),
        'summary_after': OLD_SUMMARY.format(extra=f', {expr} AS noise_class', group=', noise_class', **win),
    }
    tag = f'buf304-e8-{int(time.time())}'
    for name, sql in sqls.items():
        for i in range(repeats):
            ch.q(sql + '\nFORMAT Null', {'log_comment': f'{tag}|{name}|{i}'})
    ch.q('SYSTEM FLUSH LOGS')
    rows = ch.rows(f"""SELECT log_comment, query_duration_ms, read_rows, read_bytes, memory_usage FROM system.query_log
        WHERE type = 'QueryFinish' AND startsWith(log_comment, '{tag}|')""")
    direct = collections.defaultdict(list)
    for r in rows:
        _, name, i = r['log_comment'].split('|')
        if int(i) > 0:  # 첫 회는 예열로 버린다
            direct[name].append(r)
    direct_out = {n: {'runs': len(v), 'duration_ms_median': statistics.median(int(x['query_duration_ms']) for x in v),
                      'duration_ms_max': max(int(x['query_duration_ms']) for x in v),
                      'read_rows': int(v[0]['read_rows']), 'read_bytes': int(v[0]['read_bytes']),
                      'memory_bytes_median': statistics.median(int(x['memory_usage']) for x in v)}
                  for n, v in direct.items()}
    calls = {
        'GET /logs?noise=include': ('/api/v1/logs', {'noise': 'include', 'limit': 500}),
        'GET /logs?noise=exclude': ('/api/v1/logs', {'noise': 'exclude', 'limit': 500}),
        'GET /logs?noise=only': ('/api/v1/logs', {'noise': 'only', 'limit': 500}),
        'GET /logs/summary': ('/api/v1/logs/summary', {}),
        'GET /logs/noise': ('/api/v1/logs/noise', {}),
    }
    api_out = {}
    for name, (path, extra) in calls.items():
        ms = [api(base, path, deviceId=dev, **{'from': a, 'to': b}, **extra)[1] for _ in range(repeats)][1:]
        api_out[name] = {'runs': len(ms), 'ms_median': round(statistics.median(ms), 1), 'ms_max': round(max(ms), 1)}
    return {'device': dev, 'window': [a, b], 'repeats_after_warmup': repeats - 1,
            'clickhouse_direct': direct_out, 'api_wall': api_out}


def e9_storage(ch, run, rules):
    expr = rules.class_expression()
    db = 'buf304_measure'
    ch.q(f'DROP DATABASE IF EXISTS {db}')
    ch.q(f'CREATE DATABASE {db}')
    try:
        parts = {'all': '1', NONE: f"({expr}) = 'none'", PERIODIC: f"({expr}) = 'periodic'",
                 REPEAT: f"({expr}) = 'repeat'"}
        for name, cond in parts.items():
            ch.q(f'CREATE TABLE {db}.t_{name} AS oht.logs')
            ch.q(f"INSERT INTO {db}.t_{name} SELECT * FROM oht.logs FINAL WHERE startsWith(source, '{run}/') AND {cond}")
            ch.q(f'OPTIMIZE TABLE {db}.t_{name} FINAL')
        tables = {r['table'][2:]: r for r in ch.rows(f"""
            SELECT table, sum(rows) AS rows, sum(data_compressed_bytes) AS comp, sum(data_uncompressed_bytes) AS uncomp,
                   count() AS parts
            FROM system.parts WHERE database = '{db}' AND active GROUP BY table""")}
        cols = collections.defaultdict(dict)
        for r in ch.rows(f"""SELECT table, name, data_compressed_bytes AS c FROM system.columns
                             WHERE database = '{db}' AND name IN ('raw', 'data_json')"""):
            cols[r['table'][2:]][r['name']] = int(r['c'])
    finally:
        ch.q(f'DROP DATABASE IF EXISTS {db}')
    split_sum = sum(int(tables[c]['comp']) for c in CLASSES)
    out = {c: {'rows': int(t['rows']), 'compressed_bytes': int(t['comp']), 'uncompressed_bytes': int(t['uncomp']),
               'parts': int(t['parts']), 'raw_column_compressed': cols[c].get('raw'),
               'data_json_column_compressed': cols[c].get('data_json')} for c, t in tables.items()}
    for c in CLASSES:
        out[c]['share_of_split_sum'] = round(out[c]['compressed_bytes'] / split_sum, 6)
    return {'by_class': out, 'split_sum_compressed': split_sum,
            'note': '분류별로 따로 담으면 압축 문맥이 달라져 합이 all과 조금 다르다. 비중은 세 테이블 합 기준'}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--runs-root', required=True)
    ap.add_argument('--run', required=True)
    ap.add_argument('--rules', required=True)
    ap.add_argument('--api', required=True)
    ap.add_argument('--clickhouse', required=True)
    ap.add_argument('--ch-user', default='oht')
    ap.add_argument('--ch-password', default='oht_local_dev')
    ap.add_argument('--out', required=True)
    ap.add_argument('--hour-from', default='2026-01-05T09:00:00Z', help='E7 · E8 조회 구간(시뮬레이터 --start의 UTC 1시간)')
    ap.add_argument('--hour-to', default='2026-01-05T10:00:00Z')
    ap.add_argument('--sample-minutes', default='5,17,29,41,53', help='E3 · E4 표본: hour-from 뒤 몇 분에서 2초씩')
    ap.add_argument('--repeats', type=int, default=6)
    a = ap.parse_args()

    rules = Rules(a.rules)
    ch = CH(a.clickhouse, a.ch_user, a.ch_password)
    h0 = api_ms(a.hour_from)
    windows = [(h0 + int(m) * 60_000, h0 + int(m) * 60_000 + 2_000) for m in a.sample_minutes.split(',')]
    t = time.time()
    files = read_files(a.runs_root, a.run, rules, windows)
    result = {'run': a.run, 'rules_version': rules.version, 'measured_utc': iso(int(time.time() * 1000)),
              'devices': len(files), 'file_read_s': round(time.time() - t, 1)}
    steps = [('E1_identity', lambda: e1_identity(ch, a.run, files)),
             ('E2_classes', lambda: e2_classes(a.api, files, rules)),
             ('E3_E4_partition_raw', lambda: e3_e4_partition(a.api, files, windows)),
             ('E6_edge_cases', lambda: e6_edge(a.api, ch, rules)),
             ('E7_default_view', lambda: e7_default_view(a.api, files, a.hour_from, a.hour_to)),
             ('E8_cost', lambda: e8_cost(a.api, ch, rules, sorted(files)[0], a.hour_from, a.hour_to, a.repeats)),
             ('E9_storage', lambda: e9_storage(ch, a.run, rules))]
    for name, fn in steps:
        t = time.time()
        try:
            result[name] = fn()
        except Exception as e:  # 한 단계가 실패해도 나머지를 남긴다
            result[name] = {'ok': False, 'error': f'{type(e).__name__}: {e}'}
        result[name]['elapsed_s'] = round(time.time() - t, 1)
        print(f"{name}: ok={result[name].get('ok', '-')} ({result[name]['elapsed_s']}s)", flush=True)
    with open(a.out, 'w', encoding='utf-8') as f:
        json.dump(result, f, ensure_ascii=False, indent=1)


if __name__ == '__main__':
    main()
