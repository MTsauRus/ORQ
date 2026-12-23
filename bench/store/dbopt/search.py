"""Search latency per dbopt table: the two-stage documented search (candidates without FINAL, then FINAL on those
identities) and the DSH-503 FINAL list/count. Same SQL shape as DocumentedLogReader / LogSearchReader.

Search terms are picked from the loaded data at run time and never printed (generator text is confidential).
Output: case name, median/max ms, rows/bytes read, result hash (must match across tables).
"""
import hashlib, json, statistics, sys, urllib.error, uuid
from ch import q, rows

BASE = {'max_threads': 2, 'use_query_condition_cache': 0, 'optimize_move_to_prewhere_if_final': 0}
FROM, TO = "'2026-01-05 00:00:00'", "'2026-01-09 00:00:00'"
CAND = "device_id, source, toInt64(`offset`) AS offset_value, toUnixTimestamp64Milli(event_time) AS event_ms"
COLS = """device_id, source, toInt64(`offset`) AS offset_value, toUnixTimestamp64Milli(event_time) AS event_ms,
 toUnixTimestamp64Micro(collected_at) AS collected_us, toUnixTimestamp64Milli(received_at) AS received_ms,
 log_family, log_type, event_time_source, parse_status, parse_error, logger, level, event_group, event_name, type,
 method, result, is_error, err_text, reason, carrier_id, port_id, node, alarm_code, alarm_name, search_text"""
ORDER = " ORDER BY event_time DESC, device_id DESC, source DESC, `offset` DESC"


def pick(t):
    """Terms from the data (kept in memory only)."""
    p = {}
    p['dev'] = rows(f"SELECT device_id FROM {t} GROUP BY device_id ORDER BY device_id LIMIT 1 OFFSET 7")[0]['device_id']
    # common 2-char and a rare longer word from search_text
    words = rows(f"""SELECT w, count() AS c FROM (SELECT arrayJoin(splitByWhitespace(search_text)) AS w FROM {t}
        WHERE event_time >= '2026-01-08 00:00:00' AND event_time < '2026-01-08 00:01:00') WHERE lengthUTF8(w) >= 5
        GROUP BY w ORDER BY c ASC, w LIMIT 1""")
    p['rare'] = words[0]['w']
    p['common2'] = rows(f"""SELECT substringUTF8(w, 1, 2) AS s, count() AS c FROM (SELECT arrayJoin(splitByWhitespace(search_text)) AS w FROM {t}
        WHERE event_time >= '2026-01-08 00:00:00' AND event_time < '2026-01-08 00:01:00') WHERE lengthUTF8(w) >= 2
        GROUP BY s ORDER BY c DESC, s LIMIT 1""")[0]['s']
    e = rows(f"SELECT err_text FROM {t} WHERE err_text IS NOT NULL AND length(err_text) >= 8 ORDER BY device_id, source, `offset` LIMIT 1")
    p['msg'] = e[0]['err_text'][2:7] if e else 'zzzz'
    c = rows(f"SELECT carrier_id FROM {t} WHERE carrier_id IS NOT NULL AND length(carrier_id) >= 4 ORDER BY device_id, source, `offset` LIMIT 1")
    p['carrier'] = c[0]['carrier_id'][:4] if c else 'zzzz'
    ty = rows(f"SELECT type, count() AS c FROM {t} WHERE is_error = 1 GROUP BY type ORDER BY c DESC LIMIT 1")
    p['etype'] = ty[0]['type'] if ty else 'X/Y'
    return p


def esc(s):
    return s.replace('\\', '\\\\').replace("'", "\\'").replace('%', '\\%').replace('_', '\\_')


def cases(p):
    t_all = f"event_time >= {FROM} AND event_time < {TO}"
    t_5m = "event_time >= '2026-01-08 00:04:23' AND event_time < '2026-01-08 00:09:23'"
    t_day = "event_time >= '2026-01-07 00:00:00' AND event_time < '2026-01-08 00:00:00'"
    return {
        'all_recent5m': t_5m,
        'all_4days': t_all,
        'dev1_4days': f"{t_all} AND device_id IN ['{p['dev']}']",
        'text_common2': f"{t_all} AND search_text LIKE '%{esc(p['common2'])}%'",
        'text_rare': f"{t_all} AND search_text LIKE '%{esc(p['rare'])}%'",
        'message': f"{t_all} AND (err_text LIKE '%{esc(p['msg'])}%' OR reason LIKE '%{esc(p['msg'])}%')",
        'carrier_prefix': f"{t_all} AND carrier_id LIKE '{esc(p['carrier'])}%'",
        'type_errors': f"{t_all} AND type IN ['{p['etype']}'] AND is_error = 1",
        'dev1_day_final': ('final', f"{t_day} AND device_id IN ['{p['dev']}']"),
        'all_4days_final': ('final', t_all),
        'all_4days_count': ('count', t_all),
    }


FAILED = []


def run(sql, settings):
    """Run one query. A server error (timeout 159, memory 241, ...) is recorded and returns no rows."""
    qid = str(uuid.uuid4())
    try:
        out = q(sql, 'JSONEachRow', {**settings, 'query_id': qid})
    except urllib.error.HTTPError as e:
        FAILED.append(qid)
        body = e.read().decode('utf-8', 'replace')
        code = body.split('Code: ', 1)[1].split('.', 1)[0] if 'Code: ' in body else '?'
        print(f'  query failed: HTTP {e.code}, ClickHouse code {code}', file=sys.stderr, flush=True)
        return qid, None
    return qid, [json.loads(l) for l in out.splitlines() if l]


def stats(qids):
    q('SYSTEM FLUSH LOGS')
    ids = ','.join(f"'{x}'" for x in qids)
    r = rows(f"SELECT query_duration_ms AS ms, read_rows, read_bytes, memory_usage, exception_code FROM system.query_log "
             f"WHERE type IN ('QueryFinish', 'ExceptionWhileProcessing', 'ExceptionBeforeStart') AND query_id IN ({ids})")
    if not r:
        return {'ms_med': 0, 'ms_max': 0, 'read_rows': 0, 'read_mib': 0, 'mem_mib': 0, 'errors': [-1]}
    ms = sorted(x['ms'] for x in r)
    return {'ms_med': statistics.median(ms), 'ms_max': ms[-1], 'read_rows': int(statistics.median(int(x['read_rows']) for x in r)),
            'read_mib': round(statistics.median(int(x['read_bytes']) for x in r) / 1048576, 1),
            'mem_mib': round(statistics.median(int(x['memory_usage']) for x in r) / 1048576, 1),
            'errors': sorted({int(x['exception_code']) for x in r if int(x['exception_code'])})}


def bench(t, p, settings, reps=5):
    res = {}
    for name, c in cases(p).items():
        kind, where = c if isinstance(c, tuple) else ('docs', c)
        a, b, h = [], [], None
        for _ in range(reps):
            if kind == 'docs':
                qa, cand = run(f"SELECT {CAND} FROM {t} WHERE {where}{ORDER} LIMIT 128", settings)
                a.append(qa)
                if cand:
                    tuples = ','.join(f"('{x['device_id']}','{x['source']}',{x['offset_value']})" for x in cand)
                    qb, fin = run(f"SELECT {COLS} FROM {t} FINAL WHERE {where} AND (device_id, source, `offset`) IN ({tuples}){ORDER} LIMIT 128", settings)
                    b.append(qb)
                    fin = fin or []
                else:
                    fin = []
                h = hashlib.sha256(json.dumps([(x['device_id'], x['source'], x['offset_value']) for x in fin]).encode()).hexdigest()[:12]
            elif kind == 'final':
                qa, fin = run(f"SELECT {COLS} FROM {t} FINAL WHERE {where}{ORDER} LIMIT 101", settings)
                a.append(qa)
                fin = fin or []
                h = hashlib.sha256(json.dumps([(x['device_id'], x['source'], x['offset_value']) for x in fin]).encode()).hexdigest()[:12]
            else:
                qa, cnt = run(f"SELECT count(`offset`) AS n FROM {t} FINAL WHERE {where}", settings)
                a.append(qa)
                h = str(cnt[0]['n']) if cnt else 'error'
        res[name] = {'stage1': stats(a), 'stage2': stats(b) if b else None, 'result': h}
        print(f'  done {name}', file=sys.stderr, flush=True)
    return res


if __name__ == '__main__':
    tables = sys.argv[1].split(',')
    extra = json.loads(sys.argv[2]) if len(sys.argv) > 2 else {}
    p = pick(tables[0])
    for t in tables:
        print(json.dumps({'table': t, 'settings': extra, 'cases': bench(t, p, {**BASE, **extra})}, ensure_ascii=False), flush=True)
