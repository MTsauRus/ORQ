"""Page through a search on the SSD DB to the end, like the POST search API: limit 500 (fetch 501), candidates in batches
of 128 (stage 1, no FINAL, newest-first time slices below the cursor), each batch verified with FINAL (stage 2), the
last row of a page is the next cursor. Stops when the window is exhausted or a page/time cap is hit.
Read only. Terms are picked from the data and never printed; only case names, counts and timings are written.
  python pages.py <case> [window_days] [max_minutes]
"""
import json, os, sys, time
from datetime import datetime, timedelta, timezone
import ch
ch.URL = 'http://127.0.0.1:28123/'
import search as S
import suite_search as U

T = os.environ.get('PAGES_TABLE', 'oht.logs_v2')
END = datetime.fromisoformat(os.environ.get('PAGES_END', '2026-11-15T23:00:00'))
MAX_PAGES = int(os.environ.get('PAGES_MAX', '100000'))
U.END = END.strftime('%Y-%m-%d %H:%M:%S')
U.PICK_SEC = 60
SETTINGS = {**S.BASE, 'max_execution_time': 120, 'max_memory_usage': 2147483648}
LIMIT, BATCH = 500, 128


def ts(d):
    return d.strftime('%Y-%m-%d %H:%M:%S')


def below(key):
    """Strictly older than key = (event_ms, device, source, offset) in the 4-key order."""
    t, d, s, o = key
    return (f"event_time <= fromUnixTimestamp64Milli({t}, 'UTC') AND (event_time, device_id, source, `offset`) < "
            f"(fromUnixTimestamp64Milli({t}, 'UTC'), '{d}', '{s}', {o})")


def candidates(cond, start, upper, need, log):
    """Stage 1: up to `need` candidates older than `upper` (None = window end), newest-first slices from there."""
    out = []
    hi = datetime.fromtimestamp(upper[0] / 1000, timezone.utc).replace(tzinfo=None) + timedelta(milliseconds=1) if upper else END
    length = timedelta(minutes=5)
    while hi > start and len(out) < need:
        lo = max(start, hi - length)
        where = f"event_time >= '{ts(lo)}' AND event_time < '{ts(hi)}' AND {cond}"
        bound = below(out[-1]) if out else (below(upper) if upper else None)
        if bound:
            where += ' AND ' + bound
        qid, rows = S.run(f"SELECT {S.CAND} FROM {T} WHERE {where}{S.ORDER} LIMIT {need - len(out)}", SETTINGS)
        log['s1'].append(qid)
        if rows is None:
            log['errors'] += 1
            return out, False
        out += [(r['event_ms'], r['device_id'], r['source'], r['offset_value']) for r in rows]
        hi, length = lo, length * 2
    return out, len(out) == 0 and hi <= start


def verify(cond, start, cands, log):
    """Stage 2: FINAL on the candidate identities with the same conditions."""
    tuples = ','.join(f"('{d}','{s}',{o})" for _, d, s, o in cands)
    where = f"event_time >= '{ts(start)}' AND event_time < '{ts(END)}' AND {cond} AND (device_id, source, `offset`) IN ({tuples})"
    qid, rows = S.run(f"SELECT {S.COLS} FROM {T} FINAL WHERE {where}{S.ORDER} LIMIT {len(cands)}", SETTINGS)
    log['s2'].append(qid)
    if rows is None:
        log['errors'] += 1
        return []
    return [(r['event_ms'], r['device_id'], r['source'], r['offset_value']) for r in rows]


ONE = os.environ.get('PAGES_ONE') == '1'


def page(cond, start, cursor):
    """PAGES_ONE=1 follows dev after DSH-501 (!130): one stage-1 scan for limit+1 candidates per page, FINAL verify in
    128s. Default is the old reader: stage 1 + stage 2 per 128 candidates."""
    if ONE:
        return page_one(cond, start, cursor)
    log = {'s1': [], 's2': [], 'errors': 0}
    t0 = time.time()
    found, seen, upper, end = [], set(), cursor, False
    while len(found) < LIMIT + 1:
        cands, end = candidates(cond, start, upper, BATCH, log)
        if not cands:
            break
        for k in verify(cond, start, cands, log):
            if k[1:] not in seen:
                seen.add(k[1:]); found.append(k)
            if len(found) == LIMIT + 1:
                break
        if len(cands) < BATCH or log['errors']:
            end = len(cands) < BATCH
            break
        upper = cands[-1]
    wall = time.time() - t0
    s1 = [S.stats([q]) for q in log['s1']]; s2 = [S.stats([q]) for q in log['s2']]
    rows = found[:LIMIT]
    nxt = rows[-1] if len(found) > LIMIT else None
    return rows, nxt, {'wall_s': round(wall, 2), 'rows': len(rows),
                       's1_queries': len(s1), 's1_s': round(sum(x['ms_med'] for x in s1) / 1000, 2),
                       's1_read_m': round(sum(x['read_rows'] for x in s1) / 1e6, 1),
                       's2_queries': len(s2), 's2_s': round(sum(x['ms_med'] for x in s2) / 1000, 2),
                       's2_read_m': round(sum(x['read_rows'] for x in s2) / 1e6, 1),
                       'errors': sorted({e for x in s1 + s2 for e in x['errors']})}


if __name__ == '__main__':
    case = sys.argv[1]
    days = float(sys.argv[2]) if len(sys.argv) > 2 else 7
    max_min = float(sys.argv[3]) if len(sys.argv) > 3 else 40
    p = U.pick(T)
    conds = {'text_rare_word': f"search_text LIKE '%{U.esc(p['rare_word'])}%'",
             'text_rare2': f"search_text LIKE '%{U.esc(p['rare2'])}%'",
             'text_common2': f"search_text LIKE '%{U.esc(p['common2'])}%'",
             'message': f"(err_text LIKE '%{U.esc(p['msg'])}%' OR reason LIKE '%{U.esc(p['msg'])}%')" if p.get('msg') else '0',
             'carrier_exact': f"carrier_id = '{U.esc(p['carrier'])}'" if p.get('carrier') else '0',
             'all': '1'}
    cond, start = conds[case], END - timedelta(days=days)
    t0, cursor, n, total = time.time(), None, 0, 0
    while True:
        n += 1
        rows, cursor, st = page(cond, start, cursor)
        total += st['rows']
        print(json.dumps({'table': T, 'case': case, 'days': days, 'page': n, 'total_rows': total, **st}), flush=True)
        if cursor is None or st['errors']:
            print(json.dumps({'table': T, 'case': case, 'done': cursor is None and not st['errors'], 'pages': n, 'total_rows': total,
                              'minutes': round((time.time() - t0) / 60, 1)}), flush=True)
            break
        if (time.time() - t0) / 60 > max_min or n >= MAX_PAGES:
            print(json.dumps({'table': T, 'case': case, 'done': False, 'stopped': 'cap', 'pages': n, 'total_rows': total,
                              'minutes': round((time.time() - t0) / 60, 1)}), flush=True)
            break


def page_one(cond, start, cursor):
    log = {'s1': [], 's2': [], 'errors': 0}
    t0 = time.time()
    found, seen, upper = [], set(), cursor
    while len(found) < LIMIT + 1:
        cands, _ = candidates(cond, start, upper, LIMIT + 1, log)
        if not cands or log['errors']:
            break
        for i in range(0, len(cands), BATCH):
            for k in verify(cond, start, cands[i:i + BATCH], log):
                if k[1:] not in seen:
                    seen.add(k[1:]); found.append(k)
                if len(found) == LIMIT + 1:
                    break
            if len(found) == LIMIT + 1 or log['errors']:
                break
        if len(cands) < LIMIT + 1 or log['errors']:
            break
        upper = cands[-1]
    wall = time.time() - t0
    s1 = [S.stats([q]) for q in log['s1']]; s2 = [S.stats([q]) for q in log['s2']]
    rows = found[:LIMIT]
    nxt = rows[-1] if len(found) > LIMIT else None
    return rows, nxt, {'wall_s': round(wall, 2), 'rows': len(rows),
                       's1_queries': len(s1), 's1_s': round(sum(x['ms_med'] for x in s1) / 1000, 2),
                       's1_read_m': round(sum(x['read_rows'] for x in s1) / 1e6, 1),
                       's2_queries': len(s2), 's2_s': round(sum(x['ms_med'] for x in s2) / 1000, 2),
                       's2_read_m': round(sum(x['read_rows'] for x in s2) / 1e6, 1),
                       'errors': sorted({e for x in s1 + s2 for e in x['errors']})}
