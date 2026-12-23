"""Stage 1 (candidates, no FINAL) on the SSD DB: one query over the whole window vs newest-first time slices.
Slices start at 5 minutes before the window end and double (5, 10, 20, 40 ... min) until 128 candidates are found
or the window is covered. The first 128 candidates must be the same identities in the same order.
Read only. Terms are picked from the data and never printed.
  python sliced.py > results/ssd-sliced-stage1.json
"""
import json, statistics
from datetime import datetime, timedelta
import ch
ch.URL = 'http://127.0.0.1:28123/'
import search as S
import suite_search as U

T = 'oht.logs_v2'
END = datetime(2026, 11, 15, 23, 0, 0)
U.END = END.strftime('%Y-%m-%d %H:%M:%S')
U.PICK_SEC = 60
SETTINGS = {**S.BASE, 'max_execution_time': 120, 'max_memory_usage': 2147483648}
LIMIT = 128


def ts(d):
    return d.strftime('%Y-%m-%d %H:%M:%S')


def single(cond, start):
    where = f"event_time >= '{ts(start)}' AND event_time < '{ts(END)}' AND {cond}"
    qid, rows = S.run(f"SELECT {S.CAND} FROM {T} WHERE {where}{S.ORDER} LIMIT {LIMIT}", SETTINGS)
    st = S.stats([qid])
    return [(r['device_id'], r['source'], r['offset_value']) for r in rows or []], st


def sliced(cond, start):
    out, qids, hi, length = [], [], END, timedelta(minutes=5)
    while hi > start and len(out) < LIMIT:
        lo = max(start, hi - length)
        where = f"event_time >= '{ts(lo)}' AND event_time < '{ts(hi)}' AND {cond}"
        qid, rows = S.run(f"SELECT {S.CAND} FROM {T} WHERE {where}{S.ORDER} LIMIT {LIMIT - len(out)}", SETTINGS)
        qids.append(qid)
        out += [(r['device_id'], r['source'], r['offset_value']) for r in rows or []]
        hi, length = lo, length * 2
    stats = [S.stats([q]) for q in qids]
    return out, {'queries': len(qids), 'ms': sum(s['ms_med'] for s in stats), 'read_rows': sum(s['read_rows'] for s in stats),
                 'errors': sorted({e for s in stats for e in s['errors']})}


if __name__ == '__main__':
    p = U.pick(T)
    conds = {
        'all': '1',
        'text_common2': f"search_text LIKE '%{U.esc(p['common2'])}%'",
        'text_common3': f"search_text LIKE '%{U.esc(p['common3'])}%'",
        'text_rare2': f"search_text LIKE '%{U.esc(p['rare2'])}%'",
        'text_rare_word': f"search_text LIKE '%{U.esc(p['rare_word'])}%'",
        'text_phrase': f"search_text LIKE '%{U.esc(p['phrase'])}%'",
        'method': f"method = '{U.esc(p['method'])}'",
        'message': f"(err_text LIKE '%{U.esc(p['msg'])}%' OR reason LIKE '%{U.esc(p['msg'])}%')" if p.get('msg') else None,
        'carrier_prefix': f"carrier_id LIKE '{U.esc(p['carrier'][:4])}%'" if p.get('carrier') else None,
        'json_path': f"dynamicElement(data.`{p['json_key']}`, 'String') = '{U.esc(p['json_val'])}'" if p.get('json_key') else None,
    }
    res = {}
    for window, delta in (('1d', timedelta(days=1)), ('7d', timedelta(days=7))):
        for name, cond in conds.items():
            if cond is None:
                continue
            start = END - delta
            a, sa = single(cond, start)
            b, sb = sliced(cond, start)
            res[f'{name}_{window}'] = {'single': {'ms': sa['ms_med'], 'read_rows': sa['read_rows'], 'errors': sa['errors']},
                                       'sliced': sb, 'same': a == b, 'found': len(b)}
            print(f"{name}_{window}", json.dumps(res[f'{name}_{window}']), flush=True)
    json.dump(res, open('results/ssd-sliced-stage1.json', 'w'), indent=1)
