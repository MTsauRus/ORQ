"""Cursor pagination per search kind on the SSD DB: text · device · index (column/ngram) · JSON path.
Each case pages with the 4-key cursor like the POST search API (`pages.page`: newest-first slices for stage 1,
128-candidate FINAL batches for stage 2, limit 500, last row = next cursor) until the window ends, MAX_PAGES pages,
or MAX_SEC seconds. Window: 7 days ending at the dense load end (2026-11-15 23:00 UTC). Read only.
Terms are picked from the data and never printed; only case names, counts and timings are written.
  python cursor_bench.py [label] > results/ssd-cursor-<label>.jsonl
"""
import json, os, sys, time
from datetime import timedelta
import pages as P
import suite_search as U

MAX_PAGES, MAX_SEC, DAYS = 10, 300, 7


def cases(p):
    esc = U.esc
    c = {
        'device_all': '1',
        'device_one': f"device_id = '{esc(p['dev'])}'",
        'text_common2': f"search_text LIKE '%{esc(p['common2'])}%'",
        'text_common3': f"search_text LIKE '%{esc(p['common3'])}%'",
        'text_rare2': f"search_text LIKE '%{esc(p['rare2'])}%'",
        'text_rare_word': f"search_text LIKE '%{esc(p['rare_word'])}%'",
        'text_phrase': f"search_text LIKE '%{esc(p['phrase'])}%'",
        'text_nomatch': "search_text LIKE '%qzxjvwk%'",
        'index_method': f"method = '{esc(p['method'])}'",
    }
    if p.get('msg'):
        c['index_message'] = f"(err_text LIKE '%{esc(p['msg'])}%' OR reason LIKE '%{esc(p['msg'])}%')"
    if p.get('carrier'):
        c['index_carrier_prefix'] = f"carrier_id LIKE '{esc(p['carrier'][:4])}%'"
        c['index_carrier_exact'] = f"carrier_id = '{esc(p['carrier'])}'"
    if p.get('json_key'):
        c['json_path'] = f"dynamicElement(data.`{p['json_key']}`, 'String') = '{esc(p['json_val'])}'"
    return c


if __name__ == '__main__':
    label = sys.argv[1] if len(sys.argv) > 1 else 'run'
    parts = int(P.ch.q(f"SELECT count() FROM system.parts WHERE database='oht' AND table='logs_v2' AND active FORMAT TSV"))
    p = U.pick(P.T)
    start = P.END - timedelta(days=DAYS)
    only = set(filter(None, os.environ.get('CASES', '').split(',')))
    for name, cond in cases(p).items():
        if only and name not in only:
            continue
        t0, cursor, n, total, out = time.time(), None, 0, 0, []
        while True:
            n += 1
            rows, cursor, st = P.page(cond, start, cursor)
            total += st['rows']
            out.append(st)
            print(json.dumps({'label': label, 'parts': parts, 'case': name, 'page': n, **st}), flush=True)
            if cursor is None or st['errors'] or n >= MAX_PAGES or time.time() - t0 > MAX_SEC:
                break
        walls = [s['wall_s'] for s in out]
        print(json.dumps({'label': label, 'parts': parts, 'case': name, 'summary': True, 'pages': n, 'rows': total,
                          'done': cursor is None and not out[-1]['errors'], 'errors': sorted({e for s in out for e in s['errors']}),
                          'page1_s': walls[0], 'page_med_s': sorted(walls)[len(walls) // 2], 'page_max_s': max(walls),
                          'total_s': round(time.time() - t0, 1)}), flush=True)
