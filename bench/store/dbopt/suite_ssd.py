"""The search suite on the SSD DB (oht.logs_v2, ~19 B physical rows, no partition, 616 parts).
Windows end at 2026-11-15 23:00, inside the dense generator load (5,000 C devices, ~795 M rows/hour). FINAL list/count only for 1 h (longer windows take minutes).
Cursor paging over 7 days; page mode over 1 hour (each page is a FINAL scan).
  python suite_ssd.py > results/ssd-19b-suite.json
"""
import json, sys
import ch
ch.URL = 'http://127.0.0.1:28123/'
import search as S
import suite_search as U

T = 'oht.logs_v2'
U.END = '2026-11-15 23:00:00'  # end of the dense generator hours (C devices, ~795 M rows/hour)
U.PICK_SEC = 60
WINDOWS = (('5m', 300), ('1h', 3600), ('1d', 86400), ('7d', 604800))


def build(p, windows):
    c = {}
    for label, sec in windows:
        t = U.win(sec)
        c[f'all_{label}'] = t
        for name, pat in (('text_common2', p['common2']), ('text_rare2', p['rare2']), ('text_common3', p['common3']),
                          ('text_rare_word', p['rare_word']), ('text_phrase', p['phrase']), ('text_nomatch', 'qzxjvwk')):
            c[f'{name}_{label}'] = f"{t} AND search_text LIKE '%{U.esc(pat)}%'"
        c[f'method_{label}'] = f"{t} AND method = '{U.esc(p['method'])}'"
        if p.get('msg'):
            c[f'message_{label}'] = f"{t} AND (err_text LIKE '%{U.esc(p['msg'])}%' OR reason LIKE '%{U.esc(p['msg'])}%')"
        if p.get('carrier'):
            c[f'carrier_prefix_{label}'] = f"{t} AND carrier_id LIKE '{U.esc(p['carrier'][:4])}%'"
            c[f'carrier_exact_{label}'] = f"{t} AND carrier_id = '{U.esc(p['carrier'])}'"
        if p.get('json_key'):
            c[f'json_path_{label}'] = f"{t} AND dynamicElement(data.`{p['json_key']}`, 'String') = '{U.esc(p['json_val'])}'"
        c[f'dev1_{label}'] = f"{t} AND device_id IN ['{p['dev']}']"
        if label == '1h':
            c['final_list_1h'] = ('final', t)
            c['final_count_1h'] = ('count', t)
    return c


def paging(settings):
    out = {'cursor_7d': {}, 'page_1h': {}}
    for window, key, pages in ((604800, 'cursor_7d', 50),):
        where, cursor = U.win(window), None
        for page in range(1, pages + 1):
            cond = where
            if cursor:
                cond += (f" AND event_time <= fromUnixTimestamp64Milli({cursor[0]}, 'UTC') AND (event_time, device_id, source, `offset`) < "
                         f"(fromUnixTimestamp64Milli({cursor[0]}, 'UTC'), '{cursor[1]}', '{cursor[2]}', {cursor[3]})")
            qa, cand = S.run(f"SELECT {S.CAND} FROM {T} WHERE {cond}{S.ORDER} LIMIT 128", settings)
            tuples = ','.join(f"('{x['device_id']}','{x['source']}',{x['offset_value']})" for x in cand)
            qb, fin = S.run(f"SELECT {S.COLS} FROM {T} FINAL WHERE {cond} AND (device_id, source, `offset`) IN ({tuples}){S.ORDER} LIMIT 128", settings)
            if not cand or not fin:
                out[key][page] = {'error': True}
                break
            last = fin[-1]
            cursor = (last['event_ms'], last['device_id'], last['source'], last['offset_value'])
            if page in (1, 10, 50):
                a, b = S.stats([qa]), S.stats([qb])
                out[key][page] = {'ms': a['ms_med'] + b['ms_med'], 'read_rows': a['read_rows'] + b['read_rows']}
    where = U.win(3600)
    for page in (1, 10, 50):
        qa, _ = S.run(f"SELECT {S.COLS} FROM {T} FINAL WHERE {where}{S.ORDER} LIMIT 128 OFFSET {(page - 1) * 128}", settings)
        a = S.stats([qa]); out['page_1h'][page] = {'ms': a['ms_med'], 'read_rows': a['read_rows']}
    return out


if __name__ == '__main__':
    reps = int(sys.argv[1]) if len(sys.argv) > 1 else 2
    p = U.pick(T)
    settings = {**S.BASE, 'max_execution_time': 120, 'max_memory_usage': 2147483648}
    S.cases = lambda _p: build(p, WINDOWS)
    res = {'table': T, 'cases': S.bench(T, p, settings, reps=reps)}
    res['paging'] = paging(settings)
    print(json.dumps(res, ensure_ascii=False))
