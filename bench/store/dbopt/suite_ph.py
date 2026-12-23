"""Same copied dense time range, two tables: oht.logs_v2 (no partition, 2 GiB merge cap) vs oht.logs_v2_ph
(partition by source date+hour, no cap). Search cases, FINAL list/count, cursor pages. Terms picked once from logs_v2.
  python suite_ph.py oht.logs_v2,oht.logs_v2_ph > results/ssd-ph-compare.jsonl
"""
import json, sys
import ch
ch.URL = 'http://127.0.0.1:28123/'
import search as S
import suite_search as U
import suite_ssd as D

U.END = '2026-11-15 15:14:59.999'
U.PICK_SEC = 60
WINDOWS = (('1m', 60), ('5m', 300), ('15m', 900))
FULL = 900


def cursor_pages(t, settings, pages=10):
    where, cursor, out = U.win(FULL), None, {}
    for page in range(1, pages + 1):
        cond = where
        if cursor:
            cond += (f" AND event_time <= fromUnixTimestamp64Milli({cursor[0]}, 'UTC') AND (event_time, device_id, source, `offset`) < "
                     f"(fromUnixTimestamp64Milli({cursor[0]}, 'UTC'), '{cursor[1]}', '{cursor[2]}', {cursor[3]})")
        qa, cand = S.run(f"SELECT {S.CAND} FROM {t} WHERE {cond}{S.ORDER} LIMIT 128", settings)
        if not cand:
            out[page] = {'error': True}; break
        tuples = ','.join(f"('{x['device_id']}','{x['source']}',{x['offset_value']})" for x in cand)
        qb, fin = S.run(f"SELECT {S.COLS} FROM {t} FINAL WHERE {cond} AND (device_id, source, `offset`) IN ({tuples}){S.ORDER} LIMIT 128", settings)
        if not fin:
            out[page] = {'error': True}; break
        last = fin[-1]
        cursor = (last['event_ms'], last['device_id'], last['source'], last['offset_value'])
        if page in (1, 5, 10):
            a, b = S.stats([qa]), S.stats([qb])
            out[page] = {'ms': a['ms_med'] + b['ms_med'], 'read_rows': a['read_rows'] + b['read_rows'],
                         'mem_mib': max(a['mem_mib'], b['mem_mib']), 'errors': a['errors'] + b['errors']}
    return out


if __name__ == '__main__':
    tables = sys.argv[1].split(',')
    reps = int(sys.argv[2]) if len(sys.argv) > 2 else 1
    p = U.pick(tables[0])
    settings = {**S.BASE, 'max_execution_time': 120, 'max_memory_usage': 2147483648}
    for t in tables:
        S.cases = lambda _p: {k: v for k, v in D.build(p, WINDOWS).items()} | {
            'final_list_15m': ('final', U.win(FULL)), 'final_count_15m': ('count', U.win(FULL))}
        res = {'table': t, 'cases': S.bench(t, p, settings, reps=reps), 'cursor_15m': cursor_pages(t, settings)}
        print(json.dumps(res, ensure_ascii=False), flush=True)
