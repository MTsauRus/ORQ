"""Non-FINAL count() for the cursor_bench cases (7 days to the dense load end), to pair with a cursor page:
'limit + cursor page' + 'approximate total (count without FINAL)'. Read only. Terms picked from the data, never printed.
  python count_bench.py > results/ssd-count-65.jsonl
"""
import json, sys
from datetime import timedelta
import pages as P
import suite_search as U
import search as S
import cursor_bench as C

if __name__ == '__main__':
    p = U.pick(P.T)
    start = P.END - timedelta(days=C.DAYS)
    win = f"event_time >= '{P.ts(start)}' AND event_time < '{P.ts(P.END)}'"
    settings = {**S.BASE, 'max_execution_time': 120}
    for name, cond in C.cases(p).items():
        qid, rows = S.run(f"SELECT count() AS n FROM {P.T} WHERE {win} AND {cond}", settings)
        st = S.stats([qid])
        print(json.dumps({'case': name, 'count_s': round(st['ms_med'] / 1000, 2), 'read_m': round(st['read_rows'] / 1e6, 1),
                          'n': int(rows[0]['n']) if rows else None, 'errors': st['errors']}), flush=True)
