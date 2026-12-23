"""Stage-2 with narrow FINAL on the SSD DB dense window: FINAL over identity + filter columns only, then read the
detail columns for the <=128 winners (no FINAL: identity + event_time of the winning version)."""
import json
import ch
ch.URL = 'http://127.0.0.1:28123/'
import search as S
import suite_search as U
T = 'oht.logs_v2'
U.END = '2026-11-15 23:00:00'
st = {**S.BASE, 'max_execution_time': 120, 'max_memory_usage': 2147483648}
p = U.pick.__globals__['rows']  # noqa (keep import)
cases = {'all_1h': U.win(3600), 'method_1h': None, 'carrier_prefix_1h': None}
U.PICK_SEC = 60
terms = U.pick(T)
cases['method_1h'] = f"{U.win(3600)} AND method = '{U.esc(terms['method'])}'"
cases['carrier_prefix_1h'] = f"{U.win(3600)} AND carrier_id LIKE '{U.esc(terms['carrier'][:4])}%'" if terms.get('carrier') else U.win(300)
out = {}
for name, where in cases.items():
    qa, cand = S.run(f"SELECT {S.CAND} FROM {T} WHERE {where}{S.ORDER} LIMIT 128", st)
    tuples = ','.join(f"('{x['device_id']}','{x['source']}',{x['offset_value']})" for x in cand)
    qw, wide = S.run(f"SELECT {S.COLS} FROM {T} FINAL WHERE {where} AND (device_id, source, `offset`) IN ({tuples}){S.ORDER} LIMIT 128", st)
    qn, narrow = S.run(f"SELECT device_id, source, toInt64(`offset`) AS offset_value, toUnixTimestamp64Milli(event_time) AS event_ms FROM {T} FINAL "
                       f"WHERE {where} AND (device_id, source, `offset`) IN ({tuples}){S.ORDER} LIMIT 128", st)
    win_t = ','.join(f"('{x['device_id']}','{x['source']}',{x['offset_value']})" for x in (narrow or []))
    qd, detail = S.run(f"SELECT {S.COLS} FROM {T} WHERE (device_id, source, `offset`) IN ({win_t}) LIMIT 1 BY device_id, source, `offset`", st) if win_t else (None, [])
    same = (sorted((x['device_id'], x['source'], x['offset_value']) for x in (wide or [])) ==
            sorted((x['device_id'], x['source'], x['offset_value']) for x in (narrow or []))) if wide is not None else 'wide failed'
    out[name] = {'stage1': S.stats([qa]), 'wide_final': S.stats([qw]), 'narrow_final': S.stats([qn]),
                 'detail_fetch': S.stats([qd]) if qd else None, 'same_identities': same}
    print(name, json.dumps(out[name]), flush=True)
json.dump(out, open('results/ssd-19b-narrow-stage2.json', 'w'), indent=1)
