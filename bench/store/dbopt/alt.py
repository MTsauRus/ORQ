"""Stage-2 alternative on the SSD DB: FINAL filtered by identity only, search filters applied after FINAL (exact mode on)."""
import json, statistics, uuid, hashlib
import ch
ch.URL = 'http://127.0.0.1:28123/'
import search as S
T = 'oht.logs_v2'
end = '2027-02-04 14:00:00'
def win(sec):
    return f"event_time >= toDateTime64('{end}', 3, 'UTC') - INTERVAL {sec} SECOND AND event_time <= toDateTime64('{end}', 3, 'UTC')"
base = {**S.BASE, 'max_execution_time': 120}
out = {}
for name, where in {'all_1h': win(3600), 'all_7d': win(604800)}.items():
    _, cand = S.run(f"SELECT {S.CAND} FROM {T} WHERE {where}{S.ORDER} LIMIT 128", base)
    tuples = ','.join(f"('{x['device_id']}','{x['source']}',{x['offset_value']})" for x in cand)
    cur = f"SELECT {S.COLS} FROM {T} FINAL WHERE {where} AND (device_id, source, `offset`) IN ({tuples}){S.ORDER} LIMIT 128"
    alt = f"SELECT * FROM (SELECT {S.COLS}, event_time, `offset` FROM {T} FINAL WHERE (device_id, source, `offset`) IN ({tuples})) WHERE {where}{S.ORDER} LIMIT 128"
    res = {}
    for label, sql in (('current', cur), ('alt_filter_after_final', alt)):
        ids, h = [], None
        for _ in range(2):
            qid, rows = S.run(sql, base); ids.append(qid)
            h = hashlib.sha256(json.dumps([(r['device_id'], r['source'], r['offset_value']) for r in rows]).encode()).hexdigest()[:12]
        res[label] = {**S.stats(ids), 'result': h}
    out[name] = res
print(json.dumps(out, ensure_ascii=False, indent=1))
