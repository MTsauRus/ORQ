"""Search suite on the 30-day tables: text search kinds, promoted columns, JSON path, cursor vs page pagination,
FINAL list vs two-stage, and integrity (identity hash, stale-version resurrection) per table.

Search terms are picked from the data at run time and never printed or stored (generator text is confidential).
  python suite_search.py dbopt.s0,dbopt.sp,dbopt.sp_z9,dbopt.sp_z3,dbopt.sp_b64 > results/suite-search.jsonl
"""
import hashlib, json, sys, uuid
from ch import q, rows
import search as S

END = '2026-04-30 00:02:30'
PICK_SEC = 3600  # window used to pick search terms


def win(sec):
    return f"event_time >= toDateTime64('{END}', 3, 'UTC') - INTERVAL {sec} SECOND AND event_time <= toDateTime64('{END}', 3, 'UTC')"


def esc(s):
    return S.esc(s)


def pick(t):
    p = {}
    last = win(PICK_SEC)
    words = f"(SELECT arrayJoin(splitByWhitespace(search_text)) AS w FROM {t} WHERE {last})"
    grams = lambda n, order: rows(f"""SELECT substringUTF8(w, 1, {n}) AS s, count() AS c FROM {words} WHERE lengthUTF8(w) >= {n}
        GROUP BY s ORDER BY c {order}, s LIMIT 1""")[0]['s']
    p['common2'], p['rare2'], p['common3'] = grams(2, 'DESC'), grams(2, 'ASC'), grams(3, 'DESC')
    p['rare_word'] = rows(f"SELECT w, count() c FROM {words} WHERE lengthUTF8(w) >= 5 GROUP BY w ORDER BY c, w LIMIT 1")[0]['w']
    st = rows(f"SELECT search_text FROM {t} WHERE {last} AND length(splitByChar(' ', search_text)) >= 3 ORDER BY device_id, source, `offset` LIMIT 1 OFFSET 100")[0]['search_text'].split(' ')
    p['phrase'] = st[0] + ' ' + st[1]
    e = rows(f"SELECT coalesce(err_text, reason) AS m FROM {t} WHERE {win(604800)} AND (err_text IS NOT NULL OR reason IS NOT NULL) AND lengthUTF8(coalesce(err_text, reason)) >= 6 LIMIT 1")
    p['msg'] = e[0]['m'][1:5] if e else None
    c = rows(f"SELECT carrier_id FROM {t} WHERE {win(604800)} AND carrier_id IS NOT NULL AND length(carrier_id) >= 4 LIMIT 1")
    p['carrier'] = c[0]['carrier_id'] if c else None
    p['method'] = rows(f"SELECT method, count() c FROM {t} WHERE {last} AND method != '' GROUP BY method ORDER BY c DESC LIMIT 1")[0]['method']
    for r in rows(f"SELECT toJSONString(data) AS j FROM {t} WHERE {last} LIMIT 200"):
        d = json.loads(r['j'])
        kv = [(k, v) for k, v in d.items() if isinstance(v, str) and v and k.isidentifier()]
        if kv:
            p['json_key'], p['json_val'] = kv[0]
            break
    p['dev'] = rows(f"SELECT device_id FROM {t} WHERE {last} GROUP BY device_id ORDER BY device_id LIMIT 1 OFFSET 7")[0]['device_id']
    return p


def cases(p):
    c = {}
    for label, sec in (('1h', 3600), ('30d', 2592000)):
        t = win(sec)
        c[f'all_{label}'] = t
        c[f'text_common2_{label}'] = f"{t} AND search_text LIKE '%{esc(p['common2'])}%'"
        c[f'text_rare2_{label}'] = f"{t} AND search_text LIKE '%{esc(p['rare2'])}%'"
        c[f'text_common3_{label}'] = f"{t} AND search_text LIKE '%{esc(p['common3'])}%'"
        c[f'text_rare_word_{label}'] = f"{t} AND search_text LIKE '%{esc(p['rare_word'])}%'"
        c[f'text_phrase_{label}'] = f"{t} AND search_text LIKE '%{esc(p['phrase'])}%'"
        c[f'text_nomatch_{label}'] = f"{t} AND search_text LIKE '%qzxjvwk%'"
        c[f'method_{label}'] = f"{t} AND method = '{esc(p['method'])}'"
        if p.get('msg'):
            c[f'message_{label}'] = f"{t} AND (err_text LIKE '%{esc(p['msg'])}%' OR reason LIKE '%{esc(p['msg'])}%')"
        if p.get('carrier'):
            c[f'carrier_prefix_{label}'] = f"{t} AND carrier_id LIKE '{esc(p['carrier'][:4])}%'"
            c[f'carrier_exact_{label}'] = f"{t} AND carrier_id = '{esc(p['carrier'])}'"
        if p.get('json_key'):
            c[f'json_path_{label}'] = f"{t} AND dynamicElement(data.`{p['json_key']}`, 'String') = '{esc(p['json_val'])}'"
        c[f'dev1_{label}'] = f"{t} AND device_id IN ['{p['dev']}']"
        c[f'final_list_{label}'] = ('final', t)
        c[f'final_count_{label}'] = ('count', t)
    return c


def paging(t, settings):
    """Cursor (two-stage) pages 1/10/50 vs page mode (FINAL LIMIT/OFFSET) pages 1/10/50 + count, all rows of 30 days."""
    where = win(2592000)
    out = {'cursor': {}, 'page': {}}
    cursor = None
    for page in range(1, 51):
        cond = where
        if cursor:
            cond += (f" AND event_time <= fromUnixTimestamp64Milli({cursor[0]}, 'UTC') AND (event_time, device_id, source, `offset`) < "
                     f"(fromUnixTimestamp64Milli({cursor[0]}, 'UTC'), '{cursor[1]}', '{cursor[2]}', {cursor[3]})")
        qa, cand = S.run(f"SELECT {S.CAND} FROM {t} WHERE {cond}{S.ORDER} LIMIT 128", settings)
        tuples = ','.join(f"('{x['device_id']}','{x['source']}',{x['offset_value']})" for x in cand)
        qb, fin = S.run(f"SELECT {S.COLS} FROM {t} FINAL WHERE {cond} AND (device_id, source, `offset`) IN ({tuples}){S.ORDER} LIMIT 128", settings)
        last = fin[-1]
        cursor = (last['event_ms'], last['device_id'], last['source'], last['offset_value'])
        if page in (1, 10, 50):
            a, b = S.stats([qa]), S.stats([qb])
            out['cursor'][page] = {'ms': a['ms_med'] + b['ms_med'], 'read_rows': a['read_rows'] + b['read_rows']}
    for page in (1, 10, 50):
        qa, _ = S.run(f"SELECT {S.COLS} FROM {t} FINAL WHERE {where}{S.ORDER} LIMIT 128 OFFSET {(page - 1) * 128}", settings)
        a = S.stats([qa])
        out['page'][page] = {'ms': a['ms_med'], 'read_rows': a['read_rows']}
    qc, _ = S.run(f"SELECT count(`offset`) AS n FROM {t} FINAL WHERE {where}", settings)
    c = S.stats([qc])
    out['page']['count'] = {'ms': c['ms_med'], 'read_rows': c['read_rows']}
    return out


def integrity(t):
    r = rows(f"SELECT count() AS n, toString(sum(cityHash64(device_id, source, `offset`))) AS h FROM {t} FINAL")[0]
    return {'final_rows': int(r['n']), 'identity_hash': r['h']}


if __name__ == '__main__':
    tables = sys.argv[1].split(',')
    p = pick(tables[0])
    for t in tables:
        res = {'table': t, 'integrity': integrity(t)}
        S.cases = lambda _p: cases(p)
        res['cases'] = S.bench(t, p, S.BASE, reps=3)
        res['paging'] = paging(t, S.BASE)
        print(json.dumps(res, ensure_ascii=False), flush=True)
