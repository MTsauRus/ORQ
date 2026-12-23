"""Stale-version resurrection check: same identity re-inserted with a changed interpretation (body, method, type, time).
A correct FINAL search must not return the old version. Runs per exact_mode on a copy of the given table's DDL.
  python resur.py dbopt.s0 dbopt.sp
"""
import json, sys
from ch import q

COLS = ("schema_version,device_id,source,offset,log_family,log_type,collected_at,received_at,event_time,event_time_source,"
        "level,event_group,event_name,parse_status,parse_error,shape,raw_input,data_input")
CASES = {
    'body': "offset=50 AND search_text LIKE '%needle%'",
    'method': "method='SupersededMethod'",
    'type': "type='ALM/ALARM'",
    'time': "offset=1 AND event_time < '2030-01-02 00:00:00'",
}


def run(src):
    t = src + '_resur'
    ddl = q(f"SHOW CREATE TABLE {src} FORMAT TSVRaw").replace(f'CREATE TABLE {src}', f'CREATE TABLE {t}')
    q(f'DROP TABLE IF EXISTS {t} SYNC'); q(ddl); q(f'SYSTEM STOP MERGES {t}')

    def ins(off, ts, grp, ev, data):
        q(f"INSERT INTO {t} ({COLS}) VALUES (1,'SYN-1','syn/SYN-1/SideLogger/SIDEA_20300101_00.jsonl',{off},'SideLogger','SIDEA',"
          f"'{ts}','{ts}','{ts}','raw','INFO','{grp}','{ev}','VALID','','s','x','{data}')")
    ins(50, '2030-01-01 00:00:00', 'DEV', 'NOTES', '{"message":"superseded needle","mth":"SupersededMethod"}')
    ins(50, '2030-01-01 00:00:00', 'DEV', 'NOTES', '{"message":"replacement plain","mth":"ReplacementMethod"}')
    ins(1, '2030-01-01 00:00:00', 'ALM', 'ALARM', '{"message":"x"}')
    ins(1, '2030-01-02 00:01:00', 'CHANGED', 'CHANGED', '{"message":"x"}')
    out = {}
    for name, cond in CASES.items():
        out[name] = {m: int(q(f"SELECT count() FROM {t} FINAL WHERE {cond}", 'TSV',
                              {'use_skip_indexes_if_final_exact_mode': m, 'use_query_condition_cache': 0}).strip()) for m in (1, 0)}
    q(f'DROP TABLE {t} SYNC')
    return out


if __name__ == '__main__':
    for src in sys.argv[1:]:
        print(json.dumps({'table': src, 'stale_rows_by_exact_mode': run(src)}), flush=True)
