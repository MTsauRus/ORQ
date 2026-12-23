"""Wait until merges settle, then report storage and INSERT/merge CPU for dbopt tables."""
import json, sys, time
from ch import q, rows


def settle(t, quiet=30, limit=1800):
    t0 = time.time(); calm = 0
    while time.time() - t0 < limit:
        n = int(q(f"SELECT count() FROM system.merges WHERE database='dbopt' AND table='{t}'").strip())
        calm = calm + 5 if n == 0 else 0
        if calm >= quiet:
            return round(time.time() - t0)
        time.sleep(5)
    return None


def measure(t):
    q('SYSTEM FLUSH LOGS')
    r = {'table': t}
    # query_log / part_log keep history of dropped tables with the same name: count only since this table was created.
    since = rows(f"SELECT toString(metadata_modification_time) AS m FROM system.tables WHERE database='dbopt' AND name='{t}'")[0]['m']
    r.update(rows(f"""SELECT sum(rows) AS rows, count() AS parts, uniqExact(partition) AS partitions,
        round(sum(bytes_on_disk)/1048576,1) AS disk_mib FROM system.parts WHERE database='dbopt' AND table='{t}' AND active""")[0])
    r['columns_mib'] = rows(f"SELECT round(sum(data_compressed_bytes)/1048576,1) AS m FROM system.columns WHERE database='dbopt' AND table='{t}'")[0]['m']
    r['index_mib'] = {x['name']: x['m'] for x in rows(f"""SELECT name, round(data_compressed_bytes/1048576,1) AS m
        FROM system.data_skipping_indices WHERE database='dbopt' AND table='{t}' ORDER BY data_compressed_bytes DESC""")}
    r['index_total_mib'] = round(sum(r['index_mib'].values()), 1)
    pj = rows(f"SELECT round(sum(bytes_on_disk)/1048576,1) AS m FROM system.projection_parts WHERE database='dbopt' AND table='{t}' AND active")
    r['projection_mib'] = pj[0]['m'] if pj else 0
    r['insert'] = rows(f"""SELECT count() AS n, round(sum(ProfileEvents['UserTimeMicroseconds']+ProfileEvents['SystemTimeMicroseconds'])/1e6,1) AS cpu_s,
        round(sum(written_rows)/count()) AS rows_per_insert
        FROM system.query_log WHERE type='QueryFinish' AND query_kind='Insert' AND has(tables, 'dbopt.{t}') AND event_time >= '{since}'""")[0]
    r['merge'] = rows(f"""SELECT count() AS n, sum(rows) AS rows_written, round(sum(rows)/{r['rows']},2) AS rewrite_x,
        round(sum(ProfileEvents['UserTimeMicroseconds']+ProfileEvents['SystemTimeMicroseconds'])/1e6,1) AS cpu_s,
        round(sum(duration_ms)/1000,1) AS dur_s
        FROM system.part_log WHERE database='dbopt' AND table='{t}' AND event_type='MergeParts' AND event_time >= '{since}'""")[0]
    r['cpu_us_per_row'] = {'insert': round(r['insert']['cpu_s'] * 1e6 / r['rows'], 1),
                           'merge': round(r['merge']['cpu_s'] * 1e6 / r['rows'], 1)}
    return r


if __name__ == '__main__':
    out = []
    for t in sys.argv[1:]:
        s = settle(t)
        m = measure(t); m['settle_s'] = s
        out.append(m)
        print(json.dumps(m, ensure_ascii=False), flush=True)
