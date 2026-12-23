"""Copy 15 dense minutes of the SSD DB (2026-11-15 15:00-15:15 UTC, ~200 M rows), slowly (2 threads, 20 s pauses), into oht.logs_v2_ph:
same columns, codecs and indexes, PARTITION BY the source file's date+hour, and without the 2 GiB merge-size cap.
Copies in 2-minute chunks (a 15-minute INSERT ... SELECT grew past 8 GiB and failed with 241); a chunk already present (same row count) is skipped, so a rerun resumes.
  python copy_ph.py            # create (if missing) and copy
"""
import json, sys, time
from datetime import datetime, timedelta
import ch
ch.URL = 'http://127.0.0.1:28123/'
from ch import q, rows

SRC, DST = 'oht.logs_v2', 'oht.logs_v2_ph'
PAUSE = 20
START, END, STEP = datetime(2026, 11, 15, 15), datetime(2026, 11, 15, 15, 15), timedelta(minutes=1)
PART = "PARTITION BY extract(basename(source), '(\\\\d{8}_\\\\d{2})')"
COLS = [r['name'] for r in rows(f"SELECT name FROM system.columns WHERE database='oht' AND table='logs_v2' "
                                 f"AND default_kind NOT IN ('ALIAS','EPHEMERAL') ORDER BY position")]
SET = {'insert_allow_materialized_columns': 1, 'max_insert_threads': 2, 'max_threads': 2,
       'max_memory_usage': 4 * 1024 ** 3, 'max_execution_time': 0, 'use_query_condition_cache': 0,
       'min_insert_block_size_rows': 200000, 'min_insert_block_size_bytes': 268435456}


def create():
    if int(rows("SELECT count() AS n FROM system.tables WHERE database='oht' AND name='logs_v2_ph'")[0]['n']):
        return
    ddl = q(f"SHOW CREATE TABLE {SRC} FORMAT TSVRaw").replace(f'CREATE TABLE {SRC}', f'CREATE TABLE {DST}')
    ddl = ddl.replace('\nORDER BY', f'\n{PART}\nORDER BY', 1)
    ddl = ddl.replace('max_bytes_to_merge_at_max_space_in_pool = 2147483648, ', '')
    assert 'PARTITION BY' in ddl and '2147483648' not in ddl
    q(ddl)
    print('created', DST, flush=True)


def window(a, b):
    return f"event_time >= '{a:%Y-%m-%d %H:%M:%S}' AND event_time < '{b:%Y-%m-%d %H:%M:%S}'"


if __name__ == '__main__':
    create()
    cols = ', '.join(f'`{c}`' for c in COLS)
    t = START
    while t < END:
        w = window(t, t + STEP)
        src_n = int(rows(f"SELECT count() AS n FROM {SRC} WHERE {w}")[0]['n'])
        dst_n = int(rows(f"SELECT count() AS n FROM {DST} WHERE {w}")[0]['n'])
        if dst_n == src_n:
            print(f'{t:%H:%M} skip ({dst_n})', flush=True)
        elif dst_n:
            sys.exit(f'{t:%H:%M} partial chunk in {DST} ({dst_n}/{src_n}); delete it first: '
                     f"ALTER TABLE {DST} DELETE WHERE {w}")
        else:
            t0 = time.time()
            q(f"INSERT INTO {DST} ({cols}) SELECT {cols} FROM {SRC} WHERE {w}", None, SET)
            dt = time.time() - t0
            print(f'{t:%H:%M} copied {src_n} rows in {dt:.0f}s ({src_n / dt / 1e3:.0f}k rows/s)', flush=True)
            time.sleep(PAUSE)  # the T7 SSD dropped off USB under sustained writes; give it breaks
        t += STEP
    print(json.dumps(rows(f"""SELECT count() AS parts, uniqExact(partition) AS partitions, sum(rows) AS rows,
        formatReadableSize(sum(bytes_on_disk)) AS disk FROM system.parts WHERE database='oht' AND table='logs_v2_ph' AND active""")[0]), flush=True)
