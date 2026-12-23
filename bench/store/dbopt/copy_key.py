"""Copy the 15 dense minutes already in oht.logs_v2_ph (2026-11-15 15:00-15:15 UTC, 199,314,630 rows) into oht.logs_v2_t: same columns, codecs
and indexes, no partition, but ORDER BY (event_time, device_id, source, offset) — the time-first sort key (decision 0047
draft). The normal table's event_time is the raw line's `time` as written (INVALID lines go to log_failures), so the same
identity always gets the same key and ReplacingMergeTree still folds re-sent rows. SSD-only merge settings are dropped.
Copies in 2-minute chunks (a 15-minute INSERT ... SELECT grew past 8 GiB and failed with 241); a chunk already present (same row count) is skipped, so a rerun resumes.
  python copy_ph.py            # create (if missing) and copy
"""
import json, sys, time
from datetime import datetime, timedelta
import ch
ch.URL = 'http://127.0.0.1:28123/'
from ch import q, rows

import os
SRC = 'oht.logs_v2_ph'
DST = os.environ.get('DST', 'oht.logs_v2_t')
KEY = os.environ.get('KEY', 'event_time, device_id, source, offset')
PAUSE = 5
START, END, STEP = datetime(2026, 11, 15, 15, int(os.environ.get('FROM_MIN', '10'))), datetime(2026, 11, 15, 15, 15), timedelta(minutes=1)
COLS = [r['name'] for r in rows(f"SELECT name FROM system.columns WHERE database='oht' AND table='logs_v2' "
                                 f"AND default_kind NOT IN ('ALIAS','EPHEMERAL') ORDER BY position")]
SET = {'insert_allow_materialized_columns': 1, 'max_insert_threads': 2, 'max_threads': 2,
       'max_memory_usage': 8 * 1024 ** 3, 'max_execution_time': 0, 'use_query_condition_cache': 0,
       'min_insert_block_size_rows': 200000, 'min_insert_block_size_bytes': 268435456}


def create():
    if int(rows(f"SELECT count() AS n FROM system.tables WHERE database='oht' AND name='{DST.split('.')[1]}'")[0]['n']):
        return
    import re
    ddl = q("SHOW CREATE TABLE oht.logs_v2 FORMAT TSVRaw").replace('CREATE TABLE oht.logs_v2', f'CREATE TABLE {DST}')
    ddl = ddl.replace('ORDER BY (device_id, source, offset)', f'ORDER BY ({KEY})', 1)
    # SSD-only merge tuning stays on the measurement copy of logs_v2 only.
    for k in ('max_bytes_to_merge_at_max_space_in_pool', 'number_of_free_entries_in_pool_to_lower_max_size_of_merge',
              'merge_selector_base', 'min_merge_bytes_to_use_direct_io'):
        ddl = re.sub(r',\s*' + k + r' = [^,\n]+', '', ddl)
    assert f'ORDER BY ({KEY})' in ddl and 'PARTITION BY' not in ddl
    assert 'max_bytes_to_merge' not in ddl and 'direct_io' not in ddl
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
        formatReadableSize(sum(bytes_on_disk)) AS disk FROM system.parts WHERE database='oht' AND table='{DST.split('.')[1]}' AND active""")[0]), flush=True)
