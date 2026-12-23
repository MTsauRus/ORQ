"""Time-ordered projection test on a separate, default-settings ClickHouse 26.8 (`oht-projtest`, 127.0.0.1:38123).
Copies 1 dense hour (2026-11-15 15:00-16:00 UTC, devices with cityHash64(device_id) % 7 = 0, about 1e8 rows) from the
SSD DB over the docker network, then builds:
  A  oht.logs_v2            repo schema (migrations 001-007), fully merged (OPTIMIZE FINAL)
  B  oht.logs_v2_p          A's parts attached + PROJECTION p_time (SELECT _part_offset ORDER BY event_time), materialized
                           (needs deduplicate_merge_projection_mode = 'rebuild' on ReplacingMergeTree)
Stage-1 queries (no FINAL, newest 501 candidates, like one cursor page) are compared on A vs B: time, read rows,
same identities. Read only on the SSD DB. Terms are picked from the data and never printed.
  python projtest.py setup | python projtest.py bench > results/projtest.jsonl
"""
import json, sys, time
import ch
import search as S
import suite_search as U

TEST = 'http://127.0.0.1:38123/'
SSD = 'http://127.0.0.1:28123/'
WINDOW = ("event_time >= '2026-11-15 15:00:00' AND event_time < '2026-11-15 16:00:00' "
          "AND cityHash64(device_id) % 7 = 0")
END = '2026-11-15 16:00:00'


def q(sql, url=TEST, settings=None):
    ch.URL = url
    return ch.q(sql, None, settings)


def setup():
    ch.URL = TEST
    cols = [r['name'] for r in ch.rows("SELECT name FROM system.columns WHERE database='oht' AND table='logs_v2' "
                                       "AND default_kind NOT IN ('ALIAS','EPHEMERAL') ORDER BY position")]
    c = ', '.join(f'`{x}`' for x in cols)
    t0 = time.time()
    q("TRUNCATE TABLE oht.logs_v2")
    # 5-minute chunks, 2 threads, 200k-row blocks: one-shot copy hit the 4 GiB query limit (JSON + text index build)
    for m in range(0, 60, 5):
        w = (f"event_time >= toDateTime64('2026-11-15 15:00:00', 3, 'UTC') + INTERVAL {m} MINUTE AND "
             f"event_time < toDateTime64('2026-11-15 15:00:00', 3, 'UTC') + INTERVAL {m + 5} MINUTE "
             f"AND cityHash64(device_id) % 7 = 0")
        q(f"INSERT INTO oht.logs_v2 ({c}) SELECT {c} FROM remote('clickhouse:9000', oht.logs_v2, 'oht', 'oht_local_dev') "
          f"WHERE {w}", settings={'insert_allow_materialized_columns': 1, 'max_insert_threads': 2, 'max_threads': 2,
                                  'max_execution_time': 0, 'max_memory_usage': 4 * 1024 ** 3,
                                  'min_insert_block_size_rows': 200000, 'min_insert_block_size_bytes': 268435456})
        print(f'  15:{m:02d} chunk done, total', q("SELECT count() FROM oht.logs_v2 FORMAT TSV").strip(),
              f'{time.time() - t0:.0f}s', flush=True)
    print('copied', q("SELECT count() FROM oht.logs_v2 FORMAT TSV").strip(), f'in {time.time() - t0:.0f}s', flush=True)
    t0 = time.time()
    q("OPTIMIZE TABLE oht.logs_v2 FINAL", settings={'max_execution_time': 0})
    print('A merged', q("SELECT count(), formatReadableSize(sum(bytes_on_disk)) FROM system.parts WHERE database='oht' "
                        "AND table='logs_v2' AND active FORMAT TSV").strip(), f'in {time.time() - t0:.0f}s', flush=True)
    q("DROP TABLE IF EXISTS oht.logs_v2_p SYNC")
    q("CREATE TABLE oht.logs_v2_p AS oht.logs_v2")
    # ReplacingMergeTree refuses projections unless merges rebuild them (26.8 default deduplicate_merge_projection_mode=throw)
    q("ALTER TABLE oht.logs_v2_p MODIFY SETTING deduplicate_merge_projection_mode = 'rebuild'")
    q("ALTER TABLE oht.logs_v2_p ADD PROJECTION p_time (SELECT _part_offset ORDER BY event_time)")
    q("ALTER TABLE oht.logs_v2_p ATTACH PARTITION tuple() FROM oht.logs_v2")
    t0 = time.time()
    q("ALTER TABLE oht.logs_v2_p MATERIALIZE PROJECTION p_time SETTINGS mutations_sync = 1",
      settings={'max_execution_time': 0})
    print('B projection', q("SELECT count(), formatReadableSize(sum(bytes_on_disk)) FROM system.parts WHERE database='oht' "
                            "AND table='logs_v2_p' AND active FORMAT TSV").strip(), f'in {time.time() - t0:.0f}s',
          q("SELECT formatReadableSize(sum(bytes_on_disk)) FROM system.projection_parts WHERE database='oht' "
            "AND table='logs_v2_p' AND active FORMAT TSV").strip(), flush=True)


def bench():
    ch.URL = TEST
    U.END, U.PICK_SEC = END, 60
    p = U.pick('oht.logs_v2')
    conds = {
        'device_all': '1',
        'text_common2': f"search_text LIKE '%{U.esc(p['common2'])}%'",
        'text_common3': f"search_text LIKE '%{U.esc(p['common3'])}%'",
        'text_rare2': f"search_text LIKE '%{U.esc(p['rare2'])}%'",
        'text_phrase': f"search_text LIKE '%{U.esc(p['phrase'])}%'",
        'index_method': f"method = '{U.esc(p['method'])}'",
    }
    if p.get('carrier'):
        conds['index_carrier_prefix'] = f"carrier_id LIKE '{U.esc(p['carrier'][:4])}%'"
    settings = {**S.BASE, 'max_execution_time': 120, 'max_memory_usage': 2147483648,
                # 26.8 skips the projection index when it would select more than 1e6 rows (default); a 1-minute window
                # here is about 2e6 rows, so raise it. Recorded as a needed query setting.
                'max_projection_rows_to_use_projection_index': 1_000_000_000}
    for window, sec in (('1m', 60), ('5m', 300), ('15m', 900), ('60m', 3600)):
        for name, cond in conds.items():
            where = f"event_time >= toDateTime64('{END}', 3, 'UTC') - INTERVAL {sec} SECOND " \
                    f"AND event_time < toDateTime64('{END}', 3, 'UTC') AND {cond}"
            res = {}
            for table in ('oht.logs_v2', 'oht.logs_v2_p'):
                qids, keys = [], None
                for _ in range(3):
                    qid, rows = S.run(f"SELECT {S.CAND} FROM {table} WHERE {where}{S.ORDER} LIMIT 501", settings)
                    qids.append(qid)
                    keys = [(r['device_id'], r['source'], r['offset_value']) for r in rows or []]
                st = S.stats(qids)
                res[table] = {'ms': st['ms_med'], 'read_m': round(st['read_rows'] / 1e6, 2), 'errors': st['errors'],
                              'found': len(keys), 'keys': hash(tuple(keys))}
            a, b = res['oht.logs_v2'], res['oht.logs_v2_p']
            print(json.dumps({'case': f'{name}_{window}', 'A_ms': a['ms'], 'A_read_m': a['read_m'], 'B_ms': b['ms'],
                              'B_read_m': b['read_m'], 'found': a['found'], 'same': a['keys'] == b['keys'],
                              'errors': a['errors'] + b['errors']}), flush=True)


if __name__ == '__main__':
    {'setup': setup, 'bench': bench}[sys.argv[1]]()
