"""STO-404 사전 집계 후보 비교(E1 증분 MV, E2 원본 FINAL 재계산, E3 시간 정렬 슬림 사본 + 재계산, E4 uniqExactState).
가짜 데이터(oht.logs_scale, 장비 2,000대 × 60분)만 쓴다."""
import os, json, time, urllib.request, uuid
from lab_guard import guard
CH = "{}/?user={}&password={}".format(os.environ.get("CH_URL", "http://127.0.0.1:18124").rstrip("/"),
                                     os.environ.get("CH_USER", "default"), os.environ.get("CH_PASSWORD", ""))
def run(sql, tag="q", fmt=True):
    guard(CH, sql)
    qid = f"{tag}-{uuid.uuid4().hex[:8]}"
    url = CH + ("&default_format=JSONCompact" if fmt else "") + "&use_query_condition_cache=0&query_id=" + qid
    t = time.perf_counter()
    body = urllib.request.urlopen(urllib.request.Request(url, data=sql.encode(), method="POST")).read()
    return qid, (time.perf_counter() - t), (json.loads(body)["data"] if fmt and body.strip() else None)
def x(sql, tag="ddl"): return run(sql, tag, fmt=False)
def stats(qid):
    for _ in range(20):   # FLUSH LOGS 직후에도 행이 늦게 보일 때가 있어 재시도
        x("SYSTEM FLUSH LOGS")
        _, _, r = run(f"SELECT read_rows, written_rows, query_duration_ms, memory_usage FROM system.query_log WHERE type='QueryFinish' AND query_id='{qid}'", "meta")
        if r: return [int(v) for v in r[0]]
        time.sleep(0.5)
    raise RuntimeError(f"query_log에 {qid} 없음")
def size(table):
    _, _, r = run(f"SELECT sum(rows), sum(data_compressed_bytes) FROM system.parts WHERE database='exp' AND table='{table}' AND active")
    return int(r[0][0] or 0), int(r[0][1] or 0)

import sys
RESUME = "--resume" in sys.argv
if not RESUME:
  x("DROP DATABASE IF EXISTS exp"); x("CREATE DATABASE exp")
  for s in ("plain", "e1", "e3", "e4"): x(f"CREATE TABLE exp.src_{s} AS oht.logs")
  # E1: 증분 MV → SummingMergeTree (minute × device × type × level)
  x("CREATE TABLE exp.e1_agg (minute DateTime('UTC'), device_id LowCardinality(String), log_type LowCardinality(String), level LowCardinality(String), rows UInt64) ENGINE = SummingMergeTree ORDER BY (minute, device_id, log_type, level)")
  x("CREATE MATERIALIZED VIEW exp.e1_mv TO exp.e1_agg AS SELECT toStartOfMinute(event_time) AS minute, device_id, log_type, level, count() AS rows FROM exp.src_e1 GROUP BY minute, device_id, log_type, level")
  # E3: 시간 정렬 슬림 사본(중복은 같은 키로 접힘) + 건드린 (분, 장비) 기록 + 재계산 집계표(장비 × 분 한 줄, Map으로 통째 교체)
  x("CREATE TABLE exp.e3_slim (minute DateTime('UTC'), device_id LowCardinality(String), source String, `offset` UInt64, log_type LowCardinality(String), level LowCardinality(String), received_at DateTime64(3, 'UTC'), stored_at DateTime64(3, 'UTC')) ENGINE = ReplacingMergeTree(stored_at) ORDER BY (minute, device_id, source, `offset`)")
  x("CREATE MATERIALIZED VIEW exp.e3_slim_mv TO exp.e3_slim AS SELECT toStartOfMinute(event_time) AS minute, device_id, source, `offset`, log_type, level, received_at, stored_at FROM exp.src_e3")
  x("CREATE TABLE exp.e3_dirty (marked_at DateTime64(3, 'UTC'), minute DateTime('UTC'), device_id LowCardinality(String)) ENGINE = MergeTree ORDER BY (marked_at, minute, device_id)")
  x("CREATE MATERIALIZED VIEW exp.e3_dirty_mv TO exp.e3_dirty AS SELECT now64(3) AS marked_at, toStartOfMinute(event_time) AS minute, device_id FROM exp.src_e3 GROUP BY minute, device_id")
  x("CREATE TABLE exp.e3_agg (minute DateTime('UTC'), device_id LowCardinality(String), counts Map(String, UInt64), rows UInt64, errors UInt64, warns UInt64, last_received DateTime64(3, 'UTC'), computed_at DateTime64(3, 'UTC')) ENGINE = ReplacingMergeTree(computed_at) ORDER BY (minute, device_id)")
  x("CREATE TABLE exp.e2_agg AS exp.e3_agg")
  # E4: uniqExactState(식별 해시) → AggregatingMergeTree
  x("CREATE TABLE exp.e4_agg (minute DateTime('UTC'), device_id LowCardinality(String), log_type LowCardinality(String), level LowCardinality(String), ids AggregateFunction(uniqExact, UInt64)) ENGINE = AggregatingMergeTree ORDER BY (minute, device_id, log_type, level)")
  x("CREATE MATERIALIZED VIEW exp.e4_mv TO exp.e4_agg AS SELECT toStartOfMinute(event_time) AS minute, device_id, log_type, level, uniqExactState(cityHash64(device_id, source, `offset`)) AS ids FROM exp.src_e4 GROUP BY minute, device_id, log_type, level")

AGG = """SELECT minute, device_id, mapFromArrays(s.1, s.2), count(), countIf(level IN ('ERROR','FATAL')), countIf(level = 'WARN'), max(received_at), now64(3)
         FROM (SELECT {m} AS minute, device_id, log_type, level, received_at FROM {src} FINAL WHERE ({m}, device_id) IN (SELECT minute, device_id FROM exp.e3_dirty WHERE marked_at > fromUnixTimestamp64Milli({since}, 'UTC')))
         GROUP BY minute, device_id WITH TOTALS HAVING 1 SETTINGS max_memory_usage = 8000000000"""
def recompute(target, src, m, since):
    sql = f"INSERT INTO {target} SELECT minute, device_id, mapFromArrays(s.1, s.2), count(), countIf(level IN ('ERROR','FATAL')), countIf(level = 'WARN'), max(received_at), now64(3) FROM (SELECT {m} AS minute, device_id, log_type, level, received_at FROM {src} FINAL WHERE ({m}, device_id) IN (SELECT DISTINCT minute, device_id FROM exp.e3_dirty WHERE marked_at > fromUnixTimestamp64Milli({since}, 'UTC'))) GROUP BY minute, device_id WITH TOTALS"
    sql = sql.replace(" WITH TOTALS", "").replace("mapFromArrays(s.1, s.2)", "mapFromArrays((sumMap([concat(log_type, '|', level)], [toUInt64(1)])).1, (sumMap([concat(log_type, '|', level)], [toUInt64(1)])).2)")
    q, secs, _ = run(sql, "recompute", fmt=False)
    return stats(q), secs

print("== 1) 기본 적재 7,176만 행: MV가 더하는 적재 비용")
load = {}
for s in (() if RESUME else ("plain", "e1", "e3", "e4")):
    q, secs, _ = run(f"INSERT INTO exp.src_{s} SELECT * FROM oht.logs_scale SETTINGS max_insert_threads = 4", f"load-{s}", fmt=False)
    load[s] = secs; print(f"  src_{s}: {secs:6.1f}s")
t0 = int(run("SELECT toUnixTimestamp64Milli(toDateTime64('2000-01-01', 3, 'UTC'))")[2][0][0])
if not RESUME:
  st3, s3 = recompute("exp.e3_agg", "exp.e3_slim", "minute", t0)
  print(f"  E3 최초 계산(슬림 사본 → 집계표): {s3:.1f}s read {st3[0]:,}행 written {st3[1]:,}")
_, _, base_marked = run("SELECT toUnixTimestamp64Milli(max(marked_at)) FROM exp.e3_dirty")
mark = int(base_marked[0][0])
x("INSERT INTO exp.e2_agg SELECT * FROM exp.e3_agg")   # E2도 같은 출발점

print("== 2) 시나리오: 재전송 · 늦게 도착 · 재해석(레벨 변경)")
_, _, r = run("SELECT toUnixTimestamp64Milli(max(event_time)) FROM oht.logs_scale"); tmax = int(r[0][0])
SCEN = {
 "재전송(20대 × 5분)": f"SELECT * REPLACE (now64(3) AS stored_at, now64(3) AS received_at) FROM oht.logs_scale WHERE toUInt32(substring(device_id, 3)) < 20 AND event_time >= fromUnixTimestamp64Milli({tmax} - 1800000, 'UTC') AND event_time < fromUnixTimestamp64Milli({tmax} - 1500000, 'UTC')",
 "늦게 도착(10대, 40분 전 새 줄)": f"SELECT * REPLACE (concat(device_id, '/FAKE/LATE.jsonl') AS source, now64(3) AS stored_at, now64(3) AS received_at) FROM oht.logs_scale WHERE toUInt32(substring(device_id, 3)) BETWEEN 100 AND 109 AND event_time >= fromUnixTimestamp64Milli({tmax} - 2400000, 'UTC') AND event_time < fromUnixTimestamp64Milli({tmax} - 2340000, 'UTC')",
 "재해석(5대 × 1분, INFO→ERROR)": f"SELECT * REPLACE (if(level = 'INFO', 'ERROR', level) AS level, now64(3) AS stored_at) FROM oht.logs_scale WHERE toUInt32(substring(device_id, 3)) BETWEEN 200 AND 204 AND event_time >= fromUnixTimestamp64Milli({tmax} - 600000, 'UTC') AND event_time < fromUnixTimestamp64Milli({tmax} - 540000, 'UTC')",
}
time.sleep(0.01)
for name, sel in SCEN.items():
    n = None
    for s in ("plain", "e1", "e3", "e4"):
        x(f"INSERT INTO exp.src_{s} {sel}")
    _, _, c = run(f"SELECT count() FROM ({sel})"); print(f"  {name}: {int(c[0][0]):,}줄")
st3b, s3b = recompute("exp.e3_agg", "exp.e3_slim", "minute", mark)
st2b, s2b = recompute("exp.e2_agg", "exp.src_plain", "toStartOfMinute(event_time)", mark)
print(f"  E3 재계산(건드린 분만, 슬림 사본에서): {s3b:.2f}s read {st3b[0]:,}행 written {st3b[1]:,} mem {st3b[3]/1048576:.0f}MiB")
print(f"  E2 재계산(건드린 분만, 원본 FINAL에서): {s2b:.2f}s read {st2b[0]:,}행 written {st2b[1]:,} mem {st2b[3]/1048576:.0f}MiB")

print("== 3) 정확성: 원본 FINAL(장비 × 분 × type × level)과의 건수 차이 합")
TRUTH = "SELECT toStartOfMinute(event_time) AS minute, device_id, log_type, level, count() AS c FROM exp.src_plain FINAL GROUP BY minute, device_id, log_type, level"
CAND = {
 "E1 증분 MV": "SELECT minute, device_id, log_type, level, sum(rows) AS c FROM exp.e1_agg GROUP BY minute, device_id, log_type, level",
 "E2 원본 재계산": "SELECT minute, device_id, splitByChar('|', k)[1] AS log_type, splitByChar('|', k)[2] AS level, v AS c FROM exp.e2_agg FINAL ARRAY JOIN mapKeys(counts) AS k, mapValues(counts) AS v",
 "E3 슬림+재계산": "SELECT minute, device_id, splitByChar('|', k)[1] AS log_type, splitByChar('|', k)[2] AS level, v AS c FROM exp.e3_agg FINAL ARRAY JOIN mapKeys(counts) AS k, mapValues(counts) AS v",
 "E4 uniqExactState": "SELECT minute, device_id, log_type, level, uniqExactMerge(ids) AS c FROM exp.e4_agg GROUP BY minute, device_id, log_type, level",
}
_, _, tot = run(f"SELECT sum(c) FROM ({TRUTH})"); total = int(tot[0][0])
for name, sql in CAND.items():
    _, _, r = run(f"SELECT sum(abs(ifNull(a.c, 0) - ifNull(b.c, 0))), countIf(ifNull(a.c, 0) != ifNull(b.c, 0)) FROM ({TRUTH}) AS a FULL OUTER JOIN ({sql}) AS b USING (minute, device_id, log_type, level) SETTINGS join_use_nulls = 1, max_memory_usage = 8000000000")
    print(f"  {name}: 건수 차이 합 {int(r[0][0]):,} / 논리 {total:,} · 어긋난 칸 {int(r[0][1]):,}")

print("== 4) 저장 용량(압축 후)")
for t in ("src_plain", "e1_agg", "e3_slim", "e3_dirty", "e3_agg", "e4_agg"):
    n, b = size(t); print(f"  {t:10}: {n:>12,}행 {b/1048576:9.1f}MiB")
json.dump({"mark": mark, "tmax": tmax}, open("results/exp_e1_e4_state.json", "w"))

print("== 5) 조회 지연: DSH-505 15분 장비 상태 · DSH-504 60분 추이 (5회 중앙값, 같은 event_time 창)")
# 전체 장비 × 분 × type|level 롤업(분당 ~10행): E3 집계표에서 다시 만든다고 가정
x("DROP TABLE IF EXISTS exp.e5_fleet")
x("CREATE TABLE exp.e5_fleet (minute DateTime('UTC'), log_type LowCardinality(String), level LowCardinality(String), rows UInt64) ENGINE = ReplacingMergeTree ORDER BY (minute, log_type, level)")
q5, s5, _ = run("INSERT INTO exp.e5_fleet SELECT minute, splitByChar('|', k)[1], splitByChar('|', k)[2], sum(v) FROM exp.e3_agg FINAL ARRAY JOIN mapKeys(counts) AS k, mapValues(counts) AS v GROUP BY minute, k", "fleet", fmt=False)
print(f"  e5_fleet 전체 재생성: {s5:.2f}s ({size('e5_fleet')[0]:,}행)")
W15 = f"fromUnixTimestamp64Milli({tmax} - 900000, 'UTC')"
W60 = f"fromUnixTimestamp64Milli({tmax} - 3600000, 'UTC')"
ERR = "level IN ('ERROR','FATAL')"
Q = {
 "상태15 원본 FINAL": f"SELECT device_id, count(), countIf({ERR}), countIf(level='WARN'), max(received_at) FROM exp.src_plain FINAL WHERE event_time >= {W15} GROUP BY device_id",
 "상태15 E1": f"SELECT device_id, sum(rows), sumIf(rows, {ERR}), sumIf(rows, level='WARN') FROM exp.e1_agg WHERE minute >= {W15} GROUP BY device_id",
 "상태15 E3": f"SELECT device_id, sum(rows), sum(errors), sum(warns), max(last_received) FROM exp.e3_agg FINAL WHERE minute >= {W15} GROUP BY device_id",
 "상태15 E4": f"SELECT device_id, sum(c), sumIf(c, {ERR}), sumIf(c, level='WARN') FROM (SELECT device_id, level, uniqExactMerge(ids) AS c FROM exp.e4_agg WHERE minute >= {W15} GROUP BY device_id, log_type, level) GROUP BY device_id",
 "추이60 전체 원본 FINAL": f"SELECT toStartOfMinute(event_time) AS m, level, count() FROM exp.src_plain FINAL WHERE event_time >= {W60} GROUP BY m, level",
 "추이60 전체 E1": f"SELECT minute, level, sum(rows) FROM exp.e1_agg WHERE minute >= {W60} GROUP BY minute, level",
 "추이60 전체 E3": f"SELECT minute, splitByChar('|', k)[2] AS level, sum(v) FROM exp.e3_agg FINAL ARRAY JOIN mapKeys(counts) AS k, mapValues(counts) AS v WHERE minute >= {W60} GROUP BY minute, level",
 "추이60 전체 E4": f"SELECT minute, level, sum(c) FROM (SELECT minute, level, uniqExactMerge(ids) AS c FROM exp.e4_agg WHERE minute >= {W60} GROUP BY minute, device_id, log_type, level) GROUP BY minute, level",
 "추이60 전체 E5 롤업": f"SELECT minute, level, sum(rows) FROM exp.e5_fleet FINAL WHERE minute >= {W60} GROUP BY minute, level",
 "추이60 장비1대 원본 FINAL": f"SELECT toStartOfMinute(event_time) AS m, level, count() FROM exp.src_plain FINAL WHERE device_id = 'SC0007' AND event_time >= {W60} GROUP BY m, level",
 "추이60 장비1대 E3": f"SELECT minute, splitByChar('|', k)[2] AS level, sum(v) FROM exp.e3_agg FINAL ARRAY JOIN mapKeys(counts) AS k, mapValues(counts) AS v WHERE device_id = 'SC0007' AND minute >= {W60} GROUP BY minute, level",
}
_, _, d = run("SELECT any(device_id) FROM exp.src_plain WHERE toUInt32(substring(device_id, 3)) = 7")
dev = d[0][0]
for name, sql in Q.items():
    sql = sql.replace("'SC0007'", f"'{dev}'")
    res = []
    for _ in range(5):
        q, secs, _ = run(sql + " FORMAT Null", "lat", fmt=False); res.append((secs, q))
    res.sort(); secs, q = res[2]; st = stats(q)
    print(f"  {name:22}: {secs*1000:7.0f}ms read {st[0]:>12,}행 mem {st[3]/1048576:7.0f}MiB")
