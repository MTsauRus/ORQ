import os, threading, time, urllib.request
from lab_guard import guard
CH = "{}/?user={}&password={}".format(os.environ.get("CH_URL", "http://127.0.0.1:18124").rstrip("/"),
                                     os.environ.get("CH_USER", "default"), os.environ.get("CH_PASSWORD", ""))
def q(sql):
    guard(CH, sql)
    return urllib.request.urlopen(urllib.request.Request(CH, data=sql.encode())).read().decode().strip()
for s in ["DROP DATABASE IF EXISTS probe", "CREATE DATABASE probe",
  "CREATE TABLE probe.a (k UInt64) ENGINE=MergeTree ORDER BY k",
  "CREATE TABLE probe.b (k UInt64, t DateTime64(9,'UTC')) ENGINE=MergeTree ORDER BY k",
  "CREATE MATERIALIZED VIEW probe.mv_b TO probe.b AS SELECT k, now64(9) AS t FROM probe.a",
  "CREATE TABLE probe.c (k UInt64, t DateTime64(9,'UTC'), t2 DateTime64(9,'UTC')) ENGINE=MergeTree ORDER BY k",
  "CREATE MATERIALIZED VIEW probe.mv_c TO probe.c AS SELECT k, t, now64(9) AS t2 FROM probe.b"]:
    q(s)
start = q("SELECT now64(9)")
# 블록 20개(블록당 1행), 블록마다 0.3초씩 걸리는 INSERT
th = threading.Thread(target=lambda: q("INSERT INTO probe.a SELECT number FROM numbers(20) WHERE sleepEachRow(0.3) = 0 SETTINGS max_block_size=1, min_insert_block_size_rows=1, min_insert_block_size_bytes=1, max_threads=1"))
th.start(); bad = 0; polls = 0
while th.is_alive():
    a, b, c = (int(q(f"SELECT count() FROM probe.{t}")) for t in "abc")
    polls += 1
    if not (a >= b >= c): bad += 1
    time.sleep(0.05)
th.join()
print("insert start", start, "| poll", polls, "| a>=b>=c 위반", bad)
print(q("SELECT count(), uniqExact(t), min(t), max(t), uniqExact(t2), max(t2) FROM probe.c FORMAT TSV"))
