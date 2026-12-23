"""STO-404 분 이동 대응 검증 장치. 실습 ClickHouse(18124)의 격리 DB만 쓴다. 공용 DB · 레포 스키마는 건드리지 않는다.

변형(모두 같은 원본 {db}.logs 하나에 MV로 붙는다):
  v0  E3 그대로: 분 기준 슬림 사본 + 건드린 칸 재계산 (분 이동 대응 없음)
  v1  v0 + 식별자 이력(ident): 재계산 때 새로 들어온 식별자의 옛 분을 찾아 슬림 사본에 삭제 표시(tombstone)를 넣고 그 칸도 재계산
  v2  v0 + 감사(audit): 주기적으로 슬림 사본 전체에서 두 분에 살아 있는 식별자를 찾아 삭제 표시 후 재계산
  v3  분 기준을 collected_at으로 (삭제 표시 없음)
"""
import os, json, time, urllib.request, uuid
from lab_guard import guard

CH = "{}/?user={}&password={}".format(os.environ.get("CH_URL", "http://127.0.0.1:18124").rstrip("/"),
                                     os.environ.get("CH_USER", "default"), os.environ.get("CH_PASSWORD", ""))


def run(sql, tag="q"):
    guard(CH, sql)
    qid = f"{tag}-{uuid.uuid4().hex[:10]}"
    url = CH + "&query_id=" + qid + "&use_query_condition_cache=0"
    t = time.perf_counter()
    body = urllib.request.urlopen(urllib.request.Request(url, data=sql.encode(), method="POST"), timeout=600).read()
    return qid, time.perf_counter() - t, body.decode()


def rows(sql):
    _, _, b = run(sql + " FORMAT JSONCompact" if "FORMAT" not in sql else sql)
    return json.loads(b)["data"]


def one(sql):
    return rows(sql)[0][0]


def stats(qid):
    for _ in range(40):
        run("SYSTEM FLUSH LOGS", "meta")
        r = rows(f"SELECT read_rows, read_bytes, written_rows, query_duration_ms, memory_usage FROM system.query_log "
                 f"WHERE type='QueryFinish' AND query_id='{qid}'")
        if r:
            return dict(zip(("read_rows", "read_bytes", "written_rows", "ms", "mem"), (int(v) for v in r[0])))
        time.sleep(0.25)
    raise RuntimeError(f"query_log에 {qid} 없음")


def size(db, table):
    n, b = rows(f"SELECT sum(rows), sum(data_compressed_bytes) FROM system.parts WHERE database='{db}' AND table='{table}' AND active")[0]
    return int(n or 0), int(b or 0)


class Variant:
    def __init__(self, db, name, bucket="event_time", repair="none", margin_ms=5000):
        self.db, self.p, self.bucket, self.repair, self.margin_ms = db, f"{db}.{name}", bucket, repair, margin_ms
        self.name = name
        self.log = []          # 실행마다 비용 기록

    # ---------- DDL ----------
    def create(self):
        p, db = self.p, self.db
        ddl = [
            f"""CREATE TABLE {p}_slim (minute DateTime('UTC'), device_id LowCardinality(String), source String, `offset` UInt64,
                log_type LowCardinality(String), level LowCardinality(String), received_at DateTime64(3, 'UTC'),
                seq DateTime64(9, 'UTC'), is_deleted UInt8)
                ENGINE = ReplacingMergeTree(seq, is_deleted) ORDER BY (minute, device_id, source, `offset`)""",
            f"""CREATE MATERIALIZED VIEW {p}_slim_mv TO {p}_slim AS
                SELECT toStartOfMinute({self.bucket}) AS minute, device_id, source, `offset`, log_type, level, received_at,
                       now64(9) AS seq, toUInt8(0) AS is_deleted FROM {db}.logs""",
            # 표시는 슬림 사본에 이어 붙인다: 표시가 보이면 그 블록의 사본 행은 이미 보인다(probe 확인)
            f"""CREATE TABLE {p}_dirty (marked_at DateTime64(9, 'UTC'), minute DateTime('UTC'), device_id LowCardinality(String))
                ENGINE = MergeTree ORDER BY marked_at""",
            f"""CREATE MATERIALIZED VIEW {p}_dirty_mv TO {p}_dirty AS
                SELECT now64(9) AS marked_at, minute, device_id FROM {p}_slim GROUP BY minute, device_id""",
            f"""CREATE TABLE {p}_agg (minute DateTime('UTC'), device_id LowCardinality(String), counts Map(String, UInt64),
                rows UInt64, errors UInt64, warns UInt64, last_received DateTime64(3, 'UTC'), version DateTime64(9, 'UTC'))
                ENGINE = ReplacingMergeTree(version) ORDER BY (minute, device_id)""",
            f"""CREATE TABLE {p}_fleet (minute DateTime('UTC'), counts Map(String, UInt64), rows UInt64, version DateTime64(9, 'UTC'))
                ENGINE = ReplacingMergeTree(version) ORDER BY minute""",
            f"""CREATE TABLE {p}_state (name String, watermark DateTime64(9, 'UTC'))
                ENGINE = ReplacingMergeTree(watermark) ORDER BY name""",
            f"""CREATE TABLE {p}_run_cells (run_id String, minute DateTime('UTC'), device_id String)
                ENGINE = MergeTree ORDER BY (run_id, minute, device_id)""",
        ]
        if self.repair == "ident":
            ddl += [
                f"""CREATE TABLE {p}_ident (device_id LowCardinality(String), source String, `offset` UInt64,
                    minute DateTime('UTC'), seq DateTime64(9, 'UTC')) ENGINE = MergeTree ORDER BY (device_id, source, `offset`)""",
                f"""CREATE MATERIALIZED VIEW {p}_ident_mv TO {p}_ident AS
                    SELECT device_id, source, `offset`, minute, seq FROM {p}_slim WHERE is_deleted = 0""",
            ]
        for s in ddl:
            run(s, "ddl")

    def tables(self):
        t = ["slim", "dirty", "agg", "fleet"] + (["ident"] if self.repair == "ident" else [])
        return [f"{self.name}_{x}" for x in t]

    # ---------- 재계산 ----------
    def _cells(self, rid):
        return f"(SELECT minute, device_id FROM {self.p}_run_cells WHERE run_id = '{rid}')"

    def _tombstones_ident(self, rid, w):
        """이번 칸들에 새로 들어온 식별자에 대해 이력에서 최신 분이 아닌 분을 찾아 삭제 표시."""
        p = self.p
        stale = f"""
            SELECT device_id, source, `offset`, latest_seq, stale_minute FROM (
                SELECT device_id, source, `offset`, argMax(minute, seq) AS latest_minute, max(seq) AS latest_seq,
                       groupUniqArray(minute) AS ms
                FROM {p}_ident
                WHERE (device_id, source, `offset`) IN (
                    SELECT device_id, source, `offset` FROM {p}_slim
                    WHERE (minute, device_id) IN {self._cells(rid)} AND is_deleted = 0
                      AND seq >= {w} - toIntervalMillisecond({self.margin_ms}))
                GROUP BY device_id, source, `offset` HAVING length(ms) > 1)
            ARRAY JOIN arrayFilter(m -> m != latest_minute, ms) AS stale_minute"""
        q1, _, _ = run(f"""INSERT INTO {p}_slim (minute, device_id, source, `offset`, seq, is_deleted)
                          SELECT stale_minute, device_id, source, `offset`, latest_seq, 1 FROM ({stale})""", "tomb")
        # 옛 분 칸도 다시 센다
        q2, _, _ = run(f"""INSERT INTO {p}_run_cells SELECT DISTINCT '{rid}', stale_minute, device_id FROM ({stale})""", "tombcells")
        return q1, q2

    def recompute(self, fail_at=None, cells_sql=None, tombstone_sql=None):
        """한 번의 재계산. version = 시작 시각 - margin. 실패하면 상태(watermark)를 올리지 않는다."""
        p, rid = self.p, uuid.uuid4().hex[:12]
        t0 = time.perf_counter()
        start = one("SELECT toString(now64(9))")
        v = f"toDateTime64('{start}', 9, 'UTC') - toIntervalMillisecond({self.margin_ms})"
        w_raw = one(f"SELECT toString(max(watermark)) FROM {p}_state")
        w = f"toDateTime64('{w_raw}', 9, 'UTC')"
        qids = {}
        src = cells_sql or f"SELECT DISTINCT minute, device_id FROM {p}_dirty WHERE marked_at >= {w}"
        qids["cells"], _, _ = run(f"INSERT INTO {p}_run_cells SELECT '{rid}', minute, device_id FROM ({src})", "cells")
        if tombstone_sql:
            qids["tomb"], _, _ = run(tombstone_sql.format(rid=rid), "tomb")
        if self.repair == "ident":
            qids["tomb"], qids["tombcells"] = self._tombstones_ident(rid, w)
        if fail_at == "after_tombstones":
            raise RuntimeError("주입된 실패: 삭제 표시 뒤")
        counts = f"""SELECT minute, device_id, sumMap(map(concat(log_type, '|', level), toUInt64(1))) AS counts, count() AS rows,
                            countIf(level IN ('ERROR', 'FATAL')) AS errors, countIf(level = 'WARN') AS warns, max(received_at) AS last_received
                     FROM {p}_slim FINAL WHERE (minute, device_id) IN {self._cells(rid)} GROUP BY minute, device_id"""
        # 칸에 남은 줄이 없으면(전부 다른 분으로 이동) 0 행으로 덮어써 이전 값이 남지 않게 한다
        qids["agg"], _, _ = run(f"""INSERT INTO {p}_agg
            SELECT c.minute, c.device_id, s.counts, s.rows, s.errors, s.warns, s.last_received, {v}
            FROM (SELECT DISTINCT minute, device_id FROM {p}_run_cells WHERE run_id = '{rid}') AS c
            LEFT JOIN ({counts}) AS s USING (minute, device_id)
            SETTINGS join_use_nulls = 0""", "agg")
        if fail_at == "after_agg":
            raise RuntimeError("주입된 실패: 집계표 쓰기 뒤")
        qids["fleet"], _, _ = run(f"""INSERT INTO {p}_fleet
            SELECT m.minute, a.counts, a.rows, {v}
            FROM (SELECT DISTINCT minute FROM {p}_run_cells WHERE run_id = '{rid}') AS m
            LEFT JOIN (SELECT minute, sumMap(counts) AS counts, sum(rows) AS rows FROM {p}_agg FINAL
                       WHERE minute IN (SELECT minute FROM {p}_run_cells WHERE run_id = '{rid}') GROUP BY minute) AS a USING (minute)
            SETTINGS join_use_nulls = 0""", "fleet")
        run(f"INSERT INTO {p}_state VALUES ('watermark', {v})", "state")
        secs = time.perf_counter() - t0
        self.log.append({"rid": rid, "secs": secs, "qids": qids})
        return rid, secs, qids

    def cost(self, qids):
        out = {}
        for k, q in qids.items():
            out[k] = stats(q)
        tot = {f: sum(s[f] for s in out.values()) for f in ("read_rows", "read_bytes", "written_rows", "ms")}
        tot["mem_peak"] = max(s["mem"] for s in out.values())
        return out, tot

    # ---------- 감사(v2) ----------
    def audit(self):
        """슬림 사본 전체에서 둘 이상의 분에 살아 있는 식별자를 찾아 최신 분이 아닌 쪽에 삭제 표시, 그 칸을 재계산."""
        p = self.p
        dup = f"""SELECT device_id, source, `offset`, argMax(minute, seq) AS latest_minute, max(seq) AS latest_seq, groupUniqArray(minute) AS ms
                  FROM {p}_slim FINAL GROUP BY device_id, source, `offset` HAVING length(ms) > 1
                  SETTINGS max_memory_usage = 12000000000"""
        tbl = f"{self.name}_audit_{uuid.uuid4().hex[:6]}"
        qa, secs_a, _ = run(f"CREATE TABLE {self.db}.{tbl} ENGINE = Memory AS {dup}", "audit")
        found = int(one(f"SELECT count() FROM {self.db}.{tbl}"))
        tomb = f"""INSERT INTO {p}_slim (minute, device_id, source, `offset`, seq, is_deleted)
                   SELECT stale_minute, device_id, source, `offset`, latest_seq, 1 FROM {self.db}.{tbl}
                   ARRAY JOIN arrayFilter(m -> m != latest_minute, ms) AS stale_minute"""
        cells = f"""SELECT DISTINCT m AS minute, device_id FROM {self.db}.{tbl} ARRAY JOIN ms AS m"""
        rid, secs, qids = self.recompute(cells_sql=cells, tombstone_sql=tomb)
        run(f"DROP TABLE {self.db}.{tbl}")
        return found, secs_a, stats(qa), qids

    # ---------- 정답 비교 ----------
    def compare(self):
        db, p = self.db, self.p
        truth = f"""SELECT toStartOfMinute({self.bucket}) AS minute, device_id, concat(log_type, '|', level) AS k, count() AS c
                    FROM {db}.logs FINAL GROUP BY minute, device_id, k"""
        cand = f"""SELECT minute, device_id, k, v AS c FROM {p}_agg FINAL ARRAY JOIN mapKeys(counts) AS k, mapValues(counts) AS v WHERE v > 0"""
        diff, bad = rows(f"""SELECT sum(abs(toInt64(ifNull(a.c, 0)) - toInt64(ifNull(b.c, 0)))), countIf(ifNull(a.c, 0) != ifNull(b.c, 0))
                            FROM ({truth}) AS a FULL OUTER JOIN ({cand}) AS b USING (minute, device_id, k)
                            SETTINGS join_use_nulls = 1, max_memory_usage = 12000000000""")[0]
        ftruth = f"SELECT minute, k, sum(c) AS c FROM ({truth}) GROUP BY minute, k"
        fcand = f"SELECT minute, k, v AS c FROM {p}_fleet FINAL ARRAY JOIN mapKeys(counts) AS k, mapValues(counts) AS v WHERE v > 0"
        fdiff, fbad = rows(f"""SELECT sum(abs(toInt64(ifNull(a.c, 0)) - toInt64(ifNull(b.c, 0)))), countIf(ifNull(a.c, 0) != ifNull(b.c, 0))
                              FROM ({ftruth}) AS a FULL OUTER JOIN ({fcand}) AS b USING (minute, k)
                              SETTINGS join_use_nulls = 1, max_memory_usage = 12000000000""")[0]
        total = int(one(f"SELECT count() FROM {db}.logs FINAL"))
        agg_total = int(one(f"SELECT sum(rows) FROM {p}_agg FINAL"))
        return {"cell_diff": int(diff), "cells_bad": int(bad), "fleet_diff": int(fdiff), "fleet_bad": int(fbad),
                "truth_total": total, "agg_total": agg_total}


def setup(db, variants):
    run(f"DROP DATABASE IF EXISTS {db}")
    run(f"CREATE DATABASE {db}")
    run(f"CREATE TABLE {db}.logs AS oht.logs")   # 원본과 같은 엔진 · 정렬 키(0011 기준선)
    for v in variants:
        v.create()
