"""v1b: v1(식별자 이력)에 개선안을 하나씩 켤 수 있게 한 변형. 실습 DB(18124)의 격리 DB만 쓴다.

flags
  once      I2 오래된 분(stale) 계산을 한 번만 하고 표로 남겨 삭제 표시 · 칸 추가에 같이 쓴다
  opt       I3 이력 표 source LowCardinality + index_granularity 1024
  hw        I1 파일별 처리한 최대 offset보다 뒤의 새 줄은 이력 조회 생략(같은 창 안의 중복만 따로 조회)
  tiebreak  같은 블록 안 같은 식별자: seq에 블록 안 줄 번호(ns)를 더해 '나중 줄이 이김'을 원본과 맞춘다
  feed      B 구조: 원본이 아니라 별도 입력 표(Null 엔진)에 MV를 붙인다(원본 적재와 분리)
"""
import time, uuid
from harness import run, one, rows, stats, size


class V1b:
    def __init__(self, db, name, once=False, opt=False, hw=False, tiebreak=False, feed=False, margin_ms=5000, bucket="event_time"):
        self.db, self.name, self.p = db, name, f"{db}.{name}"
        self.once, self.opt, self.hw, self.tiebreak, self.feed = once, opt, hw, tiebreak, feed
        self.margin_ms, self.bucket, self.log = margin_ms, bucket, []

    @property
    def src(self):
        return f"{self.p}_feed" if self.feed else f"{self.db}.logs"

    def create(self):
        p = self.p
        seq = "now64(9) + toIntervalNanosecond(rowNumberInBlock())" if self.tiebreak else "now64(9)"
        src_t = "LowCardinality(String)" if self.opt else "String"
        gran = " SETTINGS index_granularity = 1024" if self.opt else ""
        ddl = []
        if self.feed:
            ddl.append(f"CREATE TABLE {p}_feed AS {self.db}.logs ENGINE = Null")
        ddl += [
            f"""CREATE TABLE {p}_slim (minute DateTime('UTC'), device_id LowCardinality(String), source String, `offset` UInt64,
                log_type LowCardinality(String), level LowCardinality(String), received_at DateTime64(3, 'UTC'),
                seq DateTime64(9, 'UTC'), is_deleted UInt8)
                ENGINE = ReplacingMergeTree(seq, is_deleted) ORDER BY (minute, device_id, source, `offset`)""",
            f"""CREATE MATERIALIZED VIEW {p}_slim_mv TO {p}_slim AS
                SELECT toStartOfMinute({self.bucket}) AS minute, device_id, source, `offset`, log_type, level, received_at,
                       {seq} AS seq, toUInt8(0) AS is_deleted FROM {self.src}""",
            f"""CREATE TABLE {p}_dirty (marked_at DateTime64(9, 'UTC'), minute DateTime('UTC'), device_id LowCardinality(String))
                ENGINE = MergeTree ORDER BY marked_at""",
            f"""CREATE MATERIALIZED VIEW {p}_dirty_mv TO {p}_dirty AS
                SELECT now64(9) AS marked_at, minute, device_id FROM {p}_slim GROUP BY minute, device_id""",
            f"""CREATE TABLE {p}_ident (device_id LowCardinality(String), source {src_t}, `offset` UInt64,
                minute DateTime('UTC'), seq DateTime64(9, 'UTC')) ENGINE = MergeTree ORDER BY (device_id, source, `offset`){gran}""",
            f"""CREATE MATERIALIZED VIEW {p}_ident_mv TO {p}_ident AS
                SELECT device_id, source, `offset`, minute, seq FROM {p}_slim WHERE is_deleted = 0""",
            f"""CREATE TABLE {p}_agg (minute DateTime('UTC'), device_id LowCardinality(String), counts Map(String, UInt64),
                rows UInt64, errors UInt64, warns UInt64, last_received DateTime64(3, 'UTC'), version DateTime64(9, 'UTC'))
                ENGINE = ReplacingMergeTree(version) ORDER BY (minute, device_id)""",
            f"""CREATE TABLE {p}_fleet (minute DateTime('UTC'), counts Map(String, UInt64), rows UInt64, version DateTime64(9, 'UTC'))
                ENGINE = ReplacingMergeTree(version) ORDER BY minute""",
            f"CREATE TABLE {p}_state (name String, watermark DateTime64(9, 'UTC')) ENGINE = ReplacingMergeTree(watermark) ORDER BY name",
            f"CREATE TABLE {p}_run_cells (run_id String, minute DateTime('UTC'), device_id String) ENGINE = MergeTree ORDER BY (run_id, minute, device_id)",
            f"""CREATE TABLE {p}_run_new (run_id String, device_id String, source String, `offset` UInt64, minute DateTime('UTC'))
                ENGINE = MergeTree ORDER BY (run_id, device_id, source, `offset`)""",
            f"""CREATE TABLE {p}_run_stale (run_id String, device_id String, source String, `offset` UInt64, latest_seq DateTime64(9, 'UTC'),
                stale_minute DateTime('UTC')) ENGINE = MergeTree ORDER BY (run_id, device_id, source, `offset`)""",
            f"""CREATE TABLE {p}_hw (device_id LowCardinality(String), source String, max_offset UInt64)
                ENGINE = ReplacingMergeTree(max_offset) ORDER BY (device_id, source)""",
        ]
        for s in ddl:
            run(s, "ddl")

    def tables(self):
        return [f"{self.name}_{x}" for x in ("slim", "dirty", "ident", "agg", "fleet", "hw")]

    def _cells(self, rid):
        return f"(SELECT minute, device_id FROM {self.p}_run_cells WHERE run_id = '{rid}')"

    def recompute(self, fail_at=None, device_range=None, rid=None, start=None, w_raw=None, update_state=True):
        p = self.p
        rid = rid or uuid.uuid4().hex[:12]
        t0 = time.perf_counter()
        start = start or one("SELECT toString(now64(9))")
        v = f"toDateTime64('{start}', 9, 'UTC') - toIntervalMillisecond({self.margin_ms})"
        w_raw = w_raw or one(f"SELECT toString(max(watermark)) FROM {p}_state")
        w = f"toDateTime64('{w_raw}', 9, 'UTC')"
        dr = f" AND device_id BETWEEN '{device_range[0]}' AND '{device_range[1]}'" if device_range else ""
        q = {}
        q["cells"], _, _ = run(f"INSERT INTO {p}_run_cells SELECT DISTINCT '{rid}', minute, device_id FROM {p}_dirty WHERE marked_at >= {w}{dr}", "cells")
        # 이번 칸들에 새로 들어온 줄(창 시작보다 margin만큼 앞까지)
        q["new"], _, _ = run(f"""INSERT INTO {p}_run_new SELECT '{rid}', device_id, source, `offset`, minute FROM {p}_slim
            WHERE (minute, device_id) IN {self._cells(rid)} AND is_deleted = 0 AND seq >= {w} - toIntervalMillisecond({self.margin_ms})""", "new")
        new = f"(SELECT device_id, source, `offset`, minute FROM {p}_run_new WHERE run_id = '{rid}')"
        if self.hw:
            # 처리한 최대 offset 이하(다시 들어온 줄 · 역순 도착 · 파일 초기화) + 같은 창 안에서 두 분 이상에 나온 식별자만 조회
            lookup = f"""(SELECT device_id, source, `offset` FROM {new} AS n
                          INNER JOIN (SELECT device_id, source, max(max_offset) AS mx FROM {p}_hw
                                      WHERE (device_id, source) IN (SELECT DISTINCT device_id, source FROM {new}) GROUP BY device_id, source) AS h
                          USING (device_id, source) WHERE n.`offset` <= h.mx
                          UNION DISTINCT
                          SELECT device_id, source, `offset` FROM {new} GROUP BY device_id, source, `offset` HAVING uniqExact(minute) > 1)"""
        else:
            lookup = f"(SELECT device_id, source, `offset` FROM {new})"
        stale = f"""SELECT device_id, source, `offset`, latest_seq, stale_minute FROM (
                SELECT device_id, source, `offset`, argMax(minute, seq) AS latest_minute, max(seq) AS latest_seq, groupUniqArray(minute) AS ms
                FROM {p}_ident WHERE (device_id, source, `offset`) IN {lookup}
                GROUP BY device_id, source, `offset` HAVING length(ms) > 1)
            ARRAY JOIN arrayFilter(m -> m != latest_minute, ms) AS stale_minute"""
        if self.once:
            q["stale"], _, _ = run(f"INSERT INTO {p}_run_stale SELECT '{rid}', * FROM ({stale})", "stale")
            st = f"(SELECT device_id, source, `offset`, latest_seq, stale_minute FROM {p}_run_stale WHERE run_id = '{rid}')"
            q["tomb"], _, _ = run(f"""INSERT INTO {p}_slim (minute, device_id, source, `offset`, seq, is_deleted)
                SELECT stale_minute, device_id, source, `offset`, latest_seq, 1 FROM {st}""", "tomb")
            q["tombcells"], _, _ = run(f"INSERT INTO {p}_run_cells SELECT DISTINCT '{rid}', stale_minute, device_id FROM {st}", "tombcells")
        else:
            q["tomb"], _, _ = run(f"""INSERT INTO {p}_slim (minute, device_id, source, `offset`, seq, is_deleted)
                SELECT stale_minute, device_id, source, `offset`, latest_seq, 1 FROM ({stale})""", "tomb")
            q["tombcells"], _, _ = run(f"INSERT INTO {p}_run_cells SELECT DISTINCT '{rid}', stale_minute, device_id FROM ({stale})", "tombcells")
        if fail_at == "after_tombstones":
            raise RuntimeError("주입된 실패: 삭제 표시 뒤")
        counts = f"""SELECT minute, device_id, sumMap(map(concat(log_type, '|', level), toUInt64(1))) AS counts, count() AS rows,
                            countIf(level IN ('ERROR', 'FATAL')) AS errors, countIf(level = 'WARN') AS warns, max(received_at) AS last_received
                     FROM {p}_slim FINAL WHERE (minute, device_id) IN {self._cells(rid)} GROUP BY minute, device_id"""
        q["agg"], _, _ = run(f"""INSERT INTO {p}_agg
            SELECT c.minute, c.device_id, s.counts, s.rows, s.errors, s.warns, s.last_received, {v}
            FROM (SELECT DISTINCT minute, device_id FROM {p}_run_cells WHERE run_id = '{rid}') AS c
            LEFT JOIN ({counts}) AS s USING (minute, device_id) SETTINGS join_use_nulls = 0""", "agg")
        if fail_at == "after_agg":
            raise RuntimeError("주입된 실패: 집계표 쓰기 뒤")
        q["fleet"], _, _ = run(f"""INSERT INTO {p}_fleet
            SELECT m.minute, a.counts, a.rows, {v}
            FROM (SELECT DISTINCT minute FROM {p}_run_cells WHERE run_id = '{rid}') AS m
            LEFT JOIN (SELECT minute, sumMap(counts) AS counts, sum(rows) AS rows FROM {p}_agg FINAL
                       WHERE minute IN (SELECT minute FROM {p}_run_cells WHERE run_id = '{rid}') GROUP BY minute) AS a USING (minute)
            SETTINGS join_use_nulls = 0""", "fleet")
        if fail_at == "after_fleet":
            raise RuntimeError("주입된 실패: 롤업 쓰기 뒤, 최대 offset · 상태 갱신 전")
        if self.hw:   # 상태보다 먼저: 상태를 본 다른 작업은 이 최대 offset도 본다
            q["hw"], _, _ = run(f"INSERT INTO {p}_hw SELECT device_id, source, max(`offset`) FROM {new} GROUP BY device_id, source", "hw")
        if update_state:
            run(f"INSERT INTO {p}_state VALUES ('watermark', {v})", "state")
        secs = time.perf_counter() - t0
        self.log.append({"rid": rid, "secs": secs})
        return rid, secs, q

    def initial_chunked(self, chunks):
        """I4: 최초 계산을 장비 범위로 나눠 같은 시작 시각 · 같은 창으로 돌리고, 마지막에 한 번만 상태를 올린다."""
        start = one("SELECT toString(now64(9))")
        w_raw = one(f"SELECT toString(max(watermark)) FROM {self.p}_state")
        allq, t0 = [], time.perf_counter()
        for a, b in chunks:
            _, _, q = self.recompute(device_range=(a, b), start=start, w_raw=w_raw, update_state=False)
            allq.append(q)
        v = f"toDateTime64('{start}', 9, 'UTC') - toIntervalMillisecond({self.margin_ms})"
        run(f"INSERT INTO {self.p}_state VALUES ('watermark', {v})", "state")
        return time.perf_counter() - t0, allq

    def cost(self, qs):
        if isinstance(qs, dict):
            qs = [qs]
        per = {}
        for q in qs:
            for k, qid in q.items():
                s = stats(qid)
                a = per.setdefault(k, {"read_rows": 0, "read_bytes": 0, "ms": 0, "mem": 0})
                a["read_rows"] += s["read_rows"]; a["read_bytes"] += s["read_bytes"]; a["ms"] += s["ms"]; a["mem"] = max(a["mem"], s["mem"])
        tot = {f: sum(s[f] for s in per.values()) for f in ("read_rows", "read_bytes", "ms")}
        tot["mem_peak_MiB"] = max(s["mem"] for s in per.values()) // 1048576
        return per, tot

    def compare(self):
        db, p = self.db, self.p
        truth = f"""SELECT toStartOfMinute({self.bucket}) AS minute, device_id, concat(log_type, '|', level) AS k, count() AS c
                    FROM {db}.logs FINAL GROUP BY minute, device_id, k"""
        cand = f"SELECT minute, device_id, k, v AS c FROM {p}_agg FINAL ARRAY JOIN mapKeys(counts) AS k, mapValues(counts) AS v WHERE v > 0"
        diff, bad = rows(f"""SELECT sum(abs(toInt64(ifNull(a.c, 0)) - toInt64(ifNull(b.c, 0)))), countIf(ifNull(a.c, 0) != ifNull(b.c, 0))
                            FROM ({truth}) AS a FULL OUTER JOIN ({cand}) AS b USING (minute, device_id, k)
                            SETTINGS join_use_nulls = 1, max_memory_usage = 12000000000""")[0]
        ftruth = f"SELECT minute, k, sum(c) AS c FROM ({truth}) GROUP BY minute, k"
        fcand = f"SELECT minute, k, v AS c FROM {p}_fleet FINAL ARRAY JOIN mapKeys(counts) AS k, mapValues(counts) AS v WHERE v > 0"
        fdiff, _ = rows(f"""SELECT sum(abs(toInt64(ifNull(a.c, 0)) - toInt64(ifNull(b.c, 0)))), countIf(ifNull(a.c, 0) != ifNull(b.c, 0))
                           FROM ({ftruth}) AS a FULL OUTER JOIN ({fcand}) AS b USING (minute, k)
                           SETTINGS join_use_nulls = 1, max_memory_usage = 12000000000""")[0]
        return {"cell_diff": int(diff), "cells_bad": int(bad), "fleet_diff": int(fdiff),
                "truth_total": int(one(f"SELECT count() FROM {db}.logs FINAL")), "agg_total": int(one(f"SELECT sum(rows) FROM {p}_agg FINAL"))}


def setup2(db, variants):
    run(f"DROP DATABASE IF EXISTS {db}")
    run(f"CREATE DATABASE {db}")
    run(f"CREATE TABLE {db}.logs AS oht.logs")
    for v in variants:
        v.create()
