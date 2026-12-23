"""QA-901 ClickHouse 관측기 — 저장 쪽에서 실제로 일어난 일을 읽기 전용으로 남긴다.

두 가지로 나눠 측정 자체의 부담을 줄인다.

  sample   측정 중 몇 초마다 가벼운 값만 읽는다: 활성 part 수(전체 · 파티션별 최대) · 활성 행 · 디스크,
           진행 중 병합, 서버 누적 계수(system.events: INSERT 수 · 실패 · 넣은 행 · 지연/거부된 INSERT).
           → ch_samples.csv
  collect  측정이 끝난 뒤 한 번, 구간 [from, to)의 INSERT 하나하나(system.query_log)와 part 사건(system.part_log)을
           읽는다. query_log는 서버가 몇 초마다 모아 쓰므로(기본 7.5초) --flush-wait만큼 기다린 뒤 읽는다.
           → ch_inserts.csv · ch_part_log.csv · ch_collect.json(서버 버전 · 표 구조 · part 임계값)

    python bench/throughput/ch_observe.py sample --clickhouse http://127.0.0.1:18923 --out DIR/ch_samples.csv \
        --stop-file DIR/.stop [--interval 2]
    python bench/throughput/ch_observe.py collect --clickhouse http://127.0.0.1:18923 --out-dir DIR \
        --from 2026-10-27T10:00:00Z --to 2026-10-27T10:12:00Z

모든 쿼리는 common.ch_query(readonly=2 · log_queries=0)로 보낸다. 표 원문(raw)은 읽지 않는다.
계정은 --ch-user/--ch-password 또는 환경변수 QA901_CH_USER/QA901_CH_PASSWORD.
"""

from __future__ import annotations

import argparse
import csv
import os
import pathlib
import sys
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from common import (ch_json_rows, iso, parse_ts, percentile, utc_now, write_json)  # noqa: E402

SAMPLE_COLUMNS = ["t", "utc", "active_parts", "max_parts_in_partition", "partitions", "active_rows",
                  "bytes_on_disk", "merges_running", "merges_parts", "merge_elapsed_max_s", "merge_pool_tasks",
                  "ev_insert_queries", "ev_failed_inserts", "ev_inserted_rows", "ev_delayed_inserts",
                  "ev_rejected_inserts", "error"]

INSERT_COLUMNS = ["ts", "type", "duration_ms", "written_rows", "written_bytes", "exception_code"]
PART_COLUMNS = ["ts", "event_type", "partition_id", "rows", "size_in_bytes", "duration_ms", "error"]

PART_SETTINGS = ("parts_to_delay_insert", "parts_to_throw_insert", "max_parts_in_total",
                 "max_delay_to_insert", "min_bytes_for_wide_part")

SAMPLE_SQL = """
SELECT
  (SELECT count() FROM system.parts WHERE database = {db:String} AND table = {tbl:String} AND active) AS active_parts,
  (SELECT ifNull(max(c), 0) FROM (SELECT count() AS c FROM system.parts
     WHERE database = {db:String} AND table = {tbl:String} AND active GROUP BY partition_id)) AS max_parts_in_partition,
  (SELECT uniqExact(partition_id) FROM system.parts
     WHERE database = {db:String} AND table = {tbl:String} AND active) AS partitions,
  (SELECT sum(rows) FROM system.parts WHERE database = {db:String} AND table = {tbl:String} AND active) AS active_rows,
  (SELECT sum(bytes_on_disk) FROM system.parts
     WHERE database = {db:String} AND table = {tbl:String} AND active) AS bytes_on_disk,
  (SELECT count() FROM system.merges WHERE database = {db:String} AND table = {tbl:String}) AS merges_running,
  (SELECT sum(num_parts) FROM system.merges WHERE database = {db:String} AND table = {tbl:String}) AS merges_parts,
  (SELECT ifNull(max(elapsed), 0) FROM system.merges
     WHERE database = {db:String} AND table = {tbl:String}) AS merge_elapsed_max_s,
  (SELECT sum(value) FROM system.metrics WHERE metric = 'BackgroundMergesAndMutationsPoolTask') AS merge_pool_tasks,
  (SELECT sumIf(value, event = 'InsertQuery') FROM system.events) AS ev_insert_queries,
  (SELECT sumIf(value, event = 'FailedInsertQuery') FROM system.events) AS ev_failed_inserts,
  (SELECT sumIf(value, event = 'InsertedRows') FROM system.events) AS ev_inserted_rows,
  (SELECT sumIf(value, event = 'DelayedInserts') FROM system.events) AS ev_delayed_inserts,
  (SELECT sumIf(value, event = 'RejectedInserts') FROM system.events) AS ev_rejected_inserts
"""

# INSERT 하나 = 저장 워커의 poll 묶음 하나(LogWriter.insertBatch). 관측 쿼리는 log_queries=0이라 섞이지 않는다.
INSERTS_SQL = """
SELECT toUnixTimestamp64Micro(event_time_microseconds) AS ts_us, toString(type) AS type, query_duration_ms AS duration_ms,
       written_rows, written_bytes, exception_code
FROM system.query_log
WHERE event_date >= toDate(fromUnixTimestamp64Micro({from_us:Int64})) - 1
  AND event_time_microseconds >= fromUnixTimestamp64Micro({from_us:Int64})
  AND event_time_microseconds < fromUnixTimestamp64Micro({to_us:Int64})
  AND query_kind = 'Insert' AND has(tables, {qualified:String}) AND type != 'QueryStart'
ORDER BY ts_us
"""

PART_LOG_SQL = """
SELECT toUnixTimestamp64Micro(event_time_microseconds) AS ts_us, toString(event_type) AS event_type, partition_id,
       rows, size_in_bytes, duration_ms, error
FROM system.part_log
WHERE event_date >= toDate(fromUnixTimestamp64Micro({from_us:Int64})) - 1
  AND event_time_microseconds >= fromUnixTimestamp64Micro({from_us:Int64})
  AND event_time_microseconds < fromUnixTimestamp64Micro({to_us:Int64})
  AND database = {db:String} AND table = {tbl:String}
ORDER BY ts_us
"""


def credentials(args) -> tuple[str, str]:
    return (args.ch_user or os.environ.get("QA901_CH_USER", "oht"),
            args.ch_password or os.environ.get("QA901_CH_PASSWORD", "oht_local_dev"))


def sample_once(url: str, user: str, password: str, db: str, tbl: str) -> dict:
    rows = ch_json_rows(url, user, password, SAMPLE_SQL, timeout=10, db=db, tbl=tbl)
    return rows[0] if rows else {}


def cmd_sample(args) -> int:
    user, password = credentials(args)
    out = pathlib.Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    stop = pathlib.Path(args.stop_file) if args.stop_file else None
    t0 = time.monotonic()
    with open(out, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(SAMPLE_COLUMNS)
        try:
            while True:
                t = time.monotonic() - t0
                try:
                    r = sample_once(args.clickhouse, user, password, args.database, args.table)
                    w.writerow([round(t, 1), iso(utc_now())] + [r.get(c, "") for c in SAMPLE_COLUMNS[2:-1]] + [""])
                except Exception as e:  # 관측 실패는 기록하고 계속한다(ClickHouse가 잠깐 멈춘 경우도 남긴다)
                    w.writerow([round(t, 1), iso(utc_now())] + [""] * (len(SAMPLE_COLUMNS) - 3) + [type(e).__name__])
                f.flush()
                if args.duration and t >= args.duration:
                    break
                if stop is not None and stop.exists():
                    break
                time.sleep(max(0.0, args.interval - (time.monotonic() - t0 - t)))
        except KeyboardInterrupt:
            pass
    return 0


def collect(url: str, user: str, password: str, db: str, tbl: str, start: float, end: float) -> dict:
    """구간의 INSERT · part 사건 원자료와 서버 정보. part_log가 꺼진 서버면 part_log_available=False."""
    p = {"from_us": str(int(start * 1e6)), "to_us": str(int(end * 1e6))}
    inserts = ch_json_rows(url, user, password, INSERTS_SQL, timeout=60, qualified=f"{db}.{tbl}", **p)
    has_part_log = ch_json_rows(url, user, password, "EXISTS TABLE system.part_log", timeout=10)
    part_log_available = bool(has_part_log and int(list(has_part_log[0].values())[0]) == 1)
    parts = ch_json_rows(url, user, password, PART_LOG_SQL, timeout=60, db=db, tbl=tbl, **p) \
        if part_log_available else []
    names = ", ".join(f"'{n}'" for n in PART_SETTINGS)
    settings = {r["name"]: r["value"] for r in ch_json_rows(
        url, user, password, f"SELECT name, value FROM system.merge_tree_settings WHERE name IN ({names})", timeout=10)}
    table = ch_json_rows(url, user, password,
                         "SELECT engine, partition_key, sorting_key FROM system.tables "
                         "WHERE database = {db:String} AND name = {tbl:String}", timeout=10, db=db, tbl=tbl)
    version = ch_json_rows(url, user, password, "SELECT version() AS v", timeout=10)
    return {"inserts": inserts, "part_log": parts, "part_log_available": part_log_available,
            "merge_tree_settings": settings, "table": table[0] if table else None,
            "server_version": version[0]["v"] if version else None}


def write_rows(path: pathlib.Path, columns: list[str], rows: list[dict], ts_key: str = "ts_us") -> None:
    with open(path, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(columns)
        for r in rows:
            w.writerow([iso(int(r[ts_key]) / 1e6)] + [r.get(c, "") for c in columns[1:]])


def cmd_collect(args) -> int:
    user, password = credentials(args)
    start, end = parse_ts(args.from_), parse_ts(args.to)
    if end <= start:
        print("[ch_observe] --to must be after --from", file=sys.stderr)
        return 2
    if args.flush_wait > 0:
        time.sleep(args.flush_wait)
    data = collect(args.clickhouse, user, password, args.database, args.table, start, end)
    out = pathlib.Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    write_rows(out / "ch_inserts.csv", INSERT_COLUMNS, data["inserts"])
    write_rows(out / "ch_part_log.csv", PART_COLUMNS, data["part_log"])
    meta = {k: v for k, v in data.items() if k not in ("inserts", "part_log")}
    meta.update({"from": iso(start), "to": iso(end), "inserts": len(data["inserts"]),
                 "part_log_events": len(data["part_log"]), "flush_wait_s": args.flush_wait,
                 "note": "query_log · part_log는 서버가 주기적으로 모아 쓴다. 구간 끝 직후 행이 늦게 보일 수 있다"})
    write_json(out / "ch_collect.json", meta)
    print(f"[ch_observe] inserts={len(data['inserts'])} part_log={len(data['part_log'])} "
          f"part_log_available={data['part_log_available']}", flush=True)
    return 0


# ---- 판정기 · 시험이 쓰는 요약 계산 (원자료 CSV → 숫자) ----------------------------------------

def summarize_inserts(rows: list[dict], start: float, end: float) -> dict:
    """ch_inserts.csv 행(ts는 epoch) 중 [start, end)의 INSERT 처리량 · 묶음 크기 · 지연 · 실패."""
    win = [r for r in rows if start <= r["ts"] < end]
    ok = [r for r in win if r["type"] == "QueryFinish"]
    failed = [r for r in win if r["type"] != "QueryFinish"]
    seconds = max(end - start, 1e-9)
    sizes = [int(r["written_rows"]) for r in ok]
    lat = [float(r["duration_ms"]) for r in ok]
    per_second: dict[int, int] = {}
    for r in ok:
        per_second[int(r["ts"])] = per_second.get(int(r["ts"]), 0) + int(r["written_rows"])
    secs = range(int(start), int(end))
    series = [per_second.get(s, 0) for s in secs]
    return {
        "inserts": len(ok), "failed_inserts": len(failed), "inserts_per_s": len(ok) / seconds,
        "rows": sum(sizes), "rows_per_s": sum(sizes) / seconds,
        "rows_per_s_p5": percentile(series, 0.05) if series else None,
        "batch_rows": {"min": min(sizes, default=None), "p50": percentile(sizes, 0.5), "p95": percentile(sizes, 0.95),
                       "max": max(sizes, default=None), "mean": (sum(sizes) / len(sizes)) if sizes else None},
        "latency_ms": {"p50": percentile(lat, 0.5), "p95": percentile(lat, 0.95), "max": max(lat, default=None)},
        "batch_histogram": histogram(sizes, [1, 10, 50, 100, 250, 500, 1000, 5000, 20000]),
    }


def histogram(values: list[int], edges: list[int]) -> dict[str, int]:
    """'≤10' 같은 상한 구간별 개수. 마지막은 '>마지막 경계'."""
    out = {f"<={e}": 0 for e in edges}
    out[f">{edges[-1]}"] = 0
    for v in values:
        for e in edges:
            if v <= e:
                out[f"<={e}"] += 1
                break
        else:
            out[f">{edges[-1]}"] += 1
    return out


def summarize_part_log(rows: list[dict], start: float, end: float) -> dict:
    win = [r for r in rows if start <= r["ts"] < end]
    seconds = max(end - start, 1e-9)
    new = [r for r in win if r["event_type"] == "NewPart"]
    merges = [r for r in win if r["event_type"] == "MergeParts"]
    new_rows = [int(r["rows"]) for r in new]
    merge_ms = [float(r["duration_ms"]) for r in merges]
    return {"new_parts": len(new), "new_parts_per_s": len(new) / seconds, "merges": len(merges),
            "merges_per_s": len(merges) / seconds, "new_part_rows_p50": percentile(new_rows, 0.5),
            "merge_duration_ms_p95": percentile(merge_ms, 0.95),
            "errors": sum(1 for r in win if str(r.get("error", "0")) not in ("", "0"))}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("sample", "collect"):
        p = sub.add_parser(name)
        p.add_argument("--clickhouse", default="http://127.0.0.1:18923")
        p.add_argument("--ch-user")
        p.add_argument("--ch-password")
        p.add_argument("--database", default="oht")
        p.add_argument("--table", default="logs")
    s = sub.choices["sample"]
    s.add_argument("--out", required=True)
    s.add_argument("--interval", type=float, default=2.0)
    s.add_argument("--duration", type=float, default=0)
    s.add_argument("--stop-file")
    s.set_defaults(fn=cmd_sample)
    c = sub.choices["collect"]
    c.add_argument("--out-dir", required=True)
    c.add_argument("--from", dest="from_", required=True, help="UTC ISO 시각(포함)")
    c.add_argument("--to", required=True, help="UTC ISO 시각(제외)")
    c.add_argument("--flush-wait", type=float, default=10.0, help="query_log 기록을 기다리는 초(기본 flush 7.5초보다 길게)")
    c.set_defaults(fn=cmd_collect)
    args = ap.parse_args(argv)
    return args.fn(args)


if __name__ == "__main__":
    sys.exit(main())
