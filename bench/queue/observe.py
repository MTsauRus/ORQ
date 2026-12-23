"""BUF-302 큐 관측 — /actuator/health의 queue · pipeline · clickhouse 항목을 주기적으로 읽어 CSV로 남긴다.
BUF-303: 이 인스턴스가 맡은 파티션 수 · 격리 건수 · 격리 미해결 · 마지막 실패 사유(예외 종류만) 칸을 뒤에 붙였다.

lag(저장 안 된 레코드 수) · 최장 미처리 시간 · ISR 상태 · 보존 유실 · 저장 워커 상태를 시간순으로 남겨
장애 동안 쌓이고 복구 뒤 비워지는 모양을 본다. 원문은 읽지 않는다.

    python bench/queue/observe.py --api http://127.0.0.1:18080 --out bench/results/buf302/v2/observe.csv \
        [--duration 600] [--stop-file bench/results/buf302/v2/.stop] [--snapshot .../queue-final.json]

--duration 0이면 --stop-file이 생기거나 Ctrl+C까지 돈다. --snapshot은 끝날 때 health 전체(JSON)를 남긴다.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import pathlib
import sys
import time
import urllib.error
import urllib.request

COLUMNS = ["t", "utc", "queue_status", "lag", "max_partition_lag", "oldest_s", "headroom_s",
           "under_replicated", "under_min_isr", "offline", "retention_lost", "consumers",
           "pipeline_status", "records_stored", "failing_partitions", "clickhouse_status", "queue_error",
           "assigned_partitions", "records_quarantined", "quarantine_records", "quarantine_unresolved",
           "quarantine_error", "last_failure"]


def health(api: str) -> dict | None:
    try:
        with urllib.request.urlopen(f"{api}/actuator/health", timeout=10) as r:
            return json.loads(r.read())
    except urllib.error.HTTPError as e:
        # 하나라도 DOWN이면 503이지만 본문은 같은 모양이다.
        return json.loads(e.read())
    except (OSError, ValueError):
        return None


def row(t: float, h: dict | None) -> list:
    utc = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    if h is None:
        return [round(t, 1), utc, "UNREACHABLE"] + [""] * (len(COLUMNS) - 3)
    c = h.get("components", {})
    q = c.get("queue", {})
    qd = q.get("details", {})
    p = c.get("pipeline", {})
    pd = p.get("details", {})
    qq = qd.get("quarantine") or {}
    return [round(t, 1), utc, q.get("status", ""), qd.get("lag", ""), qd.get("maxPartitionLag", ""),
            qd.get("oldestUnprocessedSeconds", 0 if "lag" in qd else ""), qd.get("retentionHeadroomSeconds", ""),
            qd.get("underReplicatedPartitions", ""), qd.get("underMinIsrPartitions", ""),
            qd.get("offlinePartitions", ""), qd.get("retentionLostRecords", ""), len(qd.get("consumers", [])),
            p.get("status", ""), pd.get("recordsStored", ""), len(pd.get("failingPartitions", [])),
            c.get("clickhouse", {}).get("status", ""), qd.get("error", ""),
            len(pd.get("assignedPartitions", [])), pd.get("recordsQuarantined", ""), qq.get("records", ""),
            qq.get("unresolved", ""), qq.get("error", "") or "", pd.get("lastFailure", "")]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--api", default="http://127.0.0.1:18080")
    ap.add_argument("--interval", type=float, default=1.0)
    ap.add_argument("--duration", type=float, default=0)
    ap.add_argument("--stop-file")
    ap.add_argument("--out", required=True)
    ap.add_argument("--snapshot", help="끝날 때 health 전체를 저장할 경로")
    args = ap.parse_args()

    out = pathlib.Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    stop = pathlib.Path(args.stop_file) if args.stop_file else None
    t0 = time.monotonic()
    last = None
    with open(out, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(COLUMNS)
        try:
            while True:
                t = time.monotonic() - t0
                h = health(args.api)
                last = h or last
                w.writerow(row(t, h))
                f.flush()
                if args.duration and t >= args.duration:
                    break
                if stop is not None and stop.exists():
                    break
                time.sleep(max(0.0, args.interval - (time.monotonic() - t0 - t)))
        except KeyboardInterrupt:
            pass
    if args.snapshot and last is not None:
        pathlib.Path(args.snapshot).write_text(json.dumps(last, ensure_ascii=False, indent=2), encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
