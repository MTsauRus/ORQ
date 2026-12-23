"""QA-901 Kafka 유입 · 소비 표본 — 저장 역할 health의 파티션별 위치를 합쳐 시간순으로 남긴다.

bench/queue/observe.py는 lag · 최장 미처리 시간 · 저장 워커 상태를 남기지만 파티션 끝(end)과 commit 위치는 남기지 않는다.
이 도구는 그 두 합계만 더 남겨 **Kafka에 들어온 속도(end 증가)와 저장 워커가 끝낸 속도(commit 증가)**를 따로 계산하게 한다.
값은 저장 역할의 QueueMonitor 표본(oht.pipeline.monitor-interval, QA-901 구성은 1초)이라 그 주기만큼 늦을 수 있다.

    python bench/throughput/kafka_offsets.py --api http://127.0.0.1:18981 --out DIR/offsets.csv --stop-file DIR/.stop
"""

from __future__ import annotations

import argparse
import csv
import pathlib
import sys
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from common import http_json, iso, utc_now  # noqa: E402

COLUMNS = ["t", "utc", "partitions", "end_sum", "committed_sum", "start_sum", "uncommitted_partitions", "lag",
           "oldest_s", "consumers", "queue_status", "error"]


def row_from_health(t: float, h: dict | None) -> list:
    utc = iso(utc_now())
    if h is None:
        return [round(t, 1), utc] + [""] * (len(COLUMNS) - 3) + ["UNREACHABLE"]
    q = h.get("components", {}).get("queue", {})
    d = q.get("details", {})
    states = d.get("partitionStates") or []
    if not states:
        return [round(t, 1), utc] + [""] * (len(COLUMNS) - 4) + [q.get("status", ""), d.get("error", "no partitionStates")]
    end = sum(int(s.get("end", 0)) for s in states)
    start = sum(int(s.get("start", 0)) for s in states)
    # commit이 없는 파티션은 아직 아무것도 끝내지 않았다 = 시작 위치까지 끝낸 것으로 본다(lag 계산과 같은 규칙).
    committed = sum(int(s["committed"]) if s.get("committed") is not None else int(s.get("start", 0)) for s in states)
    uncommitted = sum(1 for s in states if s.get("committed") is None)
    return [round(t, 1), utc, len(states), end, committed, start, uncommitted, d.get("lag", ""),
            d.get("oldestUnprocessedSeconds", 0 if "lag" in d else ""), len(d.get("consumers", [])),
            q.get("status", ""), d.get("error", "")]


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--api", default="http://127.0.0.1:18981", help="저장 역할(store) actuator 주소")
    ap.add_argument("--interval", type=float, default=1.0)
    ap.add_argument("--duration", type=float, default=0)
    ap.add_argument("--stop-file")
    ap.add_argument("--out", required=True)
    args = ap.parse_args(argv)

    out = pathlib.Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    stop = pathlib.Path(args.stop_file) if args.stop_file else None
    t0 = time.monotonic()
    with open(out, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(COLUMNS)
        try:
            while True:
                t = time.monotonic() - t0
                w.writerow(row_from_health(t, http_json(f"{args.api.rstrip('/')}/actuator/health", timeout=5)))
                f.flush()
                if args.duration and t >= args.duration:
                    break
                if stop is not None and stop.exists():
                    break
                time.sleep(max(0.0, args.interval - (time.monotonic() - t0 - t)))
        except KeyboardInterrupt:
            pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
