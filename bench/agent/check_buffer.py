"""COL-104: 60 seconds HTTP 503, disk-backed backlog, network loss, and recovery."""

import argparse
import json
import time

from scenario import AgentRun, docker, wait


def disk_bytes(root):
    return sum(p.stat().st_size for p in root.rglob("*") if p.is_file())


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--outage-seconds", type=int, default=60)
    ap.add_argument("--retry-after", type=int, default=None,
                    help="send Retry-After seconds with each 503, like the ingest server (2 or 5)")
    args = ap.parse_args()
    if not 1 <= args.outage_seconds <= 600:
        ap.error("outage must be between 1 and 600 seconds")
    with AgentRun("COL-104") as run:
        relative = "synthetic/OHT-0001/SideLogger/SIDEA_20261026_10.jsonl"
        run.append(relative, '{"synthetic":"before outage"}')
        run.verify("baseline delivered")
        run.control("503", args.retry_after)
        start = time.monotonic()
        samples = []
        for second in range(args.outage_seconds):
            run.append(relative, json.dumps({"synthetic": True, "during_503": second, "msg": "한글"*20}, ensure_ascii=False))
            if second % 10 == 0:
                samples.append({"second": second, "buffer_bytes": disk_bytes(run.root/"buffer"),
                                "db_bytes": disk_bytes(run.root/"db"), "metrics": run.metrics()})
                print(f"OBSERVE HTTP 503 outage: {second}/{args.outage_seconds}s", flush=True)
            time.sleep(max(0, start+second+1-time.monotonic()))
        outage = time.monotonic()-start
        assert len(run.snapshot()) == 1, "sink accepted records while returning 503"
        samples.append({"second": outage, "buffer_bytes": disk_bytes(run.root/"buffer"),
                        "db_bytes": disk_bytes(run.root/"db"), "metrics": run.metrics()})
        assert samples[-1]["buffer_bytes"] > 0, "no persisted chunks during outage"
        assert any(r["mode"]=="503" for r in run.requests()), "no HTTP 503 actually observed"
        run.control("ok")
        run.verify("all records recovered after HTTP 503", timeout=180)
        accepted = dict(run.first_envelopes)
        for request in run.requests():
            for row in request["rows"]:
                key=(row["device_id"], row["source"], row["offset"])
                assert accepted[key] == row, "failed request envelope changed during retry"

        docker("network", "disconnect", run.prefix, run.sink)
        try:
            for i in range(9):
                run.append(relative, json.dumps({"synthetic": True, "network_cut": i}))
            time.sleep(10)
            assert len(run.snapshot()) == args.outage_seconds+1
            assert disk_bytes(run.root/"buffer") > 0
        finally:
            docker("network", "connect", "--alias", "capture", run.prefix, run.sink)
        run.verify("network reconnect recovered all nine records", timeout=120)
        run.report.update(outage_seconds=round(outage,3), retry_after=args.retry_after,
                          requests_during_503=sum(r["mode"] == "503" for r in run.requests()), samples=samples,
                          final_metrics=run.metrics(), logical_missing=0, raw_mismatch=0,
                          configured_output_limit_bytes=1_000_000_000,
                          note="capacity is not a no-loss guarantee; source retention and free disk also matter")


if __name__ == "__main__":
    main()
