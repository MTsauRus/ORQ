"""COL-104 destructive-to-synthetic-only test: demonstrate oldest-backlog eviction under a small cap."""

import json
import time

from scenario import AgentRun, REPO, wait


def main():
    run=AgentRun("COL-104-limit")
    run.root.mkdir(parents=True)
    config=run.root/"small-buffer.conf"
    config.write_text((REPO/"agent/fluent-bit/fluent-bit.conf").read_text(encoding="utf-8")
                      .replace("storage.total_limit_size 1G", "storage.total_limit_size 256K"), encoding="utf-8")
    run.config=config
    with run:
        run.control("503")
        relative="synthetic/OHT-0001/SideLogger/SIDEA_20261026_10.jsonl"
        for phase in range(8):
            for i in range(12):
                run.append(relative, json.dumps({"phase": phase, "i": i, "synthetic": "x"*10000}))
            time.sleep(1.5)
        metrics=run.metrics()
        run.control("ok")
        wait(lambda: bool(run.snapshot()), "remaining capped chunks recovered", timeout=120)
        time.sleep(8)
        run.snapshot()
        delivered=set(run.first_envelopes)
        missing=set(run.expected)-delivered
        assert missing, "small cap did not demonstrate eviction"
        assert delivered, "all records were lost; no surviving newer chunk to compare"
        assert min(k[2] for k in missing) < max(k[2] for k in delivered), "oldest-chunk eviction not demonstrated"
        run.report.update(cap_bytes=256_000, input_rows=len(run.expected), missing=len(missing),
                          delivered=len(delivered), metrics_during_503=metrics,
                          final_metrics=run.metrics(), purpose="expected loss under synthetic reduced buffer cap")
        print(f"PASS expected cap eviction: missing={len(missing)}, surviving={len(delivered)}", flush=True)


if __name__=="__main__":
    main()
