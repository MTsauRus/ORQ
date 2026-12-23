"""OPS-809 원천 대조 — run 폴더의 파일을 직접 읽어 ClickHouse FINAL 결과와 (source, offset, raw)로 맞춘다.

발생기 내부 통계가 아니라 파일 byte를 기준으로 센다. count()만 비교하면 누락과 중복이 상쇄될 수 있어
identity와 원문까지 대조한다. 출력은 건수 · 지연 요약뿐이다(원문을 찍지 않는다).

    python bench/prototype/compare_run.py --run <고유실행명> [--wait 120]

run 폴더는 data/scratch/OPS-809/runs/<run>/ 이고 에이전트 mount 기준 source는 <run>/<장비>/... 이다.
"""

from __future__ import annotations

import argparse
import json
import pathlib
import statistics
import sys
import time
import urllib.parse
import urllib.request


def ch_rows(url: str, user: str, password: str, sql: str, **params: str) -> list[dict]:
    q = {"user": user, "password": password, "database": "oht", "default_format": "JSONEachRow"}
    q.update({f"param_{k}": v for k, v in params.items()})
    req = urllib.request.Request(f"{url}/?{urllib.parse.urlencode(q)}", data=sql.encode(), method="POST")
    with urllib.request.urlopen(req, timeout=60) as r:
        return [json.loads(line) for line in r.read().decode().splitlines() if line.strip()]


def read_source(root: pathlib.Path, run: str) -> dict[tuple[str, int], str]:
    """완성된 줄(LF로 끝난 줄)만 센다. 마지막 줄이 아직 쓰이는 중이면 제외한다."""
    out: dict[tuple[str, int], str] = {}
    base = root / run
    for f in sorted(base.rglob("*.jsonl")):
        rel = run + "/" + f.relative_to(base).as_posix()
        data = f.read_bytes()
        pos = 0
        while True:
            end = data.find(b"\n", pos)
            if end < 0:
                break
            line = data[pos:end]
            if line.endswith(b"\r"):
                line = line[:-1]
            if line.strip():
                out[(rel, pos)] = line.decode("utf-8")
            pos = end + 1
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--run", required=True)
    ap.add_argument("--runs-root", default="data/scratch/OPS-809/runs")
    ap.add_argument("--device", default="OHT-0001")
    ap.add_argument("--clickhouse", default="http://127.0.0.1:18123")
    ap.add_argument("--ch-user", default="oht")
    ap.add_argument("--ch-password", default="oht_local_dev")
    ap.add_argument("--wait", type=float, default=120, help="논리 건수가 원천 줄 수에 닿을 때까지 기다리는 최대 초")
    a = ap.parse_args()

    expected = read_source(pathlib.Path(a.runs_root), a.run)
    prefix = a.run + "/"

    def logical() -> int:
        return int(ch_rows(a.clickhouse, a.ch_user, a.ch_password,
                           "SELECT count() AS n FROM logs FINAL WHERE device_id={d:String} AND startsWith(source,{p:String})",
                           d=a.device, p=prefix)[0]["n"])

    started = time.monotonic()
    while logical() < len(expected) and time.monotonic() - started < a.wait:
        time.sleep(1)
    drain_s = time.monotonic() - started

    rows = ch_rows(a.clickhouse, a.ch_user, a.ch_password,
                   "SELECT source, toString(`offset`) AS offset, raw, parse_status, log_type, "
                   "toFloat64(stored_at - collected_at) AS lag_s "
                   "FROM logs FINAL WHERE device_id={d:String} AND startsWith(source,{p:String})",
                   d=a.device, p=prefix)
    physical = int(ch_rows(a.clickhouse, a.ch_user, a.ch_password,
                           "SELECT count() AS n FROM logs WHERE device_id={d:String} AND startsWith(source,{p:String})",
                           d=a.device, p=prefix)[0]["n"])
    stored = {(r["source"], int(r["offset"])): r for r in rows}
    missing = [k for k in expected if k not in stored]
    extra = [k for k in stored if k not in expected]
    mismatch = [k for k in expected if k in stored and stored[k]["raw"] != expected[k]]
    invalid = sum(1 for r in stored.values() if r["parse_status"] != "VALID")
    files = len({k[0] for k in expected})
    types = sorted({r["log_type"] for r in stored.values()})
    lags = sorted(float(r["lag_s"]) for r in stored.values())

    print(f"run={a.run} files={files} source_lines={len(expected)} logical={len(stored)} physical={physical}")
    print(f"missing={len(missing)} extra={len(extra)} raw_mismatch={len(mismatch)} invalid={invalid} "
          f"wait_s={drain_s:.1f} log_types={','.join(types)}")
    if lags:
        p95 = lags[max(0, int(len(lags) * 0.95) - 1)]
        print(f"collected->stored seconds p50={statistics.median(lags):.3f} p95={p95:.3f} max={lags[-1]:.3f}")
    ok = not missing and not extra and not mismatch
    print("RESULT " + ("PASS" if ok else "FAIL"))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
