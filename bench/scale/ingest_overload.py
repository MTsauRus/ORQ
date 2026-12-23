"""SRV-201 유입 상한 과부하 시험 — 상한을 넘는 동시 요청을 LB로 보내 503 INGEST_BUSY와 저장 정합성을 본다.

입력은 전부 합성이다. 요청마다 source가 달라서 "200을 받은 요청은 전부 저장, 그 밖의 요청은 하나도 저장 안 됨"을
ClickHouse FINAL로 대조할 수 있다. 원문은 출력 · 결과 파일에 남기지 않는다.

    # compose 네트워크 안에서(호스트에 Python이 없을 때)
    docker run --rm --network oht-lb-scale_default -v <repo>:/repo:ro -v <out>:/out -w /repo python:3.12-slim \
      python -X utf8 -u bench/scale/ingest_overload.py --base-url http://lb:80 --clickhouse http://clickhouse:8123 \
      --label split-2 --output /out/split-2.json

메모리(역할별 힙 최대)와 LB가 어느 ingest로 보냈는지는 이 스크립트 밖에서 본다(actuator · LB access log).
"""
from __future__ import annotations

import argparse
import concurrent.futures
import datetime as dt
import gzip
import http.client
import json
import pathlib
import statistics
import sys
import threading
import time
import urllib.parse
import uuid


def iso(t: dt.datetime) -> str:
    return t.strftime("%Y-%m-%dT%H:%M:%S.") + f"{t.microsecond // 1000:03d}Z"


def build_body(run: str, device: str, index: int, lines: int, line_bytes: int) -> tuple[str, bytes]:
    source = f"/logs/{run}/{device}/SideLogger/SIDEA_ovl_{index:04d}.jsonl"
    now = dt.datetime.now(dt.timezone.utc)
    pad = "x" * max(0, line_bytes - 120)
    out = []
    for j in range(lines):
        raw = json.dumps({"time": iso(now), "lvl": "INFO", "grp": "OVERLOAD", "ev": "SRV201",
                          "data": {"req": index, "line": j, "pad": pad}}, separators=(",", ":"))
        env = {"device_id": device, "source": source, "offset": j * (line_bytes + 1),
               "collected_at": iso(now), "raw": raw}
        out.append(json.dumps(env, separators=(",", ":")))
    return source, ("\n".join(out) + "\n").encode()


def post(base: str, body: bytes, use_gzip: bool, timeout: float) -> dict:
    u = urllib.parse.urlsplit(base)
    wire = gzip.compress(body, compresslevel=6) if use_gzip else body
    headers = {"Content-Type": "application/x-ndjson", "Content-Length": str(len(wire))}
    if use_gzip:
        headers["Content-Encoding"] = "gzip"
    conn = http.client.HTTPConnection(u.hostname, u.port or 80, timeout=timeout)
    started = time.perf_counter()
    try:
        conn.request("POST", "/api/v1/logs", wire, headers)
        r = conn.getresponse()
        data = r.read()
        status, retry_after = r.status, r.getheader("Retry-After")
    except (OSError, http.client.HTTPException) as e:
        return {"status": 0, "error": type(e).__name__, "ms": (time.perf_counter() - started) * 1000,
                "wire": len(wire), "inflated": len(body)}
    finally:
        conn.close()
    try:
        payload = json.loads(data)
    except ValueError:
        payload = {}
    return {"status": status, "error": payload.get("error"), "source_lb": payload.get("source") == "lb",
            "retry_after": retry_after, "ms": (time.perf_counter() - started) * 1000,
            "wire": len(wire), "inflated": len(body)}


def ch_rows(url: str, sql: str, **params: str) -> list[dict]:
    q = {"user": "oht", "password": "oht_local_dev", "database": "oht", "default_format": "JSONEachRow"}
    q.update({f"param_{k}": v for k, v in params.items()})
    u = urllib.parse.urlsplit(url)
    conn = http.client.HTTPConnection(u.hostname, u.port or 8123, timeout=30)
    try:
        conn.request("POST", "/?" + urllib.parse.urlencode(q), sql.encode())
        r = conn.getresponse()
        body = r.read()
        if r.status != 200:
            raise RuntimeError(f"ClickHouse HTTP {r.status}")
    finally:
        conn.close()
    return [json.loads(line) for line in body.decode().splitlines() if line.strip()]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default="http://lb:80")
    ap.add_argument("--clickhouse", default="http://clickhouse:8123")
    ap.add_argument("--device", default="OHT-OVL")
    ap.add_argument("--label", required=True)
    ap.add_argument("--threads", type=int, default=32, help="동시에 보내는 요청 수")
    ap.add_argument("--requests", type=int, default=96)
    ap.add_argument("--lines", type=int, default=800, help="요청 1건의 줄 수")
    ap.add_argument("--line-bytes", type=int, default=4000, help="원문 한 줄 대략 크기")
    ap.add_argument("--gzip", action="store_true", help="gzip으로 보낸다(전송 작음 · 해제 후 큼)")
    ap.add_argument("--timeout", type=float, default=60)
    ap.add_argument("--settle", type=float, default=180, help="저장 대조를 기다리는 최대 초")
    ap.add_argument("--output", required=True)
    args = ap.parse_args()

    run = f"ovl-{args.label}-{dt.datetime.now(dt.timezone.utc):%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:6]}"
    results: list[dict] = [None] * args.requests  # type: ignore[list-item]
    # 첫 묶음(스레드 수만큼)은 본문을 다 만든 뒤 한꺼번에 출발시켜 실제로 겹치게 한다.
    first_wave = min(args.threads, args.requests)
    start_gate = threading.Barrier(first_wave)

    def worker(i: int) -> None:
        source, body = build_body(run, args.device, i, args.lines, args.line_bytes)
        if i < first_wave:
            try:
                start_gate.wait(timeout=60)
            except threading.BrokenBarrierError:
                pass
        res = post(args.base_url, body, args.gzip, args.timeout)
        res["source"] = source[len("/logs/"):]
        res["lines"] = args.lines
        results[i] = res

    began = time.time()
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.threads) as pool:
        list(pool.map(worker, range(args.requests)))
    ended = time.time()

    by_status: dict[str, int] = {}
    for r in results:
        key = f"{r['status']} {r.get('error') or ''}".strip()
        by_status[key] = by_status.get(key, 0) + 1
    accepted = [r for r in results if r["status"] == 200]
    rejected = [r for r in results if r["status"] != 200]

    # 저장 대조: 200 요청의 줄은 전부, 나머지 요청의 줄은 0건이어야 한다.
    expect = {r["source"]: r["lines"] for r in accepted}
    deadline = time.monotonic() + args.settle
    stored: dict[str, int] = {}
    while True:
        rows = ch_rows(args.clickhouse, "SELECT source, count() AS n FROM logs FINAL "
                                        "WHERE startsWith(source, {p:String}) GROUP BY source", p=run + "/")
        stored = {row["source"]: int(row["n"]) for row in rows}
        if all(stored.get(s, 0) >= n for s, n in expect.items()) or time.monotonic() > deadline:
            break
        time.sleep(1)
    missing = sum(max(0, n - stored.get(s, 0)) for s, n in expect.items())
    extra = sum(n for s, n in stored.items() if s not in expect)
    over = sum(max(0, stored.get(s, 0) - n) for s, n in expect.items())

    busy = [r for r in rejected if r["status"] == 503 and r.get("error") == "INGEST_BUSY"]
    lb_made = [r for r in results if r.get("source_lb")]
    gateway = [r for r in results if r["status"] in (502, 504) or r["status"] == 0]
    ms = [r["ms"] for r in results]
    summary = {
        "kind": "SRV-201 admission overload, synthetic, functional (not capacity)",
        "label": args.label, "run": run, "args": vars(args),
        "started_epoch": began, "ended_epoch": ended, "seconds": ended - began,
        "requests": len(results), "by_status": by_status,
        "accepted_requests": len(accepted), "busy_requests": len(busy),
        "busy_retry_after": sorted({r.get("retry_after") for r in busy} - {None}),
        "lb_generated_errors": len(lb_made), "gateway_or_connection_errors": len(gateway),
        "request_inflated_bytes": results[0]["inflated"], "request_wire_bytes": results[0]["wire"],
        "accepted_lines": sum(expect.values()), "stored_lines": sum(min(stored.get(s, 0), n) for s, n in expect.items()),
        "missing_lines": missing, "stored_from_rejected": extra, "over_stored": over,
        "response_ms": {"p50": statistics.median(ms), "max": max(ms)},
    }
    pathlib.Path(args.output).parent.mkdir(parents=True, exist_ok=True)
    pathlib.Path(args.output).write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")

    ok = (missing == 0 and extra == 0 and over == 0 and not gateway and not lb_made and busy
          and all(r.get("retry_after") == "2" for r in busy))
    print(json.dumps({k: summary[k] for k in ("label", "requests", "by_status", "accepted_lines", "stored_lines",
                                              "missing_lines", "stored_from_rejected", "gateway_or_connection_errors",
                                              "busy_retry_after", "request_wire_bytes", "request_inflated_bytes",
                                              "seconds")}, ensure_ascii=False))
    print(("PASS" if ok else "FAIL") + f" overload {args.label}: busy={len(busy)} accepted={len(accepted)} "
          f"missing={missing} stored_from_rejected={extra} gateway={len(gateway)}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
