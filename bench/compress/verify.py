"""BUF-301 원문 대조 · 지연 — 실행 폴더의 파일을 직접 읽어 ClickHouse FINAL의 (source, offset, raw)와 맞춘다.

bench/prototype/compare_run.py와 같은 방식(파일 byte 기준, 완성된 줄만)이고, 원문은 MD5로만 비교한다.
지연은 ClickHouse 열로 잰다: 읽은 시각(collected_at, 에이전트) → 받은 시각(received_at, 수신 서버 요청 시작) → 저장 시각.
출력은 건수 · 지연 요약 JSON뿐이다(원문 · 경로를 찍지 않는다).

    python bench/compress/verify.py --runs-root /runs --run s1-gzip --device OHT-0001 \
        --clickhouse http://clickhouse:8123 --wait 300 --out /results/s1-gzip/verify.json [--allow-missing]

--allow-missing은 일부러 유실을 만드는 시험(R2)에서 누락이 있어도 종료 코드를 0으로 둔다. 판정은 호출한 쪽이 한다.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import pathlib
import sys
import time
import urllib.parse
import urllib.request


def ch_rows(url: str, user: str, password: str, sql: str, **params: str) -> list[dict]:
    q = {"user": user, "password": password, "database": "oht", "default_format": "JSONEachRow"}
    q.update({f"param_{k}": v for k, v in params.items()})
    req = urllib.request.Request(f"{url}/?{urllib.parse.urlencode(q)}", data=sql.encode(), method="POST")
    with urllib.request.urlopen(req, timeout=120) as r:
        return [json.loads(line) for line in r.read().decode().splitlines() if line.strip()]


def read_source(root: pathlib.Path, run: str, device: str) -> dict[tuple[str, int], str]:
    """(source, offset) → 원문 MD5. LF로 끝난 줄만 센다(쓰는 중인 마지막 줄 제외)."""
    out: dict[tuple[str, int], str] = {}
    base = root / run / device
    for f in sorted(base.rglob("*.jsonl")):
        rel = run + "/" + f.relative_to(root / run).as_posix()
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
                out[(rel, pos)] = hashlib.md5(line).hexdigest()
            pos = end + 1
    return out


def pct(sorted_vals: list[float], p: float) -> float | None:
    if not sorted_vals:
        return None
    return sorted_vals[min(len(sorted_vals) - 1, max(0, int(round(p * len(sorted_vals))) - 1))]


def summary(vals: list[float]) -> dict:
    v = sorted(vals)
    if not v:
        return {}
    return {"n": len(v), "p50": pct(v, 0.50), "p95": pct(v, 0.95), "p99": pct(v, 0.99), "max": v[-1],
            "mean": sum(v) / len(v)}


def verify_device(a: argparse.Namespace, device: str) -> dict:
    expected = read_source(pathlib.Path(a.runs_root), a.run, device)
    prefix = a.run + "/"

    def logical() -> int:
        return int(ch_rows(a.clickhouse, a.ch_user, a.ch_password,
                           "SELECT count() AS n FROM logs FINAL WHERE device_id={d:String} AND startsWith(source,{p:String})",
                           d=device, p=prefix)[0]["n"])

    started = time.monotonic()
    last, stable_since = -1, time.monotonic()
    while True:
        n = logical()
        if n >= len(expected):
            break
        if n != last:
            last, stable_since = n, time.monotonic()
        # 기대 건수에 못 미친 채 오래 멈춰 있으면(유실 시험) 기다리지 않는다.
        if time.monotonic() - started > a.wait or (a.allow_missing and time.monotonic() - stable_since > a.settle):
            break
        time.sleep(1)
    wait_s = time.monotonic() - started

    rows = ch_rows(a.clickhouse, a.ch_user, a.ch_password,
                   "SELECT source, toString(`offset`) AS offset, lower(hex(MD5(raw))) AS h, parse_status, "
                   "toFloat64(collected_at) AS c, toFloat64(received_at) AS r, toFloat64(stored_at) AS s "
                   "FROM logs FINAL WHERE device_id={d:String} AND startsWith(source,{p:String})",
                   d=device, p=prefix)
    physical = int(ch_rows(a.clickhouse, a.ch_user, a.ch_password,
                           "SELECT count() AS n FROM logs WHERE device_id={d:String} AND startsWith(source,{p:String})",
                           d=device, p=prefix)[0]["n"])
    stored = {(r["source"], int(r["offset"])): r for r in rows}
    missing = [k for k in expected if k not in stored]
    extra = [k for k in stored if k not in expected]
    mismatch = [k for k in expected if k in stored and stored[k]["h"] != expected[k]]
    invalid = sum(1 for r in stored.values() if r["parse_status"] != "VALID")
    recv_lag = [r["r"] - r["c"] for r in stored.values()]
    store_lag = [r["s"] - r["r"] for r in stored.values()]
    requests = len({r["r"] for r in stored.values()})
    out = {
        "device": device,
        "files": len({k[0] for k in expected}),
        "source_lines": len(expected),
        "logical": len(stored),
        "physical": physical,
        "missing": len(missing),
        "extra": len(extra),
        "raw_mismatch": len(mismatch),
        "invalid": invalid,
        "wait_s": round(wait_s, 1),
        # 같은 요청의 줄은 같은 received_at을 갖는다(요청 시작 시각 한 번). 요청 수 근사치.
        "distinct_received_at": requests,
        "collected_to_received_s": summary(recv_lag),
        "received_to_stored_s": summary(store_lag),
        "first_collected_at": min((r["c"] for r in stored.values()), default=None),
        "last_received_at": max((r["r"] for r in stored.values()), default=None),
        "pass": not missing and not extra and not mismatch,
    }
    if a.agent_started_at and out["last_received_at"]:
        out["drain_s"] = round(out["last_received_at"] - a.agent_started_at, 3)
    return out


def inserted_rows_since(a: argparse.Namespace, since: float) -> int | None:
    """since 이후 oht.logs에 INSERT된 행 수 합(병합 전 물리 행). 한 번에 실행 하나만 돌 때만 그 실행의 값이다."""
    try:
        try:
            ch_rows(a.clickhouse, a.ch_user, a.ch_password, "SYSTEM FLUSH LOGS")
        except OSError:
            pass  # 권한이 없으면 query_log 기록 주기(기본 7.5초)만큼 늦을 수 있다
        r = ch_rows(a.clickhouse, a.ch_user, a.ch_password,
                    "SELECT sum(written_rows) AS n FROM system.query_log WHERE type = 'QueryFinish' "
                    "AND query_kind = 'Insert' AND has(tables, 'oht.logs') AND event_time_microseconds >= "
                    "fromUnixTimestamp64Micro(toInt64({s:Float64} * 1000000))", s=repr(since))
        return int(r[0]["n"])
    except (OSError, KeyError, ValueError, IndexError):
        return None


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--run", required=True)
    ap.add_argument("--runs-root", default="data/scratch/BUF-301/runs")
    ap.add_argument("--device", action="append", required=True)
    ap.add_argument("--clickhouse", default="http://127.0.0.1:18423")
    ap.add_argument("--ch-user", default="oht")
    ap.add_argument("--ch-password", default="oht_local_dev")
    ap.add_argument("--wait", type=float, default=300, help="논리 건수가 원천 줄 수에 닿을 때까지 기다리는 최대 초")
    ap.add_argument("--settle", type=float, default=20, help="--allow-missing일 때 건수가 이 초 동안 그대로면 멈춘다")
    ap.add_argument("--agent-started-at", type=float, help="에이전트 시작 epoch 초. 주면 drain_s(시작 → 마지막 수신)를 계산")
    ap.add_argument("--allow-missing", action="store_true")
    ap.add_argument("--out")
    a = ap.parse_args()

    result = {"run": a.run, "devices": [verify_device(a, d) for d in a.device]}
    result["pass"] = all(d["pass"] for d in result["devices"])
    if a.agent_started_at:
        time.sleep(8)  # query_log 기록 주기
        ins = inserted_rows_since(a, a.agent_started_at)
        lines = sum(d["source_lines"] for d in result["devices"])
        result["inserted_rows_since_agent_start"] = ins
        # 물리 중복(병합 전) = INSERT된 행 − 원천 줄. 다른 실행이 같은 시간에 쓰지 않았을 때만 의미가 있다.
        result["physical_duplicates"] = ins - lines if ins is not None else None
    text = json.dumps(result, ensure_ascii=False, indent=2)
    if a.out:
        pathlib.Path(a.out).parent.mkdir(parents=True, exist_ok=True)
        pathlib.Path(a.out).write_text(text + "\n", encoding="utf-8")
    for d in result["devices"]:
        lag = d["collected_to_received_s"]
        print(f"run={a.run} device={d['device']} source_lines={d['source_lines']} logical={d['logical']} "
              f"physical={d['physical']} missing={d['missing']} extra={d['extra']} raw_mismatch={d['raw_mismatch']} "
              f"recv_lag_p50={lag.get('p50')} p95={lag.get('p95')} -> {'PASS' if d['pass'] else 'FAIL'}")
    return 0 if result["pass"] or a.allow_missing else 1


if __name__ == "__main__":
    sys.exit(main())
