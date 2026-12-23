"""BUF-301 결과 요약 — scenario.sh가 남긴 실행 폴더(숫자만)를 읽어 실행별 지표 JSON과 비교 표(Markdown)를 만든다.

    python bench/compress/summarize.py bench/results/buf301 --out bench/results/buf301/summary.json \
        --markdown bench/results/buf301/summary.md

실행 폴더 하나 = meta.json · verify.json · agent-end.json · snap-start/ · snap-end/.
서버 · Kafka 값은 snap-end − snap-start 차이다(실행 중 backend를 다시 띄우는 r3 · r4는 차이를 계산하지 않는다).
에이전트 값은 실행마다 새로 띄운 컨테이너의 누적값이라 그대로 쓴다.
"""

from __future__ import annotations

import argparse
import json
import pathlib

MiB = 1024 * 1024


def load(p: pathlib.Path) -> dict | list | None:
    try:
        text = p.read_text(encoding="utf-8").strip()
        return json.loads(text) if text else None
    except (OSError, ValueError):
        return None


def metric(snap: pathlib.Path, name: str, stat: str) -> float:
    m = load(snap / f"metric-{name}.json")
    if not isinstance(m, dict):
        return 0.0
    for x in m.get("measurements", []):
        if x.get("statistic") == stat:
            return float(x["value"])
    return 0.0


def backend_cpu_ticks(snap: pathlib.Path) -> int | None:
    try:
        raw = (snap / "backend-stat.txt").read_text()
        f = raw[raw.rindex(")") + 2:].split()
        return int(f[11]) + int(f[12])
    except (OSError, ValueError, IndexError):
        return None


def kafka_bytes(snap: pathlib.Path) -> int | None:
    d = load(snap / "kafka-log-dirs.json")
    if not isinstance(d, dict):
        return None
    return sum(p["size"] for b in d.get("brokers", []) for ld in b.get("logDirs", []) for p in ld.get("partitions", []))


def agent(p: pathlib.Path) -> dict:
    a = load(p)
    if not isinstance(a, dict):
        return {}
    proc, net, fb = a.get("proc", {}), a.get("net", {}), a.get("fluentbit", {})
    lat_n = fb.get("output_latency_seconds_count", 0)
    return {
        "cpu_s": (proc.get("utime", 0) + proc.get("stime", 0)) / proc.get("clk_tck", 100),
        "rss_peak_mib": round(proc.get("vmhwm", 0) / MiB, 1),
        "net_tx_bytes": net.get("tx_bytes"),
        "net_rx_bytes": net.get("rx_bytes"),
        "net_tx_packets": net.get("tx_packets"),
        "records": fb.get("output_proc_records_total"),
        "msgpack_bytes": fb.get("output_proc_bytes_total"),
        "chunks_delivered": lat_n,
        "latency_mean_s": round(fb.get("output_latency_seconds_sum", 0) / lat_n, 3) if lat_n else None,
        "latency_buckets": fb.get("latency_buckets"),
        "retries": fb.get("output_retries_total"),
        "retried_records": fb.get("output_retried_records_total"),
        "dropped_records": fb.get("output_dropped_records_total"),
        "errors": fb.get("output_errors_total"),
        "fs_chunks": fb.get("storage_fs_chunks"),
    }


def server(run: pathlib.Path) -> dict:
    s, e = run / "snap-start", run / "snap-end"
    if not s.is_dir() or not e.is_dir():
        return {}
    d = lambda name, stat: metric(e, name, stat) - metric(s, name, stat)  # noqa: E731
    out: dict = {"by_encoding": {}}
    for enc in ("gzip", "identity"):
        req = d(f"oht.ingest.body.bytes_tag_encoding_{enc}", "COUNT")
        if req <= 0:
            continue
        wire = d(f"oht.ingest.body.bytes_tag_encoding_{enc}", "TOTAL")
        inflated = d(f"oht.ingest.inflated.bytes_tag_encoding_{enc}", "TOTAL")
        out["by_encoding"][enc] = {
            "requests": int(req), "wire_bytes": int(wire), "inflated_bytes": int(inflated),
            "wire_per_request": round(wire / req, 1), "inflated_per_request": round(inflated / req, 1),
            "ratio": round(inflated / wire, 3) if wire else None,
            "wire_max": metric(e, f"oht.ingest.body.bytes_tag_encoding_{enc}", "MAX"),
            "inflated_max": metric(e, f"oht.ingest.inflated.bytes_tag_encoding_{enc}", "MAX"),
        }
    n = d("http.server.requests_tag_uri__api_v1_logs", "COUNT")
    t = d("http.server.requests_tag_uri__api_v1_logs", "TOTAL_TIME")
    out["http_requests"] = int(n)
    out["http_mean_ms"] = round(t / n * 1000, 2) if n else None
    out["http_max_ms_window"] = round(metric(e, "http.server.requests_tag_uri__api_v1_logs", "MAX") * 1000, 1)
    ts, te = backend_cpu_ticks(s), backend_cpu_ticks(e)
    out["backend_cpu_s"] = (te - ts) / 100 if ts is not None and te is not None and te >= ts else None
    cs, ce = metric(s, "process.cpu.time", "COUNT"), metric(e, "process.cpu.time", "COUNT")
    out["backend_process_cpu_s"] = round((ce - cs) / 1e9, 2) if ce >= cs else None
    ks, ke = kafka_bytes(s), kafka_bytes(e)
    out["kafka_bytes"] = ke - ks if ks is not None and ke is not None else None
    return out


def summarize(run: pathlib.Path) -> dict | None:
    meta = load(run / "meta.json")
    if not isinstance(meta, dict):
        return None
    ver = load(run / "verify.json") or {}
    devs = ver.get("devices", [])
    lines = sum(x["source_lines"] for x in devs)
    out: dict = {"name": run.name, "meta": meta, "lines": lines, "verify": ver}
    for f in sorted(run.glob("agent-*.json")):
        out[f.stem.replace("-", "_")] = agent(f)
    srv = server(run)
    if meta.get("scenario") in ("r3", "r4"):
        srv = {}  # backend를 다시 띄워 누적값이 끊긴다
    out["server"] = srv
    a = out.get("agent_end", {})
    if lines:
        if a.get("cpu_s") is not None:
            out["agent_cpu_ms_per_1k_lines"] = round(a["cpu_s"] * 1000 / lines * 1000, 2)
        if a.get("net_tx_bytes"):
            out["net_tx_bytes_per_line"] = round(a["net_tx_bytes"] / lines, 2)
        enc = srv.get("by_encoding", {})
        wire = sum(v["wire_bytes"] for v in enc.values())
        if wire:
            out["wire_bytes_per_line"] = round(wire / lines, 2)
            out["inflated_bytes_per_line"] = round(sum(v["inflated_bytes"] for v in enc.values()) / lines, 2)
        if srv.get("backend_process_cpu_s") is not None:
            out["backend_cpu_ms_per_1k_lines"] = round(srv["backend_process_cpu_s"] * 1000 / lines * 1000, 2)
        if srv.get("kafka_bytes"):
            out["kafka_bytes_per_line"] = round(srv["kafka_bytes"] / lines, 2)
    if devs and devs[0].get("drain_s") and meta.get("scenario") == "backlog":
        out["lines_per_s"] = round(lines / devs[0]["drain_s"], 1)
    if meta.get("minutes") and meta.get("scenario") == "live" and srv.get("by_encoding"):
        sec = float(meta["minutes"]) * 60
        wire = sum(v["wire_bytes"] for v in srv["by_encoding"].values())
        out["wire_bytes_per_s"] = round(wire / sec, 1)
        if a.get("net_tx_bytes"):
            out["net_tx_bytes_per_s"] = round(a["net_tx_bytes"] / sec, 1)
    return out


def fmt(v, digits=1) -> str:
    if v is None:
        return "—"
    if isinstance(v, float):
        return f"{v:,.{digits}f}"
    if isinstance(v, int):
        return f"{v:,}"
    return str(v)


def markdown(rows: list[dict]) -> str:
    head = ("| 실행 | 방식 | 줄 | 요청 | 전송 B/줄 | 해제 후 B/줄 | 압축비 | 네트워크 송신 B/줄 | 에이전트 CPU ms/1천 줄 "
            "| 서버 CPU ms/1천 줄 | 서버 처리 평균 ms | 읽음→수신 p50 · p95 s | Kafka B/줄 | 원문 대조 |")
    sep = "|" + "---|" * 14
    out = [head, sep]
    for r in rows:
        srv = r.get("server", {})
        enc = srv.get("by_encoding", {})
        reqs = sum(v["requests"] for v in enc.values())
        ratio = None
        if enc:
            w = sum(v["wire_bytes"] for v in enc.values())
            i = sum(v["inflated_bytes"] for v in enc.values())
            ratio = i / w if w else None
        devs = r.get("verify", {}).get("devices", [])
        lag = devs[0].get("collected_to_received_s", {}) if devs else {}
        ok = all(d.get("pass") for d in devs) if devs else None
        mode = r["meta"].get("mode", r["meta"].get("devices", ""))
        out.append("| " + " | ".join([
            r["name"], mode, fmt(r["lines"]), fmt(reqs or None), fmt(r.get("wire_bytes_per_line")),
            fmt(r.get("inflated_bytes_per_line")), fmt(ratio, 2), fmt(r.get("net_tx_bytes_per_line")),
            fmt(r.get("agent_cpu_ms_per_1k_lines"), 2), fmt(r.get("backend_cpu_ms_per_1k_lines"), 1),
            fmt(srv.get("http_mean_ms"), 2),
            f"{fmt(lag.get('p50'), 3)} · {fmt(lag.get('p95'), 3)}" if lag else "—",
            fmt(r.get("kafka_bytes_per_line")), "통과" if ok else ("—" if ok is None else "누락 있음"),
        ]) + " |")
    return "\n".join(out) + "\n"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("root")
    ap.add_argument("--names", nargs="*", help="표에 넣을 실행 이름(순서대로). 없으면 전부")
    ap.add_argument("--out")
    ap.add_argument("--markdown")
    a = ap.parse_args()
    root = pathlib.Path(a.root)
    names = a.names or sorted(p.name for p in root.iterdir() if (p / "meta.json").exists())
    rows = [r for r in (summarize(root / n) for n in names) if r]
    if a.out:
        pathlib.Path(a.out).write_text(json.dumps(rows, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    table = markdown(rows)
    if a.markdown:
        pathlib.Path(a.markdown).write_text(table, encoding="utf-8")
    print(table)


if __name__ == "__main__":
    main()
