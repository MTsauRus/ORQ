"""BUF-302 시나리오 요약 — scenario.sh 결과 폴더 하나를 읽어 결과 문서에 옮길 숫자를 뽑는다.

    python bench/queue/summarize.py bench/results/buf302/v2

  수집: 수락 줄 · 응답 코드 분포 · 첫/마지막 비200 시각 · 응답 지연
  큐:   최대 lag · 최대 최장 미처리 시간 · ISR 부족 · DOWN이던 초
  사건: 사건(events.tsv) 시각의 lag와, 마지막 'start' 사건 뒤 lag가 0으로 돌아오기까지 걸린 시간(소진 시간)
        소진 처리율 μ = 유입률 λ + backlog ÷ 소진 시간 (아키텍처 §9.2 복구 산식의 실측값)
  대조: verify.json
"""

from __future__ import annotations

import csv
import datetime as dt
import json
import pathlib
import sys


def ts(s: str) -> float:
    s = s.rstrip("Z")
    fmt = "%Y-%m-%dT%H:%M:%S.%f" if "." in s else "%Y-%m-%dT%H:%M:%S"
    return dt.datetime.strptime(s, fmt).replace(tzinfo=dt.timezone.utc).timestamp()


def num(v: str) -> float | None:
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def main() -> int:
    d = pathlib.Path(sys.argv[1])
    load = json.loads((d / "load" / "summary.json").read_text(encoding="utf-8"))
    verify = json.loads((d / "load" / "verify.json").read_text(encoding="utf-8"))
    rows = list(csv.DictReader(open(d / "observe.csv", encoding="utf-8")))
    events = list(csv.DictReader(open(d / "events.tsv", encoding="utf-8"), delimiter="\t"))
    for r in rows:
        r["ts"] = ts(r["utc"])
    lam = load["target_lines_per_second"]

    def at(t: float) -> dict:
        return min(rows, key=lambda r: abs(r["ts"] - t))

    lag = [(num(r["lag"]) or 0, r) for r in rows]
    oldest = [(num(r["oldest_s"]) or 0, r) for r in rows]
    max_lag = max(lag, key=lambda x: x[0])
    max_old = max(oldest, key=lambda x: x[0])
    out = {
        "load": {k: load[k] for k in ("target_lines_per_second", "duration_s", "generated_lines", "accepted_lines",
                                      "pending_lines_at_end", "requests_by_status", "first_non200_s",
                                      "last_non200_s", "latency_ms")},
        "queue": {
            "max_lag": int(max_lag[0]), "max_lag_at_s": num(max_lag[1]["t"]),
            "max_oldest_s": max_old[0], "max_oldest_at_s": num(max_old[1]["t"]),
            "max_under_min_isr": max((num(r["under_min_isr"]) or 0) for r in rows),
            "max_under_replicated": max((num(r["under_replicated"]) or 0) for r in rows),
            "queue_down_seconds": sum(1 for r in rows if r["queue_status"] not in ("UP", "UNREACHABLE", "")),
            "pipeline_down_seconds": sum(1 for r in rows if r["pipeline_status"] not in ("UP", "")),
            "unreachable_seconds": sum(1 for r in rows if r["queue_status"] == "UNREACHABLE"),
            "max_retention_lost": max((num(r["retention_lost"]) or 0) for r in rows),
        },
        "events": [],
        "verify": verify,
    }
    for e in events:
        if not e["event"].startswith(("stop", "start")):
            continue
        r = at(ts(e["utc"]))
        out["events"].append({"t": int(e["t"]), "event": e["event"], "lag": num(r["lag"]),
                              "oldest_s": num(r["oldest_s"]), "under_min_isr": num(r["under_min_isr"])})
    starts = [e for e in events if e["event"].startswith("start")]
    if starts:
        t_start = ts(starts[-1]["utc"])
        after = [r for r in rows if r["ts"] >= t_start]
        backlog = max((num(r["lag"]) or 0) for r in after[:5]) if after else 0
        peak_t = max(after, key=lambda r: num(r["lag"]) or 0)["ts"] if after else t_start
        drained = next((r for r in after if r["ts"] > peak_t and (num(r["lag"]) or 0) <= lam), None)
        if drained is not None and backlog > 0:
            seconds = drained["ts"] - t_start
            # 저장이 실제로 다시 시작된 첫 표본부터 소진까지 저장 건수 기울기(재시작 준비 시간 제외).
            stored = [(r["ts"], num(r["records_stored"])) for r in after if num(r["records_stored"]) is not None]
            first_move = next((i for i in range(1, len(stored)) if stored[i][1] > stored[i - 1][1]), None)
            end = next((i for i, (t, _) in enumerate(stored) if t >= drained["ts"]), None)
            store_rate = None
            if first_move is not None and end is not None and end > first_move - 1:
                t1, s1 = stored[first_move - 1]
                t2, s2 = stored[end]
                store_rate = round((s2 - s1) / (t2 - t1)) if t2 > t1 else None
            out["drain"] = {"backlog_at_restart": int(backlog), "seconds_to_lag_below_1s_of_input": round(seconds, 1),
                            "drain_rate_mu_lines_per_s": round(lam + backlog / seconds),
                            "store_rate_while_draining": store_rate,
                            "store_resumed_after_s": round(stored[first_move - 1][0] - t_start, 1)
                            if first_move is not None else None,
                            "input_rate_lambda": lam}
    print(json.dumps(out, ensure_ascii=False, indent=2))
    (d / "summary.json").write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
