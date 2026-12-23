"""QA-901 지속 처리량 판정기 — step_load.py가 남긴 단계 결과를 측정 구간 기준으로 계산하고 PASS · FAIL · INCONCLUSIVE를 낸다.

    python bench/throughput/judge.py bench/results/QA-901/<실행ID> [--thresholds my.json]
    python bench/throughput/judge.py --print-thresholds        # 기본 기준(전부 제안값)

판정 규칙
  INCONCLUSIVE  측정 구간이 짧음 · 표본 부족 · 부하 발생기 포화 · 필수 자료 없음(예: identity 대조 안 함).
                발생기가 목표를 못 만들었으면 파이프라인 한계로 보지 않는다(실패 신호가 있어도 '참고'로만 적는다).
  FAIL          필수 기준 하나라도 넘음, 또는 실행기가 파이프라인 쪽 이유(lag · heap · 저장 워커 DOWN)로 단계를 멈춤.
  PASS          필수 기준을 모두 확인했고 모두 만족.

기준값은 전부 **제안값**이다(팀 확정 전). 바꾸려면 --thresholds로 일부 키만 덮는다. 결과는 측정한 PC · 설정 · 합성 입력에
한정된다(judge.md 맨 위에 환경을 같이 적는다).
"""

from __future__ import annotations

import argparse
import csv
import json
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from ch_observe import summarize_inserts, summarize_part_log  # noqa: E402
from common import (docker_percent, heap_max_bytes, in_window, num, parse_ts, percentile, rate_between,  # noqa: E402
                    read_csv, read_json, slope, write_json)

DEFAULT_THRESHOLDS = {
    "_status": "제안값(팀 확정 전). QA-901 완료 기준은 6만 줄/초 30분 측정",
    "min_measure_s": 300,                 # 측정 구간 최소 길이. 최종 판정은 1,800(30분)
    "min_sample_coverage": 0.8,           # 표본 수 ÷ (구간 ÷ 표본 주기)
    "achieved_ratio_min": 0.98,           # 발생기 수락 줄/초 ÷ 목표
    "generator_cpu_max": 0.9,             # 발생기 프로세스 1개 CPU(코어 1개 = 1.0) p95 상한 → 넘으면 발생기 포화
    "generator_overrun_max": 0.02,        # 생성 시간 초과 비율(생성 루프가 1초에 못 끝냄) → 넘으면 발생기 포화
    "http_p95_max_ms": 1000,              # 수집 응답 p95. 이보다 느리면 발생기가 아니라 수집 쪽이 늦은 것
    "kafka_in_ratio_min": 0.98,           # Kafka 유입(end 증가) ÷ 수락
    "consumed_ratio_min": 0.98,           # 저장 워커 commit 증가 ÷ Kafka 유입
    "stored_ratio_min": 0.98,             # ClickHouse INSERT 행/초 ÷ 수락
    "lag_slope_max_fraction": 0.01,       # lag 기울기(건/초) ÷ 목표 줄/초
    "oldest_p95_max_s": 10,               # 가장 오래된 미처리 시간 p95
    "insert_p95_max_ms": 2000,            # INSERT 걸린 시간 p95(저장 대기 상한 30초보다 충분히 짧게)
    "insert_failures_max": 0,
    "parts_slope_max_per_min": 10,        # 활성 part 수 증가 기울기(개/분)
    "parts_fraction_of_delay_max": 0.5,   # 파티션 하나의 활성 part ÷ parts_to_delay_insert
    "delayed_inserts_max": 0,
    "rejected_inserts_max": 0,
    "heap_fraction_max": 0.7,             # heap 사용 ÷ -Xmx, 아래 시간 이상 이어지면 FAIL
    "heap_sustain_s": 10,
    "container_mem_pct_max": 90,
    "require_integrity": True,            # identity 대조가 없으면 INCONCLUSIVE
    "missing_max": 0,
    "logical_duplicates_max": 0,
    "drain_max_s": 60,                    # 생성이 끝난 뒤 lag 0까지
}

PASS, FAIL, UNKNOWN = "PASS", "FAIL", "UNKNOWN"
PIPELINE_ABORT_MARKERS = ("pipeline", "미처리", "heap")
GENERATOR_START_ALLOWANCE_S = 3.0


def criterion(name: str, value, limit, ok: bool | None, required: bool = True, note: str = "") -> dict:
    return {"name": name, "value": value, "limit": limit,
            "status": UNKNOWN if ok is None else (PASS if ok else FAIL), "required": required, "note": note}


def coverage(rows: list[dict], start: float, end: float, interval: float) -> float:
    expected = max(1.0, (end - start) / interval)
    return min(1.0, len(in_window(rows, start, end)) / expected)


def r2(v, nd=1):
    return None if v is None else round(v, nd)


def load_generators(step: pathlib.Path, phases: dict) -> list[dict]:
    """발생기별 load.py 결과. timeline.csv의 t는 그 발생기 시작 기준 초(벽시계 UTC가 아님)."""
    out = []
    for g in phases.get("generators", []):
        d = step / f"gen-{g['index']:02d}"
        rows = []
        if (d / "timeline.csv").exists():
            with open(d / "timeline.csv", encoding="utf-8", newline="") as f:
                rows = list(csv.DictReader(f))
        out.append({"plan": g, "summary": read_json(d / "summary.json"), "verify": read_json(d / "verify.json"),
                    "timeline": rows})
    return out


def judge_step(step: pathlib.Path, th: dict, meta: dict | None = None) -> dict:
    phases = read_json(step / "phases.json")
    if phases is None:
        rate = int(step.name.split("-")[-1]) if step.name.split("-")[-1].isdigit() else None
        return {"step": step.name, "rate": rate, "verdict": "INCONCLUSIVE",
                "reasons": ["phases.json 없음(단계가 끝까지 돌지 않음)"], "criteria": []}
    rate = phases["rate"]
    ws, we = parse_ts(phases["measure_start"]), parse_ts(phases["measure_end"])
    if phases.get("aborted_at"):
        # 중단 뒤에는 실행기가 발생기를 멈추므로 그 뒤 구간을 보면 '수락 부족'이 발생기 포화처럼 보인다.
        we = min(we, parse_ts(phases["aborted_at"]))
    measure = max(0.0, we - ws)
    warmup = phases["warmup_s"]
    interval = (meta or {}).get("args", {}).get("interval", 1.0)
    ch_interval = (meta or {}).get("args", {}).get("ch_interval", 2.0)
    gens = load_generators(step, phases)
    observe = read_csv(step / "observe.csv")
    offsets = read_csv(step / "offsets.csv")
    ch_samples = read_csv(step / "ch_samples.csv")
    inserts = read_csv(step / "ch_inserts.csv", ts_col="ts")
    part_log = read_csv(step / "ch_part_log.csv", ts_col="ts")
    ch_meta = read_json(step / "ch_collect.json") or {}
    cpu = read_csv(step / "generator_cpu.csv")
    docker = []
    if (step / "docker.jsonl").exists():
        docker = [json.loads(x) for x in (step / "docker.jsonl").read_text(encoding="utf-8").splitlines() if x.strip()]

    crit: list[dict] = []
    reasons: list[str] = []
    m: dict = {"target_lines_per_s": rate, "measure_s": measure}

    # 1. 발생기: 측정 구간 수락 줄/초 · 응답 · 포화 신호
    accepted, non200, http_p95s, backlog_by_sec = 0, 0, [], {}
    for g in gens:
        for r in g["timeline"]:
            t = int(r["t"])
            if warmup <= t < warmup + measure:
                accepted += int(r["accepted_lines"])
                non200 += int(r["s503"]) + int(r["other"])
                if int(r["requests"]):
                    http_p95s.append(float(r["latency_p95_ms"]))
                backlog_by_sec[t] = backlog_by_sec.get(t, 0) + int(r["edge_backlog_lines"])
    accepted_rate = accepted / measure if measure > 0 else 0
    m["accepted_lines_per_s"] = r2(accepted_rate)
    m["http_non200_in_window"] = non200
    http_p95 = percentile(http_p95s, 0.95)
    m["http_p95_ms"] = http_p95
    edge_slope = slope(sorted((float(t), float(v)) for t, v in backlog_by_sec.items()))
    m["edge_backlog_slope_lines_per_s"] = r2(edge_slope)
    cpu_win = [num(r["cpu_fraction"]) for r in in_window(cpu, ws, we) if num(r["cpu_fraction"]) is not None]
    gen_cpu_p95 = percentile(cpu_win, 0.95)
    m["generator_cpu_p95"] = gen_cpu_p95
    overrun = None
    if phases.get("generators_exited") and phases.get("generators_spawned") and gens and \
            all(g["summary"] for g in gens) and not phases.get("aborted"):
        wall = parse_ts(phases["generators_exited"]) - parse_ts(phases["generators_spawned"])
        drain = max(g["summary"]["drain_seconds"] for g in gens)
        duration = gens[0]["summary"]["duration_s"]
        # 프로세스 시작 · 결과 파일 쓰기 · 종료 확인(1초 주기)만큼은 생성 지연으로 보지 않는다.
        overrun = max(0.0, (wall - drain - duration - GENERATOR_START_ALLOWANCE_S) / duration) if duration else None
    m["generator_overrun_fraction"] = r2(overrun, 3)

    achieved_ok = (accepted_rate >= th["achieved_ratio_min"] * rate) \
        if gens and all(g["timeline"] for g in gens) and measure > 0 else None
    crit.append(criterion("목표 유입 달성(수락 ÷ 목표)", r2(accepted_rate / rate if rate else None, 3),
                          th["achieved_ratio_min"], achieved_ok))
    saturated_signals = []
    if gen_cpu_p95 is not None and gen_cpu_p95 >= th["generator_cpu_max"]:
        saturated_signals.append(f"발생기 CPU p95 {gen_cpu_p95:.2f} ≥ {th['generator_cpu_max']}")
    if overrun is not None and overrun > th["generator_overrun_max"]:
        saturated_signals.append(f"생성 시간 초과 {overrun:.1%}")
    server_slow = non200 > 0 or (http_p95 is not None and http_p95 > th["http_p95_max_ms"])
    if achieved_ok is False and not server_slow:
        saturated_signals.append("수집이 빠르게(200 · 낮은 지연) 응답하는데 수락이 목표에 못 미침 = 발생기 송신 한계")
    m["generator_saturated"] = bool(saturated_signals)

    # 2~4. Kafka 유입 · 저장 워커 소비 · ClickHouse 저장
    off_win = in_window(offsets, ws, we)
    # 위치는 QueueMonitor 표본(1초)을 읽은 값이라 양 끝 표본이 한 주기씩 늦을 수 있다. 끝점 차이 대신 구간 전체의
    # 최소제곱 기울기로 속도를 낸다. 계수가 줄면(재시작) 계산하지 않는다.
    kin = counter_rate([(r["ts"], num(r["end_sum"])) for r in off_win if num(r["end_sum"]) is not None])
    kcon = counter_rate([(r["ts"], num(r["committed_sum"])) for r in off_win if num(r["committed_sum"]) is not None])
    m["kafka_in_lines_per_s"], m["consumed_lines_per_s"] = r2(kin), r2(kcon)
    off_cov = coverage(offsets, ws, we, interval)
    m["offsets_coverage"] = r2(off_cov, 2)
    enough_off = off_cov >= th["min_sample_coverage"]
    crit.append(criterion("Kafka 유입 ÷ 수락", r2(kin / accepted_rate if kin is not None and accepted_rate else None, 3),
                          th["kafka_in_ratio_min"], (kin >= th["kafka_in_ratio_min"] * accepted_rate)
                          if kin is not None and enough_off and accepted_rate else None))
    crit.append(criterion("저장 워커 소비 ÷ Kafka 유입", r2(kcon / kin if kcon is not None and kin else None, 3),
                          th["consumed_ratio_min"], (kcon >= th["consumed_ratio_min"] * kin)
                          if kcon is not None and kin and enough_off else None))
    ins = summarize_inserts(inserts, ws, we) if inserts or ch_meta else None
    m["clickhouse"] = ins
    stored = ins["rows_per_s"] if ins else None
    crit.append(criterion("ClickHouse 저장 ÷ 수락", r2(stored / accepted_rate if stored is not None and accepted_rate
                                                     else None, 3), th["stored_ratio_min"],
                          (stored >= th["stored_ratio_min"] * accepted_rate) if ins and accepted_rate else None,
                          note="system.query_log INSERT written_rows 합"))

    # 5. lag 추세 · 가장 오래된 미처리
    lag_pts = [(r["ts"], num(r["lag"])) for r in off_win if num(r["lag"]) is not None]
    lag_slope = slope(lag_pts)
    m["lag_slope_per_s"] = r2(lag_slope)
    m["lag_max"] = max((v for _t, v in lag_pts), default=None)
    crit.append(criterion("lag 기울기 ÷ 목표", r2(lag_slope / rate if lag_slope is not None else None, 4),
                          th["lag_slope_max_fraction"],
                          (lag_slope <= th["lag_slope_max_fraction"] * rate) if lag_slope is not None and enough_off
                          else None))
    obs_win = in_window(observe, ws, we)
    oldest = [num(r["oldest_s"]) for r in obs_win if num(r["oldest_s"]) is not None]
    oldest_p95 = percentile(oldest, 0.95)
    m["oldest_p95_s"] = oldest_p95
    crit.append(criterion("가장 오래된 미처리 p95(초)", oldest_p95, th["oldest_p95_max_s"],
                          (oldest_p95 <= th["oldest_p95_max_s"]) if oldest_p95 is not None and
                          coverage(observe, ws, we, interval) >= th["min_sample_coverage"] else None))

    # 6. INSERT 지연 · 실패
    lat = ins["latency_ms"]["p95"] if ins else None
    crit.append(criterion("INSERT p95(ms)", lat, th["insert_p95_max_ms"],
                          (lat <= th["insert_p95_max_ms"]) if lat is not None else None))
    crit.append(criterion("INSERT 실패 수", ins["failed_inserts"] if ins else None, th["insert_failures_max"],
                          (ins["failed_inserts"] <= th["insert_failures_max"]) if ins else None))

    # 7. parts · merge
    chw = in_window(ch_samples, ws, we)
    ch_cov = coverage(ch_samples, ws, we, ch_interval)
    parts_pts = [(r["ts"] / 60.0, num(r["active_parts"])) for r in chw if num(r["active_parts"]) is not None]
    parts_slope = slope(parts_pts)
    max_part = max((num(r["max_parts_in_partition"]) or 0 for r in chw), default=None)
    delay_at = num((ch_meta.get("merge_tree_settings") or {}).get("parts_to_delay_insert"))

    def delta(col):
        vals = [num(r[col]) for r in chw if num(r[col]) is not None]
        return (vals[-1] - vals[0]) if len(vals) >= 2 else None

    delayed, rejected = delta("ev_delayed_inserts"), delta("ev_rejected_inserts")
    m["parts"] = {"active_slope_per_min": r2(parts_slope, 2),
                  "active_max": max((num(r["active_parts"]) or 0 for r in chw), default=None),
                  "max_in_partition": max_part, "parts_to_delay_insert": delay_at,
                  "delayed_inserts": delayed, "rejected_inserts": rejected,
                  "merges_running_max": max((num(r["merges_running"]) or 0 for r in chw), default=None),
                  "coverage": r2(ch_cov, 2), "part_log": summarize_part_log(part_log, ws, we)
                  if ch_meta.get("part_log_available") else None}
    enough_ch = ch_cov >= th["min_sample_coverage"]
    crit.append(criterion("활성 part 증가(개/분)", r2(parts_slope, 2), th["parts_slope_max_per_min"],
                          (parts_slope <= th["parts_slope_max_per_min"]) if parts_slope is not None and enough_ch
                          else None))
    crit.append(criterion("파티션당 part ÷ parts_to_delay_insert",
                          r2(max_part / delay_at if max_part is not None and delay_at else None, 3),
                          th["parts_fraction_of_delay_max"],
                          (max_part / delay_at <= th["parts_fraction_of_delay_max"])
                          if max_part is not None and delay_at and enough_ch else None))
    crit.append(criterion("지연된 INSERT(DelayedInserts 증가)", delayed, th["delayed_inserts_max"],
                          (delayed <= th["delayed_inserts_max"]) if delayed is not None else None,
                          note="서버 전체 계수"))
    crit.append(criterion("거부된 INSERT(RejectedInserts 증가)", rejected, th["rejected_inserts_max"],
                          (rejected <= th["rejected_inserts_max"]) if rejected is not None else None,
                          note="서버 전체 계수"))

    # 8. CPU · 메모리 (CPU는 기록만, 메모리는 판정)
    dwin = [d for d in docker if ws <= d.get("epoch", 0) < we]
    limits = {}
    for c in (meta or {}).get("containers", []):
        limits["/" + c["name"]] = heap_max_bytes(c.get("settings", {}).get("JAVA_TOOL_OPTIONS", ""))
        limits[c["name"]] = limits["/" + c["name"]]
    cpu_by, mem_by, heap_series = {}, {}, {}
    for d in dwin:
        for s in d.get("stats", []):
            cpu_by.setdefault(s.get("Name"), []).append(docker_percent(s.get("CPUPerc")) or 0)
            mem_by.setdefault(s.get("Name"), []).append(docker_percent(s.get("MemPerc")) or 0)
        for name, j in d.get("jvm", {}).items():
            lim = limits.get(name) or limits.get(name.lstrip("/"))
            if lim:
                heap_series.setdefault(name, []).append((d["epoch"], j["heap_used_bytes"] / lim))
    m["resources"] = {"cpu_pct_mean": {k: r2(sum(v) / len(v)) for k, v in cpu_by.items() if v},
                      "cpu_pct_max": {k: r2(max(v)) for k, v in cpu_by.items() if v},
                      "mem_pct_max": {k: r2(max(v)) for k, v in mem_by.items() if v},
                      "heap_fraction_max": {k: r2(max(f for _t, f in v), 3) for k, v in heap_series.items()},
                      "note": "CPU는 판정하지 않고 기록만 한다(컨테이너 CPU 제한 없음 · 발생기와 같은 PC)"}
    sustained = longest_above(heap_series, th["heap_fraction_max"])
    crit.append(criterion("heap 상한 초과 지속(초)", r2(sustained), th["heap_sustain_s"],
                          (sustained < th["heap_sustain_s"]) if heap_series else None))
    mem_max = max((max(v) for v in mem_by.values() if v), default=None)
    crit.append(criterion("컨테이너 메모리 최대(%)", mem_max, th["container_mem_pct_max"],
                          (mem_max <= th["container_mem_pct_max"]) if mem_max is not None else None))

    # 9. 정합성
    vs = [g["verify"] for g in gens]
    if vs and all(vs):
        missing = sum(v["missing"] for v in vs)
        dups = sum(v["logical_duplicates"] for v in vs)
        m["integrity"] = {"accepted": sum(v["accepted_lines"] for v in vs), "logical_rows": sum(v["logical_rows"] for v in vs),
                          "missing": missing, "logical_duplicates": dups,
                          "physical_duplicates_after_merge": sum(v["physical_duplicates"] for v in vs),
                          "stored_without_200": sum(v["stored_without_200"] for v in vs)}
        crit.append(criterion("누락", missing, th["missing_max"], missing <= th["missing_max"]))
        crit.append(criterion("논리 중복", dups, th["logical_duplicates_max"], dups <= th["logical_duplicates_max"]))
    else:
        m["integrity"] = None
        crit.append(criterion("누락 · 논리 중복", None, 0, None, required=th["require_integrity"],
                              note="verify.json 없음"))

    # 10. 소진
    drain_s = None
    if phases.get("generators_exited"):
        t_exit = parse_ts(phases["generators_exited"])
        zero = next((r for r in offsets if r["ts"] >= t_exit and num(r["lag"]) == 0), None)
        drain_s = (zero["ts"] - t_exit) if zero else None
    m["drain_s"] = r2(drain_s)
    crit.append(criterion("부하 종료 뒤 lag 0까지(초)", r2(drain_s), th["drain_max_s"],
                          (drain_s <= th["drain_max_s"]) if drain_s is not None else
                          (False if phases.get("drain_completed") is False else None)))

    # 판정
    failed = [c for c in crit if c["required"] and c["status"] == FAIL]
    unknown = [c for c in crit if c["required"] and c["status"] == UNKNOWN]
    aborted = phases.get("aborted")
    # 파이프라인 쪽 이유로 멈춘 단계는 그 부하를 버티지 못한 것이다(구간이 짧아진 것도 그 결과라 먼저 본다).
    if aborted and any(k in aborted for k in PIPELINE_ABORT_MARKERS) and not saturated_signals:
        verdict = "FAIL"
        reasons.append(f"실행기가 단계를 멈춤: {aborted}")
    elif measure < th["min_measure_s"]:
        verdict = "INCONCLUSIVE"
        reasons.append(f"측정 구간 {measure:.0f}s < 최소 {th['min_measure_s']}s")
    elif saturated_signals:
        verdict = "INCONCLUSIVE"
        reasons += ["부하 발생기 포화: " + s for s in saturated_signals]
        if failed or aborted:
            reasons.append("참고(판정에 쓰지 않음): " + ", ".join([c["name"] for c in failed] + ([aborted] if aborted else [])))
    elif failed:
        verdict = "FAIL"
        reasons += [f"{c['name']}: {c['value']} (기준 {c['limit']})" for c in failed]
    elif unknown or aborted:
        verdict = "INCONCLUSIVE"
        reasons += [f"확인 못 함: {c['name']}" + (f" — {c['note']}" if c["note"] else "") for c in unknown]
        if aborted:
            reasons.append(f"중단: {aborted}")
    else:
        verdict = "PASS"
    return {"step": step.name, "rate": rate, "verdict": verdict, "reasons": reasons,
            "bottleneck_hint": bottleneck_hint(m, crit, th), "metrics": m, "criteria": crit}


def counter_rate(points: list[tuple[float, float]]) -> float | None:
    """누적 계수의 구간 증가 속도(최소제곱 기울기). 표본 3개 미만이거나 계수가 줄었으면 None."""
    if len(points) < 3 or rate_between(points) is None:
        return None
    return slope(points)


def longest_above(series: dict[str, list[tuple[float, float]]], limit: float) -> float:
    """컨테이너별 (시각, 비율) 표본에서 limit 이상이 연속된 가장 긴 시간(초)."""
    best = 0.0
    for pts in series.values():
        start = None
        for t, f in sorted(pts):
            if f >= limit:
                start = t if start is None else start
                best = max(best, t - start)
            else:
                start = None
    return best


def bottleneck_hint(m: dict, crit: list[dict], th: dict) -> str:
    """병목 후보(추정). 실패한 기준과 관측값을 보고 구간을 고른다. 판정과 별개인 안내다."""
    st = {c["name"]: c["status"] for c in crit}
    if m.get("generator_saturated"):
        return "부하 발생기(파이프라인 판정 불가)"
    if st.get("목표 유입 달성(수락 ÷ 목표)") == FAIL:
        return "수집 서버 · Kafka 쓰기(HTTP 수락이 목표에 못 미침: 응답 오류 또는 지연)"
    behind = FAIL in (st.get("저장 워커 소비 ÷ Kafka 유입"), st.get("lag 기울기 ÷ 목표"), st.get("ClickHouse 저장 ÷ 수락"))
    ch_bad = FAIL in (st.get("INSERT p95(ms)"), st.get("활성 part 증가(개/분)"), st.get("지연된 INSERT(DelayedInserts 증가)"),
                      st.get("파티션당 part ÷ parts_to_delay_insert"))
    if st.get("heap 상한 초과 지속(초)") == FAIL:
        return "저장 워커 메모리(heap)"
    if behind and ch_bad:
        return "ClickHouse INSERT · part 병합(INSERT 지연 또는 part 증가와 함께 lag 증가)"
    if behind:
        return "저장 워커 처리량(INSERT는 빠른데 소비가 못 따라감 → 묶음 크기 · 워커 수 · 해석 비용 후보, SRV-206 비교 대상)"
    if ch_bad:
        return "ClickHouse part · 병합 부담(아직 lag에는 안 보임)"
    return "뚜렷한 병목 없음(이 단계 기준)"


def judge_run(run: pathlib.Path, th: dict) -> dict:
    meta = read_json(run / "meta.json")
    steps = sorted(p for p in run.glob("step-*") if p.is_dir())
    results = []
    for s in steps:
        r = judge_step(s, th, meta)
        write_json(s / "judge.json", r)
        results.append(r)
    results.sort(key=lambda r: r.get("rate", 0))
    max_sustained = None
    for r in results:
        if r["verdict"] != "PASS":
            break
        max_sustained = r["rate"]
    first_fail = next((r["rate"] for r in results if r["verdict"] == "FAIL"), None)
    target = next((r for r in results if r.get("rate") == 60000), None)
    summary = {"run": run.name, "label": (meta or {}).get("label"), "thresholds": th,
               "max_sustained_lines_per_s": max_sustained, "first_fail_lines_per_s": first_fail,
               "rate_60000": None if target is None else {
                   "verdict": target["verdict"], "measure_s": target["metrics"].get("measure_s"),
                   "qa901_30min_met": target["verdict"] == "PASS" and target["metrics"].get("measure_s", 0) >= 1800},
               "scope": "이 PC · 이 설정 · 합성 입력에서의 값. 운영 장비 처리량이 아니다",
               "steps": [{k: r.get(k) for k in ("step", "rate", "verdict", "reasons", "bottleneck_hint")} for r in results]}
    write_json(run / "judge.json", summary)
    (run / "judge.md").write_text(render_md(summary, results, meta), encoding="utf-8")
    return summary


def render_md(summary: dict, results: list[dict], meta: dict | None) -> str:
    h = (meta or {}).get("host", {})
    lines = [f"# QA-901 판정 — {summary['run']} ({summary.get('label')})", "",
             f"- 환경: {h.get('cpu_model', '?')} · CPU {h.get('cpu_count', '?')} · 메모리 "
             f"{round(h.get('mem_total_kib', 0) / 1048576, 1)} GiB · {h.get('platform', '?')} · 커밋 {h.get('git_commit', '?')[:8]}"
             + (" (작업 트리 변경 있음)" if h.get("git_dirty") else ""),
             f"- 범위: {summary['scope']}. 기준값은 제안값(팀 확정 전).",
             f"- **최대 지속 처리량(이 실행)**: {summary['max_sustained_lines_per_s'] or '없음'} 줄/초 · 첫 FAIL: "
             f"{summary['first_fail_lines_per_s'] or '없음'}", ""]
    if summary["rate_60000"]:
        r = summary["rate_60000"]
        lines.append(f"- 6만 줄/초: **{r['verdict']}** · 측정 {r['measure_s']:.0f}s · QA-901 30분 기준 충족: "
                     f"{'예' if r['qa901_30min_met'] else '아니오'}")
        lines.append("")
    lines += ["| 목표 줄/초 | 판정 | 수락 | Kafka 유입 | 소비 | 저장 | lag 기울기/s | 미처리 p95 | INSERT/s · 묶음 p50 · "
              "p95 ms | part 증가/분 | 소진 s | 누락·중복 | 병목 후보 |",
              "|---:|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---|---|"]
    for r in results:
        m = r.get("metrics", {})
        ch = m.get("clickhouse") or {}
        integ = m.get("integrity")
        lines.append("| {rate} | {v} | {a} | {ki} | {kc} | {st} | {ls} | {op} | {ips} · {b50} · {l95} | {ps} | {dr} | "
                     "{ig} | {hint} |".format(
                         rate=r.get("rate"), v=r["verdict"], a=m.get("accepted_lines_per_s"),
                         ki=m.get("kafka_in_lines_per_s"), kc=m.get("consumed_lines_per_s"),
                         st=r2(ch.get("rows_per_s")), ls=m.get("lag_slope_per_s"), op=m.get("oldest_p95_s"),
                         ips=r2(ch.get("inserts_per_s")), b50=(ch.get("batch_rows") or {}).get("p50"),
                         l95=(ch.get("latency_ms") or {}).get("p95"), ps=(m.get("parts") or {}).get("active_slope_per_min"),
                         dr=m.get("drain_s"),
                         ig="—" if not integ else f"{integ['missing']} · {integ['logical_duplicates']}",
                         hint=r.get("bottleneck_hint", "")))
    lines.append("")
    for r in results:
        if r["reasons"]:
            lines.append(f"- {r.get('rate')}: " + " / ".join(r["reasons"]))
    return "\n".join(lines) + "\n"


def load_thresholds(path: str | None) -> dict:
    th = dict(DEFAULT_THRESHOLDS)
    if path:
        override = json.loads(pathlib.Path(path).read_text(encoding="utf-8"))
        unknown = sorted(set(override) - set(th))
        if unknown:
            raise ValueError(f"모르는 기준 키: {unknown}")
        for k, v in override.items():
            if k != "_status" and not isinstance(v, (int, float, bool)):
                raise ValueError(f"기준 {k}는 숫자여야 한다: {v!r}")
            if isinstance(v, (int, float)) and not isinstance(v, bool) and v < 0:
                raise ValueError(f"기준 {k}는 0 이상: {v}")
        th.update(override)
    return th


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("run", nargs="?", help="step_load.py 결과 폴더(meta.json · step-*/)")
    ap.add_argument("--thresholds", help="기준을 덮는 JSON(일부 키만)")
    ap.add_argument("--print-thresholds", action="store_true")
    args = ap.parse_args(argv)
    try:
        th = load_thresholds(args.thresholds)
    except (ValueError, OSError) as e:
        print(f"[judge] {e}", file=sys.stderr)
        return 2
    if args.print_thresholds:
        print(json.dumps(th, ensure_ascii=False, indent=2))
        return 0
    if not args.run:
        ap.error("결과 폴더를 준다")
    summary = judge_run(pathlib.Path(args.run), th)
    print(json.dumps({k: summary[k] for k in ("max_sustained_lines_per_s", "first_fail_lines_per_s", "rate_60000")},
                     ensure_ascii=False))
    for s in summary["steps"]:
        print(f"  {s['rate']}: {s['verdict']} {'; '.join(s['reasons'])}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
