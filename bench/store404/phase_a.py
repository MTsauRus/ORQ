"""A단계: 시나리오를 하나씩 넣고 매번 재계산 → 원본 FINAL 정답과 비교. 가짜 데이터(oht.logs_scale 장비 200대)만 쓴다."""
import json, sys
from harness import Variant, setup, run, one, rows

DB = "exp2"
V = {n: Variant(DB, n, **kw) for n, kw in {
    "v0": {}, "v1": {"repair": "ident"}, "v2": {}, "v3": {"bucket": "collected_at"}}.items()}
setup(DB, V.values())
L = f"{DB}.logs"
run(f"INSERT INTO {L} SELECT * FROM oht.logs_scale WHERE device_id < 'S-0200'", "base")
T0 = one(f"SELECT toString(toStartOfMinute(min(event_time))) FROM {L}")
def m(k):  # k분째 구간
    return f"event_time >= toDateTime64('{T0}', 3, 'UTC') + INTERVAL {k} MINUTE AND event_time < toDateTime64('{T0}', 3, 'UTC') + INTERVAL {k + 1} MINUTE"
def dev(a, b):
    return f"device_id BETWEEN 'S-{a:04d}' AND 'S-{b:04d}'"
NOW = "now64(3)"
def CUR(cond):   # 현재 논리 상태에서 골라(필터는 안쪽: 바깥 REPLACE 별칭이 WHERE에 먹지 않게) 고쳐 다시 넣는다
    return f"(SELECT * FROM {L} FINAL WHERE {cond})"
SCEN = [
    ("S1 재전송(20대 × 5분)", f"SELECT * REPLACE ({NOW} AS received_at, {NOW} AS stored_at) FROM {CUR(f"{dev(0, 19)} AND event_time >= toDateTime64('{T0}', 3, 'UTC') + INTERVAL 10 MINUTE AND event_time < toDateTime64('{T0}', 3, 'UTC') + INTERVAL 15 MINUTE")}"),
    ("S2 지연 도착(10대, 40분 전 새 줄)", f"SELECT * REPLACE (concat(source, '.late') AS source, {NOW} AS received_at, {NOW} AS stored_at) FROM {CUR(f"{dev(100, 109)} AND {m(20)}")}"),
    ("S3 레벨 재해석(같은 분, INFO→ERROR)", f"SELECT * REPLACE (if(level = 'INFO', 'ERROR', level) AS level, {NOW} AS stored_at) FROM {CUR(f"{dev(150, 154)} AND {m(50)}")}"),
    ("S4 분 이동(칸 통째 +5분)", f"SELECT * REPLACE (event_time + INTERVAL 5 MINUTE AS event_time, {NOW} AS stored_at) FROM {CUR(f"{dev(30, 30)} AND {m(20)}")}"),
    ("S5 분 이동(흩어진 줄 -17분, 일부는 데이터 시작 전 분으로)", f"SELECT * REPLACE (event_time - INTERVAL 17 MINUTE AS event_time, {NOW} AS stored_at) FROM {CUR(f"{dev(40, 49)} AND `offset` % 7 = 0")}"),
    ("S6 되돌리기(S4 줄을 원래 분으로)", f"SELECT * REPLACE (event_time - INTERVAL 5 MINUTE AS event_time, {NOW} AS stored_at) FROM {CUR(f"{dev(30, 30)} AND {m(25)} AND (source, `offset`) IN (SELECT source, `offset` FROM oht.logs_scale WHERE device_id = 'S-0030' AND {m(20)})")}"),
    ("S7 다시 읽기 + 시각 해석 실패(collected_at +2시간, event_time ← collected_at)", f"SELECT * REPLACE (collected_at + INTERVAL 2 HOUR AS collected_at, toDateTime64(collected_at + INTERVAL 2 HOUR, 3, 'UTC') AS event_time, 'collected_at' AS event_time_source, 'INVALID' AS parse_status, '' AS level, {NOW} AS stored_at) FROM {CUR(f"{dev(60, 61)} AND {m(30)}")}"),
    ("S8 파서 수정 후 재해석(VALID 복귀, collected_at은 +2시간 유지)", f"SELECT c.* REPLACE (o.event_time AS event_time, 'raw' AS event_time_source, 'VALID' AS parse_status, o.level AS level, {NOW} AS stored_at) FROM {CUR("1")} AS c INNER JOIN (SELECT device_id, source, `offset`, event_time, level FROM oht.logs_scale WHERE {dev(60, 61)} AND {m(30)}) AS o USING (device_id, source, `offset`)"),
    ("S9 한 INSERT에 지연 도착 + 재해석·분 이동 + 재전송", " UNION ALL ".join([
        f"SELECT * REPLACE (concat(source, '.late2') AS source, {NOW} AS received_at, {NOW} AS stored_at) FROM {CUR(f"{dev(70, 74)} AND {m(5)}")}",
        f"SELECT * REPLACE (event_time + INTERVAL 1 MINUTE AS event_time, 'WARN' AS level, {NOW} AS stored_at) FROM {CUR(f"{dev(70, 74)} AND {m(6)}")}",
        f"SELECT * REPLACE ({NOW} AS received_at, {NOW} AS stored_at) FROM {CUR(f"{dev(70, 74)} AND {m(7)}")}"])),
]

out = {"base_rows": int(one(f"SELECT count() FROM {L}")), "steps": []}
def step(name):
    res = {"step": name}
    for n, v in V.items():
        _, secs, qids = v.recompute()
        _, tot = v.cost(qids)
        c = v.compare()
        res[n] = {"recompute_s": round(secs, 3), "read_rows": tot["read_rows"], **c}
        if n == "v2":   # 감사 한 번 돌린 뒤
            found, secs_a, st_a, _ = v.audit()
            res["v2_after_audit"] = {"found": found, "audit_s": round(secs_a, 3), "audit_read_rows": st_a["read_rows"],
                                      "audit_mem_mib": st_a["mem"] // 1048576, **v.compare()}
    out["steps"].append(res)
    print(json.dumps(res, ensure_ascii=False), flush=True)

step("기본 적재 후 최초 계산")
for name, sel in SCEN:
    n = int(one(f"SELECT count() FROM ({sel})"))
    run(f"INSERT INTO {L} {sel}", "scen")
    step(f"{name} [{n:,}줄]")
json.dump(out, open("phase_a.json", "w"), ensure_ascii=False, indent=1)
