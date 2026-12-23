"""C단계: 규모. 가짜 7,176만 행(장비 2,000대 × 60분)에서 변형별 적재 부담 · 저장 · 한 주기 재계산 · 분 이동 처리 · 감사 비용,
그리고 30일 규모(1,000대 × 43,200분) 합성 집계표에서 DSH-504/505 조회 지연."""
import json, statistics, time
from harness import Variant, setup, run, one, rows, stats, size

out = {}
def load(db, variants, label):
    setup(db, variants)
    q, secs, _ = run(f"INSERT INTO {db}.logs SELECT * FROM oht.logs_scale SETTINGS max_insert_threads = 4", "load")
    st = stats(q)
    out[f"적재 {label}"] = {"s": round(secs, 1), "written_rows": st["written_rows"]}
    print(label, round(secs, 1), flush=True)

# 1) 적재 부담: 원본만 / v0(=E3) / v1(+ident) — 각각 따로
load("exp4n", [], "원본만")
load("exp4a", [Variant("exp4a", "v0")], "v0 슬림+표시")
load("exp4b", [Variant("exp4b", "v1", repair="ident")], "v1 슬림+표시+식별자 이력")
run("DROP DATABASE exp4n"); run("DROP DATABASE exp4a")

# 2) 같은 원본에 v0 · v1 · v2를 붙여 규모 비용 측정(v3는 v0와 구조가 같아 비용 동일)
DB = "exp5"
V = {"v0": Variant(DB, "v0"), "v1": Variant(DB, "v1", repair="ident"), "v2": Variant(DB, "v2")}
setup(DB, V.values())
run(f"INSERT INTO {DB}.logs SELECT * FROM oht.logs_scale SETTINGS max_insert_threads = 4", "load")
for n, v in V.items():
    _, secs, qids = v.recompute()
    out[f"{n} 최초 전체 계산"] = {"s": round(secs, 1), **v.cost(qids)[1]}
    print(n, "init", round(secs, 1), flush=True)
time.sleep(6)
for n, v in V.items():   # 최초 계산 뒤 남은 표시 정리
    v.recompute()

T1 = one(f"SELECT toString(max(event_time)) FROM {DB}.logs")
def cycle(label, sel):
    n_rows = int(one(f"SELECT count() FROM ({sel})"))
    run(f"INSERT INTO {DB}.logs {sel}", "cyc")
    res = {"rows": n_rows}
    for n, v in V.items():
        _, secs, qids = v.recompute()
        per, tot = v.cost(qids)
        res[n] = {"s": round(secs, 3), "read_rows": tot["read_rows"], "read_MiB": tot["read_bytes"] // 1048576,
                  "mem_MiB": tot["mem_peak"] // 1048576, "단계별_read": {k: s["read_rows"] for k, s in per.items()}}
    out[label] = res
    print(label, json.dumps(res, ensure_ascii=False), flush=True)

# 3) 한 주기: 운영 속도 10초분 분량을 새 분으로
NEW = (f"SELECT * REPLACE (concat(source, '.c') AS source, event_time + INTERVAL 61 MINUTE AS event_time, "
       f"collected_at + INTERVAL 61 MINUTE AS collected_at, now64(3) AS received_at, now64(3) AS stored_at) "
       f"FROM (SELECT * FROM oht.logs_scale WHERE device_id < 'S-1000' AND event_time >= toDateTime64('{T1}', 3, 'UTC') - INTERVAL 15 SECOND "
       f"AND event_time < toDateTime64('{T1}', 3, 'UTC') - INTERVAL 5 SECOND)")
for i in range(3):
    cycle(f"주기{i + 1} 새 줄 10초분", NEW.replace("'.c'", f"'.c{i}'"))
# 4) 분 이동 1만 줄(장비 50대 흩어짐) / 재전송 6만 줄
MOVE = (f"SELECT * REPLACE (event_time - INTERVAL 13 MINUTE AS event_time, now64(3) AS stored_at) FROM "
        f"(SELECT * FROM {DB}.logs FINAL WHERE device_id BETWEEN 'S-0500' AND 'S-0549' AND `offset` % 180 = 0)")
cycle("분 이동(장비 50대)", MOVE)
RESEND = (f"SELECT * REPLACE (now64(3) AS received_at, now64(3) AS stored_at) FROM (SELECT * FROM {DB}.logs FINAL "
          f"WHERE device_id < 'S-0020' AND event_time >= toDateTime64('{T1}', 3, 'UTC') - INTERVAL 30 MINUTE AND event_time < toDateTime64('{T1}', 3, 'UTC') - INTERVAL 25 MINUTE)")
cycle("재전송(20대 × 5분)", RESEND)
for n, v in V.items():
    out[f"{n} 정확성(주기 · 이동 · 재전송 뒤)"] = v.compare()
# 5) 감사(v2) 비용: 전체 한 번(메모리 상한 12GB) — 실패하면 그 사실을 기록
try:
    found, secs_a, st_a, _ = V["v2"].audit()
    out["v2 감사 전체 1회"] = {"found": found, "s": round(secs_a, 1), "read_rows": st_a["read_rows"], "mem_MiB": st_a["mem"] // 1048576}
except Exception as e:
    out["v2 감사 전체 1회"] = {"error": str(e)[:300]}
out["v2 정확성(감사 뒤)"] = V["v2"].compare()
print("audit", out["v2 감사 전체 1회"], flush=True)
# 6) 저장
for t in ["logs"] + V["v0"].tables() + V["v1"].tables():
    n, b = size(DB, t)
    out.setdefault("저장", {})[t] = {"rows": n, "MiB": round(b / 1048576, 1), "B_per_row": round(b / n, 2) if n else None}

# 7) 30일 규모 합성 집계표(1,000대 × 30일 × 분, 칸마다 type|level 10종) — 조회 지연
J = "exp6"
run(f"DROP DATABASE IF EXISTS {J}"); run(f"CREATE DATABASE {J}")
run(f"CREATE TABLE {J}.agg AS {DB}.v1_agg"); run(f"CREATE TABLE {J}.fleet AS {DB}.v1_fleet")
KEYS = "['MOT|INFO','MOT|WARN','RFID|INFO','RFID|WARN','RFID|ERROR','NET|INFO','NET|ERROR','UI|INFO','BAT|INFO','BAT|FATAL']"
q, secs, _ = run(f"""INSERT INTO {J}.agg SELECT toDateTime('2026-09-27 00:00:00', 'UTC') + INTERVAL intDiv(number, 1000) MINUTE AS minute,
        concat('S-', leftPad(toString(number % 1000), 4, '0')) AS device_id,
        mapFromArrays({KEYS}, arrayMap(i -> toUInt64(cityHash64(number, i) % 400), range(10))) AS counts,
        arraySum(mapValues(counts)), 0, 0, toDateTime64(minute, 3, 'UTC'), now64(9)
        FROM numbers(43200000) SETTINGS max_insert_threads = 4""", "j30")
out["30일 합성 집계표 생성"] = {"s": round(secs, 1)}
run(f"INSERT INTO {J}.fleet SELECT minute, sumMap(counts), sum(rows), now64(9) FROM {J}.agg GROUP BY minute")
for t in ("agg", "fleet"):
    n, b = size(J, t)
    out.setdefault("30일 저장", {})[t] = {"rows": n, "MiB": round(b / 1048576, 1)}
QS = {
    "DSH-504 30일 전체 · 시간 버킷 · level별 (fleet)": f"SELECT toStartOfHour(minute) AS b, splitByChar('|', k)[2] AS level, sum(v) FROM {J}.fleet FINAL ARRAY JOIN mapKeys(counts) AS k, mapValues(counts) AS v GROUP BY b, level",
    "DSH-504 30일 전체 · 일 버킷 · type·level별 (fleet)": f"SELECT toStartOfDay(minute) AS b, k, sum(v) FROM {J}.fleet FINAL ARRAY JOIN mapKeys(counts) AS k, mapValues(counts) AS v GROUP BY b, k",
    "DSH-504 30일 전체 · 시간 버킷 (agg 직접)": f"SELECT toStartOfHour(minute) AS b, splitByChar('|', k)[2] AS level, sum(v) FROM {J}.agg FINAL ARRAY JOIN mapKeys(counts) AS k, mapValues(counts) AS v GROUP BY b, level",
    "DSH-504 30일 장비 접두사 S-00 · 시간 버킷 (agg)": f"SELECT toStartOfHour(minute) AS b, splitByChar('|', k)[2] AS level, sum(v) FROM {J}.agg FINAL ARRAY JOIN mapKeys(counts) AS k, mapValues(counts) AS v WHERE startsWith(device_id, 'S-00') GROUP BY b, level",
    "DSH-504 최근 24시간 · 분 버킷 (fleet)": f"SELECT minute, k, v FROM {J}.fleet FINAL ARRAY JOIN mapKeys(counts) AS k, mapValues(counts) AS v WHERE minute >= toDateTime('2026-10-26 00:00:00', 'UTC')",
    "DSH-505 최근 15분 장비별 (agg)": f"SELECT device_id, sum(rows), sum(errors), sum(warns), max(last_received) FROM {J}.agg FINAL WHERE minute >= toDateTime('2026-10-26 23:45:00', 'UTC') GROUP BY device_id",
}
for name, sql in QS.items():
    r = []
    for _ in range(5):
        qq, s, _ = run(sql + " FORMAT Null", "lat30"); r.append((s, qq))
    r.sort(); s, qq = r[2]; st = stats(qq)
    out.setdefault("30일 조회(5회 중앙값)", {})[name] = {"ms": round(s * 1000), "read_rows": st["read_rows"], "mem_MiB": st["mem"] // 1048576}
    print(name, round(s * 1000), flush=True)
json.dump(out, open("phase_c.json", "w"), ensure_ascii=False, indent=1)
print(json.dumps(out, ensure_ascii=False, indent=1))
