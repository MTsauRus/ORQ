"""E단계: 개선안별 효과(가짜 7,176만 행). b0=v1, b1=+I2, b2=+I2+I3, b3=+I2+I3+I1(+블록 순서 보정), b3c=b3 + I4(최초 계산 분할)."""
import json, time
from harness import run, one, rows, stats, size
from harness2 import V1b, setup2

DB = "exp9"
V = {"b0 v1": V1b(DB, "b0"),
     "b1 +I2": V1b(DB, "b1", once=True),
     "b2 +I2+I3": V1b(DB, "b2", once=True, opt=True),
     "b3 +I2+I3+I1": V1b(DB, "b3", once=True, opt=True, hw=True, tiebreak=True),
     "b3c +I4": V1b(DB, "b3c", once=True, opt=True, hw=True, tiebreak=True)}
setup2(DB, V.values())
out = {}
q, secs, _ = run(f"INSERT INTO {DB}.logs SELECT * FROM oht.logs_scale SETTINGS max_insert_threads = 4", "load")
out["적재(MV 5벌 동시)"] = round(secs, 1)
print("load", secs, flush=True)

for n, v in V.items():
    try:
        if n.startswith("b3c"):
            chunks = [(f"S-{a:04d}", f"S-{a + 99:04d}") for a in range(0, 2000, 100)]
            secs, qs = v.initial_chunked(chunks)
            _, tot = v.cost(qs)
        else:
            _, secs, q = v.recompute()
            _, tot = v.cost(q)
        out[f"{n} 최초 계산"] = {"s": round(secs, 1), "read_rows": tot["read_rows"], "mem_peak_MiB": tot["mem_peak_MiB"]}
    except Exception as e:
        out[f"{n} 최초 계산"] = {"error": str(e)[:200]}
    print(n, out[f"{n} 최초 계산"], flush=True)
time.sleep(6)
for v in V.values():
    v.recompute()

T1 = one(f"SELECT toString(max(event_time)) FROM {DB}.logs")
def cycle(label, sel):
    n_rows = int(one(f"SELECT count() FROM ({sel})"))
    run(f"INSERT INTO {DB}.logs {sel}", "cyc")
    res = {"rows": n_rows}
    for n, v in V.items():
        _, secs, q = v.recompute()
        per, tot = v.cost(q)
        res[n] = {"s": round(secs, 3), "read_rows": tot["read_rows"], "mem_MiB": tot["mem_peak_MiB"],
                  "lookup_read": sum(per[k]["read_rows"] for k in ("stale", "tomb", "tombcells") if k in per)}
    out[label] = res
    print(label, json.dumps(res, ensure_ascii=False), flush=True)

# 운영 목표 초당 6만 줄 × 10초 ≈ 60만 줄: 기존 파일 뒤에 이어 붙는 새 줄(같은 source, 더 큰 offset)
for i in range(3):
    cycle(f"주기{i + 1} 이어 쓰기 새 줄 10초분(6만/초 기준)",
          f"""SELECT * REPLACE (`offset` + {(i + 1) * 10_000_000_000} AS `offset`, event_time + INTERVAL {61 + i} MINUTE AS event_time,
                 collected_at + INTERVAL {61 + i} MINUTE AS collected_at, now64(3) AS received_at, now64(3) AS stored_at)
              FROM (SELECT * FROM oht.logs_scale WHERE event_time >= toDateTime64('{T1}', 3, 'UTC') - INTERVAL 30 SECOND)""")
cycle("분 이동 4만 줄(장비 50대)", f"""SELECT * REPLACE (event_time - INTERVAL 13 MINUTE AS event_time, now64(3) AS stored_at)
      FROM (SELECT * FROM {DB}.logs FINAL WHERE device_id BETWEEN 'S-0500' AND 'S-0549' AND `offset` % 180 = 0)""")
cycle("재전송 6만 줄(20대 × 5분)", f"""SELECT * REPLACE (now64(3) AS received_at, now64(3) AS stored_at)
      FROM (SELECT * FROM {DB}.logs FINAL WHERE device_id < 'S-0020' AND event_time >= toDateTime64('{T1}', 3, 'UTC') - INTERVAL 30 MINUTE
            AND event_time < toDateTime64('{T1}', 3, 'UTC') - INTERVAL 25 MINUTE)""")
for n, v in V.items():
    out[f"{n} 정확성"] = v.compare()
    print(n, out[f"{n} 정확성"], flush=True)
for n, v in V.items():
    out.setdefault("저장", {})[n] = {t: dict(zip(("rows", "MiB"), (size(DB, t)[0], round(size(DB, t)[1] / 1048576, 1)))) for t in v.tables()}

# 장비 × 시간 롤업 유지 비용: b3의 마지막 재계산이 건드린 칸의 (시간, 장비)만 다시 만든다
b3 = V["b3 +I2+I3+I1"]
run(f"""CREATE TABLE {DB}.b3_hour (hour DateTime('UTC'), device_id LowCardinality(String), counts Map(String, UInt64), rows UInt64,
        version DateTime64(9, 'UTC')) ENGINE = ReplacingMergeTree(version) ORDER BY (device_id, hour)""")
qh, sh, _ = run(f"INSERT INTO {DB}.b3_hour SELECT toStartOfHour(minute) AS h, device_id, sumMap(counts), sum(rows), now64(9) FROM {DB}.b3_agg FINAL GROUP BY h, device_id", "hourinit")
out["장비×시간 롤업 최초 생성"] = {"s": round(sh, 2), **{k: v for k, v in stats(qh).items() if k in ("read_rows", "written_rows")}}
rid = b3.log[-1]["rid"]
qh, sh, _ = run(f"""INSERT INTO {DB}.b3_hour SELECT toStartOfHour(minute) AS h, device_id, sumMap(counts), sum(rows), now64(9) FROM {DB}.b3_agg FINAL
        WHERE (toStartOfHour(minute), device_id) IN (SELECT DISTINCT toStartOfHour(minute), device_id FROM {DB}.b3_run_cells WHERE run_id = '{rid}')
        GROUP BY h, device_id""", "hourinc")
out["장비×시간 롤업 한 주기 갱신(마지막 재계산 칸)"] = {"s": round(sh, 3), **{k: v for k, v in stats(qh).items() if k in ("read_rows", "written_rows")}}
json.dump(out, open("phase_e.json", "w"), ensure_ascii=False, indent=1)
print(json.dumps(out, ensure_ascii=False, indent=1))
