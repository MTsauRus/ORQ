"""G단계: DSH-504 장비별 장기 추이. 30일 합성 장비 × 분 집계표(exp6.agg, 1,000대 × 43,200분)에서 장비 × 시간 롤업을 만들어 조회 지연 비교."""
import json
from harness import run, one, stats, size

J = "exp6"
out = {}
run(f"DROP TABLE IF EXISTS {J}.hour")
run(f"""CREATE TABLE {J}.hour (hour DateTime('UTC'), device_id LowCardinality(String), counts Map(String, UInt64), rows UInt64,
        version DateTime64(9, 'UTC')) ENGINE = ReplacingMergeTree(version) ORDER BY (device_id, hour)""")
q, s, _ = run(f"INSERT INTO {J}.hour SELECT toStartOfHour(minute) AS h, device_id, sumMap(counts), sum(rows), now64(9) FROM {J}.agg GROUP BY h, device_id", "h")
n, b = size(J, "hour")
out["장비×시간 롤업 생성"] = {"s": round(s, 1), "rows": n, "MiB": round(b / 1048576, 1)}
LV = "ARRAY JOIN mapKeys(counts) AS k, mapValues(counts) AS v"
QS = {
    "장비 1대 · 30일 · 시간별 level (agg 분)": f"SELECT toStartOfHour(minute) AS b, splitByChar('|', k)[2] AS l, sum(v) FROM {J}.agg FINAL {LV} WHERE device_id = 'S-0123' GROUP BY b, l",
    "장비 1대 · 30일 · 시간별 level (hour)": f"SELECT hour, splitByChar('|', k)[2] AS l, sum(v) FROM {J}.hour FINAL {LV} WHERE device_id = 'S-0123' GROUP BY hour, l",
    "장비 1대 · 30일 · 일별 type·level (hour)": f"SELECT toStartOfDay(hour) AS b, k, sum(v) FROM {J}.hour FINAL {LV} WHERE device_id = 'S-0123' GROUP BY b, k",
    "접두사 S-00(10대) · 30일 · 시간별 (agg 분)": f"SELECT toStartOfHour(minute) AS b, splitByChar('|', k)[2] AS l, sum(v) FROM {J}.agg FINAL {LV} WHERE startsWith(device_id, 'S-00') GROUP BY b, l",
    "접두사 S-00(10대) · 30일 · 시간별 (hour)": f"SELECT hour, splitByChar('|', k)[2] AS l, sum(v) FROM {J}.hour FINAL {LV} WHERE startsWith(device_id, 'S-00') GROUP BY hour, l",
    "접두사 S-0(100대) · 30일 · 장비별 일별 (hour)": f"SELECT device_id, toStartOfDay(hour) AS b, sum(rows) FROM {J}.hour FINAL WHERE startsWith(device_id, 'S-0') GROUP BY device_id, b",
    "전체 1,000대 · 30일 · 장비별 오류 상위 20 (hour)": f"SELECT device_id, sumIf(v, endsWith(k, '|ERROR') OR endsWith(k, '|FATAL')) AS e FROM {J}.hour FINAL {LV} GROUP BY device_id ORDER BY e DESC LIMIT 20",
    "장비 1대 · 최근 24시간 · 분별 (agg 분)": f"SELECT minute, k, v FROM {J}.agg FINAL {LV} WHERE device_id = 'S-0123' AND minute >= toDateTime('2026-10-26 00:00:00', 'UTC')",
}
for name, sql in QS.items():
    r = []
    for _ in range(5):
        qq, s, _ = run(sql + " FORMAT Null", "g"); r.append((s, qq))
    r.sort(); s, qq = r[2]; st = stats(qq)
    out[name] = {"ms": round(s * 1000), "read_rows": st["read_rows"], "mem_MiB": st["mem"] // 1048576}
    print(name, out[name], flush=True)
json.dump(out, open("phase_g.json", "w"), ensure_ascii=False, indent=1)
