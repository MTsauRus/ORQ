"""ClickHouse 동작 두 가지를 가짜 행 몇 줄로 확인한다(격리 DB `probe_schema`를 만들고 지운다).

1) ReplacingMergeTree는 '같은 파티션 안에서 정렬 키가 같은 행'만 하나로 합친다.
   같은 식별자(device_id, source, offset)의 줄이 다시 적재될 때 event_time · type이 달라지면,
   기준선 키(device_id, source, offset · 무파티션)와 팀 초안 같은 키(날짜 파티션 + 5분 · type · event_time 포함)에서 FINAL 결과가 어떻게 다른가.
2) ALTER … MATERIALIZE COLUMN으로 해석 열을 다시 계산하면 INSERT 기반 MV(사전 집계)에 반영되는가. 정렬 키 열도 다시 계산할 수 있는가.
"""
import json
from harness import run, one, rows

DB = "probe_schema"
out = {}
def q(sql):
    return run(sql, "schema")

q(f"DROP DATABASE IF EXISTS {DB}"); q(f"CREATE DATABASE {DB}")
COLS = "device_id String, source String, `offset` UInt64, event_time DateTime64(3, 'UTC'), type LowCardinality(String), level LowCardinality(String)"
q(f"CREATE TABLE {DB}.baseline ({COLS}) ENGINE = ReplacingMergeTree ORDER BY (device_id, source, `offset`)")
q(f"""CREATE TABLE {DB}.draft_like ({COLS}) ENGINE = ReplacingMergeTree PARTITION BY toDate(event_time)
      ORDER BY (device_id, toStartOfFiveMinutes(event_time), type, event_time, source, `offset`)""")
# 같은 식별자 3줄을 처음 적재 → 다시 적재(① 그대로 ② event_time 10분 뒤 ③ type 변경 + 날짜가 바뀌는 시각)
first = "('S-0001', 'RUN1/S-0001/SIDEA/SIDEA_1.jsonl', {o}, toDateTime64('2026-10-27 23:58:00', 3, 'UTC'), 'MOT/PASS', 'INFO')"
again = ["('S-0001', 'RUN1/S-0001/SIDEA/SIDEA_1.jsonl', 0, toDateTime64('2026-10-27 23:58:00', 3, 'UTC'), 'MOT/PASS', 'INFO')",
         "('S-0001', 'RUN1/S-0001/SIDEA/SIDEA_1.jsonl', 64, toDateTime64('2026-10-28 00:08:00', 3, 'UTC'), 'MOT/PASS', 'INFO')",
         "('S-0001', 'RUN1/S-0001/SIDEA/SIDEA_1.jsonl', 128, toDateTime64('2026-10-28 00:01:00', 3, 'UTC'), 'MOT/PASS_FIX', 'WARN')"]
for t in ("baseline", "draft_like"):
    q(f"INSERT INTO {DB}.{t} VALUES " + ", ".join(first.format(o=o) for o in (0, 64, 128)))
    q(f"INSERT INTO {DB}.{t} VALUES " + ", ".join(again))
    q(f"OPTIMIZE TABLE {DB}.{t} FINAL")
    out[f"1) {t}"] = {
        "물리 행(병합 뒤)": int(one(f"SELECT count() FROM {DB}.{t}")),
        "FINAL 행": int(one(f"SELECT count() FROM {DB}.{t} FINAL")),
        "FINAL 고유 식별자": int(one(f"SELECT uniqExact(device_id, source, `offset`) FROM {DB}.{t} FINAL")),
        "파티션 수": int(one(f"SELECT uniqExact(partition) FROM system.parts WHERE database = '{DB}' AND table = '{t}' AND active")),
    }

# 2) MATERIALIZED 열 재계산과 MV
q(f"""CREATE TABLE {DB}.dbparse (device_id String, source String, `offset` UInt64, raw String,
      level LowCardinality(String) MATERIALIZED JSONExtractString(raw, 'lvl'),
      type LowCardinality(String) MATERIALIZED JSONExtractString(raw, 'ev'))
      ENGINE = ReplacingMergeTree ORDER BY (device_id, type, source, `offset`)""")
q(f"CREATE TABLE {DB}.agg (level LowCardinality(String), n UInt64) ENGINE = SummingMergeTree ORDER BY level")
q(f"CREATE MATERIALIZED VIEW {DB}.agg_mv TO {DB}.agg AS SELECT level, count() AS n FROM {DB}.dbparse GROUP BY level")
q(f"""INSERT INTO {DB}.dbparse (device_id, source, `offset`, raw) VALUES
      ('S-0002', 'RUN1/S-0002/SIDEA/SIDEA_1.jsonl', 0, '{{"lvl":"INFO","alt":"ERROR","ev":"PASS","ev2":"PASS_FIX"}}'),
      ('S-0002', 'RUN1/S-0002/SIDEA/SIDEA_1.jsonl', 64, '{{"lvl":"INFO","alt":"ERROR","ev":"PASS","ev2":"PASS_FIX"}}')""")
before = {"원본 level": rows(f"SELECT level, count() FROM {DB}.dbparse FINAL GROUP BY level"), "집계": rows(f"SELECT level, sum(n) FROM {DB}.agg GROUP BY level")}
# 해석 규칙 변경: level을 다른 키에서 읽도록 바꾸고 기존 행에 다시 계산
q(f"ALTER TABLE {DB}.dbparse MODIFY COLUMN level LowCardinality(String) MATERIALIZED JSONExtractString(raw, 'alt')")
q(f"ALTER TABLE {DB}.dbparse MATERIALIZE COLUMN level SETTINGS mutations_sync = 2")
after = {"원본 level": rows(f"SELECT level, count() FROM {DB}.dbparse FINAL GROUP BY level"), "집계": rows(f"SELECT level, sum(n) FROM {DB}.agg GROUP BY level")}
out["2) MATERIALIZE COLUMN 전"] = before
out["2) MATERIALIZE COLUMN 후"] = after
# 정렬 키 열(type)의 식을 바꾸거나 다시 계산할 수 있는가
for label, sql in (("정렬 키 열 식 변경", f"ALTER TABLE {DB}.dbparse MODIFY COLUMN type LowCardinality(String) MATERIALIZED JSONExtractString(raw, 'ev2')"),
                   ("정렬 키 열 재계산", f"ALTER TABLE {DB}.dbparse MATERIALIZE COLUMN type SETTINGS mutations_sync = 2")):
    try:
        q(sql); out[f"2) {label}"] = "허용됨"
    except Exception as e:
        body = getattr(e, "read", lambda: b"")().decode(errors="replace")
        out[f"2) {label}"] = "거부: " + (body.split("(version")[0].strip()[:200] or str(e)[:200])
out["2) 정렬 키 열 시도 뒤 type 값"] = rows(f"SELECT type, count() FROM {DB}.dbparse FINAL GROUP BY type")
q(f"DROP DATABASE {DB}")
print(json.dumps(out, ensure_ascii=False, indent=1))
json.dump(out, open("probe_schema_issues.json", "w"), ensure_ascii=False, indent=1)
