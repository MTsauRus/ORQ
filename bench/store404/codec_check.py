"""E단계 뒤 추가 확인: 블록 안 순서 보정(seq에 줄 번호 ns를 더함)으로 커진 seq 열을 열 코덱으로 줄일 수 있는가.
phase_e.py가 남긴 exp9.b3_slim · exp9.b3_ident를 같은 내용으로 복사해 코덱만 바꾸고 OPTIMIZE FINAL 뒤 압축 크기를 비교한다."""
import json
from harness import run, one, rows

DB = "exp9"
out = {}
def mib(table, column=None):
    if column:
        return float(one(f"SELECT round(sum(data_compressed_bytes) / 1048576, 1) FROM system.columns WHERE database = '{DB}' AND table = '{table}' AND name = '{column}'"))
    return float(one(f"SELECT round(sum(data_compressed_bytes) / 1048576, 1) FROM system.parts WHERE database = '{DB}' AND table = '{table}' AND active"))

for t in ("b2_slim", "b2_ident", "b3_slim", "b3_ident"):
    out[f"{t} (코덱 기본값)"] = {"total_MiB": mib(t), "seq_MiB": mib(t, "seq"), "offset_MiB": mib(t, "offset")}
CASES = {
    "seq Delta+ZSTD(1)": {"seq": "DateTime64(9, 'UTC') CODEC(Delta, ZSTD(1))"},
    "seq DoubleDelta+ZSTD(1)": {"seq": "DateTime64(9, 'UTC') CODEC(DoubleDelta, ZSTD(1))"},
    "seq DoubleDelta + offset Delta (ZSTD(1))": {"seq": "DateTime64(9, 'UTC') CODEC(DoubleDelta, ZSTD(1))", "`offset`": "UInt64 CODEC(Delta, ZSTD(1))"},
}
for label, cols in CASES.items():
    for t in ("b3_slim", "b3_ident"):
        n = f"{t}_codec"
        run(f"DROP TABLE IF EXISTS {DB}.{n}")
        run(f"CREATE TABLE {DB}.{n} AS {DB}.{t}")
        for c, typ in cols.items():
            run(f"ALTER TABLE {DB}.{n} MODIFY COLUMN {c} {typ}")
        run(f"INSERT INTO {DB}.{n} SELECT * FROM {DB}.{t} SETTINGS max_insert_threads = 4")
        run(f"OPTIMIZE TABLE {DB}.{n} FINAL")
        out[f"{t} · {label}"] = {"total_MiB": mib(n), "seq_MiB": mib(n, "seq"), "offset_MiB": mib(n, "offset")}
        run(f"DROP TABLE {DB}.{n}")
        print(label, t, out[f"{t} · {label}"], flush=True)
json.dump(out, open("codec_check.json", "w"), ensure_ascii=False, indent=1)
