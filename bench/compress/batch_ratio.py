"""BUF-301 오프라인 압축비 분석 — 캡처한 실제 요청 본문과 원문 파일로 "묶음 크기에 따라 압축비가 얼마나 달라지나"를 잰다.

Python 3.14 이상(표준 라이브러리 compression.zstd)이 필요하다. 입력은 data/scratch 아래에만 있고, 출력은 크기 · 비율 숫자뿐이다.

    python bench/compress/batch_ratio.py --capture /scratch/capture/s0-capture \
        --files live-5m=/scratch/runs/s0-capture/OHT-0001 --files backlog-60m=/scratch/backlog-template/OHT-0001 \
        --out /out/batch-ratio.json

1. 묶음별: 캡처한 요청 본문(해제 후 NDJSON)을 순서대로 k개씩 이어 붙여 gzip(6단계 = Fluent Bit 기본) · zstd(3단계 =
   Fluent Bit · Kafka 기본)로 압축한다. k=1이 실제 묶음(Flush 1 ≈ 1초)이고 k=2·5·10·30은 묶음을 그만큼 키웠을 때의 추정이다.
2. 원문 파일: 로그 파일 하나씩 통째로 압축한 비율(자리 (1) "원문 파일 압축비").
3. 봉투 부피: 같은 줄들이 원문 파일에서는 몇 바이트이고 HTTP 봉투(NDJSON)로는 몇 바이트인지.
"""

from __future__ import annotations

import argparse
import gzip
import json
import pathlib
import statistics
from compression import zstd


def gz(b: bytes) -> int:
    return len(gzip.compress(b, compresslevel=6, mtime=0))


def zs(b: bytes, level: int = 3) -> int:
    return len(zstd.compress(b, level=level))


def windows(bodies: list[bytes], k: int) -> dict:
    groups = [b"".join(bodies[i:i + k]) for i in range(0, len(bodies) - k + 1, k)]
    plain = sum(len(g) for g in groups)
    g = [gz(x) for x in groups]
    z = [zs(x) for x in groups]
    per = sorted(len(x) / c for x, c in zip(groups, g))
    return {
        "k": k, "batches": len(groups), "mean_inflated": round(plain / len(groups), 1),
        "gzip6_ratio": round(plain / sum(g), 3), "zstd3_ratio": round(plain / sum(z), 3),
        "gzip6_mean_wire": round(sum(g) / len(groups), 1), "zstd3_mean_wire": round(sum(z) / len(groups), 1),
        "gzip6_ratio_p10_p50_p90": [round(per[int(len(per) * q)], 2) for q in (0.1, 0.5, 0.9)] if per else None,
    }


def files(root: pathlib.Path) -> dict:
    raw = gzs = zss = zs19 = lines = 0
    for f in sorted(root.rglob("*.jsonl")):
        b = f.read_bytes()
        raw += len(b)
        lines += b.count(b"\n")
        gzs += gz(b)
        zss += zs(b)
        zs19 += zs(b, 19)
    return {"files": len(list(root.rglob("*.jsonl"))), "lines": lines, "raw_bytes": raw,
            "raw_bytes_per_line": round(raw / lines, 1) if lines else None,
            "gzip6_ratio": round(raw / gzs, 3) if gzs else None, "zstd3_ratio": round(raw / zss, 3) if zss else None,
            "zstd19_ratio": round(raw / zs19, 3) if zs19 else None}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--capture", required=True, help="capture_sink.py 출력 폴더(bodies/ · requests.jsonl)")
    ap.add_argument("--files", action="append", default=[], help="이름=원문 파일 폴더(장비 폴더). 여러 번")
    ap.add_argument("--out")
    a = ap.parse_args()

    cap = pathlib.Path(a.capture)
    bodies = [p.read_bytes() for p in sorted((cap / "bodies").glob("req-*.ndjson"))]
    reqs = [json.loads(x) for x in (cap / "requests.jsonl").read_text().splitlines() if x.strip()]
    lines = [r["lines"] for r in reqs]
    out = {
        "requests": len(bodies),
        "lines": sum(lines),
        "lines_per_request_mean": round(statistics.mean(lines), 1),
        "lines_per_request_p10_p50_p90": [sorted(lines)[int(len(lines) * q)] for q in (0.1, 0.5, 0.9)],
        "inflated_bytes": sum(len(b) for b in bodies),
        "inflated_bytes_per_line": round(sum(len(b) for b in bodies) / sum(lines), 1),
        "windows": [windows(bodies, k) for k in (1, 2, 5, 10, 30)],
        "files": {f.split("=", 1)[0]: files(pathlib.Path(f.split("=", 1)[1])) for f in a.files},
    }
    text = json.dumps(out, ensure_ascii=False, indent=2)
    if a.out:
        pathlib.Path(a.out).write_text(text + "\n", encoding="utf-8")
    print(text)


if __name__ == "__main__":
    main()
