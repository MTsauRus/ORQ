"""BUF-302 파티션 쏠림 계산 — Kafka 기본 파티셔너(murmur2)로 장비 ID가 몇 번 파티션에 가는지 그대로 계산한다.

key가 있는 레코드의 파티션 = toPositive(murmur2(key bytes)) % 파티션 수 (kafka-clients BuiltInPartitioner).
장비마다 초당 줄 수가 같다고 두면 파티션 부하 = 그 파티션에 배정된 장비 수다. 저장 워커가 W명이면 파티션을
나눠 맡으므로(기본 range 배정: 앞에서부터 연속 덩어리) 워커 부하도 계산한다.

    python bench/queue/partition_skew.py --devices 1000 2000 --partitions 12 24 48 --workers 4 8
    python bench/queue/partition_skew.py --check-health queue-final.json --check-load bench/results/buf302/v1

--check-*: 실측 토픽의 파티션별 끝 offset(health queue.partitionStates)과 load.py가 보낸 장비별 줄 수로 계산한 값이
정확히 같은지 본다(계산이 실제 파티셔너와 같다는 확인. 재전송이 없던 새 토픽이어야 한다).
"""

from __future__ import annotations

import argparse
import json
import pathlib
import statistics
import sys
from collections import Counter, defaultdict

MASK = 0xFFFFFFFF


def murmur2(data: bytes) -> int:
    """org.apache.kafka.common.utils.Utils.murmur2를 그대로 옮긴 것(32비트 부호 없는 값으로 반환)."""
    length = len(data)
    m, r = 0x5BD1E995, 24
    h = (0x9747B28C ^ length) & MASK
    for i in range(length // 4):
        k = int.from_bytes(data[i * 4:i * 4 + 4], "little")
        k = (k * m) & MASK
        k ^= k >> r
        k = (k * m) & MASK
        h = (h * m) & MASK
        h ^= k
    rest = length % 4
    base = length & ~3
    if rest == 3:
        h ^= data[base + 2] << 16
    if rest >= 2:
        h ^= data[base + 1] << 8
    if rest >= 1:
        h ^= data[base]
        h = (h * m) & MASK
    h ^= h >> 13
    h = (h * m) & MASK
    h ^= h >> 15
    return h


def partition(key: str, partitions: int) -> int:
    return (murmur2(key.encode()) & 0x7FFFFFFF) % partitions


def range_assign(partitions: int, workers: int) -> list[list[int]]:
    """RangeAssignor: 파티션을 워커 수로 나눠 앞 워커부터 하나씩 더 준다."""
    per, extra = divmod(partitions, workers)
    out, start = [], 0
    for w in range(workers):
        n = per + (1 if w < extra else 0)
        out.append(list(range(start, start + n)))
        start += n
    return out


def device_ids(n: int, prefix: str, first: int) -> list[str]:
    return [f"{prefix}{i:04d}" for i in range(first, first + n)]


def table(devices: list[int], partitions: list[int], workers: list[int], prefix: str, first: int) -> None:
    print("| 장비 | 파티션 | 파티션당 장비 최소 / 평균 / 최대 | 최대 ÷ 평균 | 빈 파티션 | " +
          " | ".join(f"워커 {w}명 최대 ÷ 평균" for w in workers) + " |")
    print("|---|---|---|---|---|" + "---|" * len(workers))
    for n in devices:
        ids = device_ids(n, prefix, first)
        for p in partitions:
            counts = Counter(partition(k, p) for k in ids)
            load = [counts.get(i, 0) for i in range(p)]
            mean = statistics.fmean(load)
            cells = []
            for w in workers:
                per_worker = [sum(load[i] for i in part) for part in range_assign(p, min(w, p))]
                cells.append(f"{max(per_worker) / statistics.fmean(per_worker):.2f}")
            print(f"| {n:,} | {p} | {min(load)} / {mean:.1f} / {max(load)} | {max(load) / mean:.2f} | "
                  f"{load.count(0)} | " + " | ".join(cells) + " |")


def check(health_path: pathlib.Path, load_dir: pathlib.Path, prefix: str) -> int:
    h = json.loads(health_path.read_text(encoding="utf-8"))
    q = h["components"]["queue"]["details"] if "components" in h else h
    states = q["partitionStates"]
    p = len(states)
    lines_per_device: dict[str, int] = defaultdict(int)
    with open(load_dir / "accepted.tsv", encoding="utf-8") as f:
        next(f)
        for line in f:
            device, _source, _first, n = line.rstrip("\n").split("\t")
            lines_per_device[device] += int(n)
    predicted = [0] * p
    for device, n in lines_per_device.items():
        predicted[partition(device, p)] += n
    observed = [s["end"] - s["start"] for s in sorted(states, key=lambda s: s["partition"])]
    ok = predicted == observed
    print(json.dumps({"partitions": p, "devices": len(lines_per_device), "match": ok,
                      "predicted": predicted, "observed": observed}, ensure_ascii=False))
    return 0 if ok else 1


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--devices", type=int, nargs="+", default=[1000, 2000])
    ap.add_argument("--partitions", type=int, nargs="+", default=[12, 24, 48])
    ap.add_argument("--workers", type=int, nargs="+", default=[4, 8])
    ap.add_argument("--prefix", default="OHT-")
    ap.add_argument("--first-device", type=int, default=1)
    ap.add_argument("--check-health")
    ap.add_argument("--check-load")
    args = ap.parse_args()
    if args.check_health:
        return check(pathlib.Path(args.check_health), pathlib.Path(args.check_load), args.prefix)
    table(args.devices, args.partitions, args.workers, args.prefix, args.first_device)
    return 0


if __name__ == "__main__":
    sys.exit(main())
