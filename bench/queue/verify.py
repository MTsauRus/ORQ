"""BUF-302 identity 대조 — load.py가 200을 받은 줄 집합과 ClickHouse FINAL에 저장된 줄 집합을 맞춘다.

건수만 비교하면 누락과 중복이 상쇄될 수 있어 (장비, source, offset) 집합으로 비교한다(QA-902 방식).
  누락              = 200을 받았는데 저장 안 된 줄          → 0이어야 한다
  논리 중복          = FINAL 결과에 같은 identity가 2행 이상 → 0이어야 한다
  수락 전 저장       = 200을 못 받았는데 저장된 줄(503 전에 일부가 Kafka에 들어간 경우 등). 유실이 아니다
  물리 중복          = FINAL 없이 센 행 − 논리 행(병합 전 재전송 · 재소비 흔적). 따로 센다

    python bench/queue/verify.py --load-dir bench/results/buf302/v2 [--clickhouse http://127.0.0.1:18123] [--wait 600]
"""

from __future__ import annotations

import argparse
import json
import pathlib
import sys
import time
import urllib.parse
import urllib.request
from collections import defaultdict


def ch(url: str, user: str, password: str, sql: str, **params: str) -> str:
    q = {"user": user, "password": password, "database": "oht"}
    q.update({f"param_{k}": v for k, v in params.items()})
    req = urllib.request.Request(f"{url}/?{urllib.parse.urlencode(q)}", data=sql.encode(), method="POST")
    with urllib.request.urlopen(req, timeout=300) as r:
        return r.read().decode()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--load-dir", required=True)
    ap.add_argument("--clickhouse", default="http://127.0.0.1:18123")
    ap.add_argument("--ch-user", default="oht")
    ap.add_argument("--ch-password", default="oht_local_dev")
    ap.add_argument("--wait", type=float, default=600, help="논리 건수가 수락 건수에 닿을 때까지 기다리는 최대 초")
    ap.add_argument("--settle", type=float, default=60,
                    help="건수가 이 초 동안 그대로면 더 기다리지 않는다(유실 시나리오에서 끝까지 기다리지 않게)")
    args = ap.parse_args()

    d = pathlib.Path(args.load_dir)
    summary = json.loads((d / "summary.json").read_text(encoding="utf-8"))
    run, step = summary["run"], summary["line_bytes"] + 1
    expected: dict[str, set[int]] = defaultdict(set)
    with open(d / "accepted.tsv", encoding="utf-8") as f:
        next(f)
        for line in f:
            device, _source, first, n = line.rstrip("\n").split("\t")
            expected[device].update(range(int(first), int(first) + int(n)))
    total_expected = sum(len(v) for v in expected.values())
    like = run + "/%"

    def logical() -> int:
        """-1 = ClickHouse에 아직 닿지 않음(막 다시 띄운 직후)."""
        try:
            return int(ch(args.clickhouse, args.ch_user, args.ch_password,
                          "SELECT count() FROM logs FINAL WHERE source LIKE {p:String}", p=like).strip())
        except OSError:
            return -1

    started = time.monotonic()
    n = logical()
    last_change, last_n = time.monotonic(), n
    while n < total_expected and time.monotonic() - started < args.wait:
        time.sleep(2)
        n = logical()
        if n != last_n:
            last_change, last_n = time.monotonic(), n
        elif n >= 0 and time.monotonic() - last_change > args.settle:
            break
    waited = time.monotonic() - started

    stored: dict[str, list[int]] = defaultdict(list)
    tsv = ch(args.clickhouse, args.ch_user, args.ch_password,
             "SELECT device_id, toUInt64(`offset`) FROM logs FINAL WHERE source LIKE {p:String} FORMAT TSV", p=like)
    bad_offsets = 0
    for line in tsv.splitlines():
        device, offset = line.split("\t")
        o = int(offset)
        if o % step:
            bad_offsets += 1
        stored[device].append(o // step)
    physical = int(ch(args.clickhouse, args.ch_user, args.ch_password,
                      "SELECT count() FROM logs WHERE source LIKE {p:String}", p=like).strip())

    missing = 0
    duplicates = 0
    unacked = 0
    for device in set(expected) | set(stored):
        got = stored.get(device, [])
        got_set = set(got)
        duplicates += len(got) - len(got_set)
        missing += len(expected.get(device, set()) - got_set)
        unacked += len(got_set - expected.get(device, set()))
    logical_rows = sum(len(v) for v in stored.values())
    result = {
        "run": run, "accepted_lines": total_expected, "logical_rows": logical_rows, "physical_rows": physical,
        "missing": missing, "logical_duplicates": duplicates, "stored_without_200": unacked,
        "physical_duplicates": physical - logical_rows, "unexpected_offsets": bad_offsets,
        "waited_s": round(waited, 1),
    }
    (d / "verify.json").write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False))
    return 0 if missing == 0 and duplicates == 0 and bad_offsets == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
