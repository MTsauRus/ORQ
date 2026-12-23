"""BUF-302 합성 다장비 부하 — 장비 N대가 1초마다 M줄씩 수집 API(POST /api/v1/logs)로 보낸다.

입력은 전부 이 스크립트가 지어낸 줄이다(발생기 출력 아님, 대외비 §0). Fluent Bit처럼 200이 아니면 같은 묶음을
다시 보낸다(장비 안 순서 유지, 실패 뒤 --retry 초 쉼). 200을 받은 줄만 '수락'으로 센다.
장비 안에서 줄 길이를 고정해 offset = seq × (줄 길이 + 1)로 되돌릴 수 있게 한다(verify.py가 쓴다).

    python bench/queue/load.py --api http://127.0.0.1:18080 --devices 200 --lines 20 --duration 180 \
        --run buf302-v1 --out bench/results/buf302/v1

출력(--out 폴더. bench/results/ 아래는 git 추적 안 함)
  summary.json   조건 · 건수 · 응답 코드 분포 · 끝까지 수락 못 한 줄
  timeline.csv   초별 요청 · 200 · 503 · 기타 · 수락 줄 · 차량 쪽 대기 줄 · 응답 지연 p50/p95
  accepted.tsv   장비 · source · 시작 seq · 줄 수 (200을 받은 묶음)
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import http.client
import json
import pathlib
import statistics
import sys
import threading
import time
import urllib.parse
from collections import defaultdict, deque


def utc_now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def iso_ms(t: dt.datetime) -> str:
    return t.strftime("%Y-%m-%dT%H:%M:%S.") + f"{t.microsecond // 1000:03d}Z"


def iso_us(t: dt.datetime) -> str:
    return t.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def raw_line(device: str, seq: int, t: dt.datetime, length: int) -> str:
    """정규화 포맷(time · lvl · grp · ev · data)의 지어낸 한 줄. pad로 길이를 length byte(ASCII)에 맞춘다."""
    head = '{"time":"%s","lvl":"INFO","grp":"SYN","ev":"LOAD","data":{"dev":"%s","seq":%d,"pad":"' % (
        iso_ms(t), device, seq)
    tail = '"}}'
    pad = length - len(head) - len(tail)
    if pad < 0:
        raise ValueError(f"--line-bytes {length} is too small for seq {seq}")
    return head + "x" * pad + tail


class Device:
    def __init__(self, device_id: str, run: str, root: str, line_bytes: int, stamp: str):
        self.id = device_id
        self.path = f"{root}/{run}/{device_id}/SideLogger/SIDEA_{stamp}.jsonl"
        self.source = self.path[len(root) + 1:]
        self.line_bytes = line_bytes
        self.seq = 0
        # (첫 seq, 줄 수, body). 생성 스레드만 append, 이 장비를 맡은 송신 스레드만 popleft.
        self.pending: deque[tuple[int, int, bytes]] = deque()
        self.retry_at = 0.0
        # 쓰는 스레드가 하나씩이라(seq는 생성, accepted_lines는 송신) 잠금 없이 읽어도 된다.
        self.accepted_lines = 0

    def generate(self, n: int, now: dt.datetime) -> None:
        first = self.seq
        collected = iso_us(now)
        lines = []
        for _ in range(n):
            s = self.seq
            self.seq += 1
            env = {"device_id": self.id, "source": self.path, "offset": s * (self.line_bytes + 1),
                   "collected_at": collected, "raw": raw_line(self.id, s, now, self.line_bytes)}
            lines.append(json.dumps(env, separators=(",", ":")))
        self.pending.append((first, n, ("\n".join(lines) + "\n").encode()))

    def pending_lines(self) -> int:
        """차량 쪽에 쌓여 아직 200을 못 받은 줄(Fluent Bit 버퍼에 해당)."""
        return self.seq - self.accepted_lines


class Stats:
    def __init__(self, t0: float):
        self.t0 = t0
        self.lock = threading.Lock()
        self.by_second: dict[int, dict] = defaultdict(lambda: defaultdict(int))
        self.latency: dict[int, list[float]] = defaultdict(list)
        self.codes: dict[int, int] = defaultdict(int)
        self.accepted: list[tuple[str, str, int, int]] = []
        self.first_fail: float | None = None
        self.last_fail: float | None = None

    def record(self, code: int, lines: int, latency: float, device: Device, first: int) -> None:
        sec = int(time.monotonic() - self.t0)
        with self.lock:
            row = self.by_second[sec]
            row["requests"] += 1
            self.codes[code] += 1
            self.latency[sec].append(latency)
            if code == 200:
                row["ok"] += 1
                row["accepted_lines"] += lines
                self.accepted.append((device.id, device.source, first, lines))
            else:
                row["s503" if code == 503 else "other"] += 1
                now = time.monotonic() - self.t0
                self.first_fail = now if self.first_fail is None else self.first_fail
                self.last_fail = now


class Sender(threading.Thread):
    def __init__(self, devices: list[Device], api: str, stats: Stats, retry: float, max_batches: int,
                 done: threading.Event):
        super().__init__(daemon=True)
        u = urllib.parse.urlsplit(api)
        self.host, self.port = u.hostname, u.port or 80
        self.devices, self.stats, self.retry, self.max_batches, self.done = devices, stats, retry, max_batches, done
        self.conn: http.client.HTTPConnection | None = None

    def post(self, body: bytes) -> int:
        try:
            if self.conn is None:
                self.conn = http.client.HTTPConnection(self.host, self.port, timeout=60)
            self.conn.request("POST", "/api/v1/logs", body, {"Content-Type": "application/x-ndjson"})
            r = self.conn.getresponse()
            r.read()
            return r.status
        except (OSError, http.client.HTTPException):
            if self.conn is not None:
                self.conn.close()
            self.conn = None
            return 0

    def run(self) -> None:
        while not self.done.is_set():
            worked = False
            for d in self.devices:
                if d.retry_at > time.monotonic():
                    continue
                for _ in range(self.max_batches):
                    if not d.pending:
                        break
                    first, n, body = d.pending[0]
                    started = time.monotonic()
                    code = self.post(body)
                    self.stats.record(code, n, time.monotonic() - started, d, first)
                    worked = True
                    if code == 200:
                        d.pending.popleft()
                        d.accepted_lines += n
                    else:
                        d.retry_at = time.monotonic() + self.retry
                        break
            if not worked:
                time.sleep(0.02)


def pct(values: list[float], q: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    return s[min(len(s) - 1, int(q * len(s)))]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--api", default="http://127.0.0.1:18080")
    ap.add_argument("--devices", type=int, default=200)
    ap.add_argument("--first-device", type=int, default=1, help="장비 번호 시작(OHT-0001이면 1)")
    ap.add_argument("--prefix", default="OHT-", help="장비 ID 앞부분. ID = prefix + 4자리 번호")
    ap.add_argument("--lines", type=int, default=20, help="장비당 초당 줄 수")
    ap.add_argument("--line-bytes", type=int, default=260, help="원문 한 줄 byte(OPS-809 표본 평균 약 260)")
    ap.add_argument("--duration", type=int, default=180, help="줄을 만드는 시간(초)")
    ap.add_argument("--drain-timeout", type=int, default=600, help="생성이 끝난 뒤 대기 줄을 다 보낼 때까지 기다리는 최대 초")
    ap.add_argument("--workers", type=int, default=32)
    ap.add_argument("--retry", type=float, default=1.0, help="200이 아닌 뒤 같은 장비가 다시 보내기까지 초")
    ap.add_argument("--max-batches", type=int, default=5, help="한 번에 보낼 대기 묶음 수(복구 때 따라잡기)")
    ap.add_argument("--root", default="/logs", help="수집 서버의 source root(OHT_INGEST_SOURCE_ROOT)")
    ap.add_argument("--run", required=True, help="source 경로에 들어가는 고유 실행명. verify.py가 이걸로 거른다")
    ap.add_argument("--out", required=True)
    args = ap.parse_args()

    out = pathlib.Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    stamp = utc_now().strftime("%Y%m%d_%H")
    devices = [Device(f"{args.prefix}{i:04d}", args.run, args.root, args.line_bytes, stamp)
               for i in range(args.first_device, args.first_device + args.devices)]
    t0 = time.monotonic()
    stats = Stats(t0)
    done = threading.Event()
    senders = [Sender(devices[w::args.workers], args.api, stats, args.retry, args.max_batches, done)
               for w in range(min(args.workers, len(devices)))]
    for s in senders:
        s.start()

    edge_backlog: dict[int, int] = {}
    print(f"[load] run={args.run} devices={args.devices} lines/s/device={args.lines} "
          f"target={args.devices * args.lines} lines/s duration={args.duration}s", flush=True)
    try:
        for tick in range(args.duration):
            now = utc_now()
            for d in devices:
                d.generate(args.lines, now)
            edge_backlog[tick] = sum(d.pending_lines() for d in devices)
            if tick % 10 == 9:
                with stats.lock:
                    ok = stats.codes.get(200, 0)
                    bad = sum(v for k, v in stats.codes.items() if k != 200)
                print(f"[load] t={tick + 1}s ok_requests={ok} non200={bad} edge_backlog_lines={edge_backlog[tick]}",
                      flush=True)
            time.sleep(max(0.0, t0 + tick + 1 - time.monotonic()))
    except KeyboardInterrupt:
        print("[load] interrupted: stop generating, draining", flush=True)
    generated = sum(d.seq for d in devices)
    drain_started = time.monotonic()
    while any(d.pending for d in devices) and time.monotonic() - drain_started < args.drain_timeout:
        sec = int(time.monotonic() - t0)
        edge_backlog[sec] = sum(d.pending_lines() for d in devices)
        time.sleep(1)
    drain_seconds = time.monotonic() - drain_started
    done.set()
    for s in senders:
        s.join(timeout=70)

    pending = sum(d.pending_lines() for d in devices)
    accepted = sum(n for *_, n in stats.accepted)
    with open(out / "accepted.tsv", "w", encoding="utf-8", newline="") as f:
        f.write("device_id\tsource\tfirst_seq\tlines\n")
        for row in sorted(stats.accepted):
            f.write("\t".join(map(str, row)) + "\n")
    last = max([*stats.by_second.keys(), *edge_backlog.keys(), 0])
    with open(out / "timeline.csv", "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(["t", "requests", "ok", "s503", "other", "accepted_lines", "edge_backlog_lines",
                    "latency_p50_ms", "latency_p95_ms"])
        backlog = 0
        for sec in range(last + 1):
            r = stats.by_second.get(sec, {})
            backlog = edge_backlog.get(sec, backlog)
            lat = stats.latency.get(sec, [])
            w.writerow([sec, r.get("requests", 0), r.get("ok", 0), r.get("s503", 0), r.get("other", 0),
                        r.get("accepted_lines", 0), backlog, round(pct(lat, 0.5) * 1000, 1),
                        round(pct(lat, 0.95) * 1000, 1)])
    all_lat = [x for v in stats.latency.values() for x in v]
    summary = {
        "run": args.run, "api": args.api, "devices": args.devices, "first_device": f"{args.prefix}{args.first_device:04d}",
        "lines_per_second_per_device": args.lines, "target_lines_per_second": args.devices * args.lines,
        "line_bytes": args.line_bytes, "duration_s": args.duration, "generated_lines": generated,
        "accepted_lines": accepted, "pending_lines_at_end": pending, "drain_seconds": round(drain_seconds, 1),
        "requests_by_status": {str(k): v for k, v in sorted(stats.codes.items())},
        "first_non200_s": None if stats.first_fail is None else round(stats.first_fail, 1),
        "last_non200_s": None if stats.last_fail is None else round(stats.last_fail, 1),
        "latency_ms": {"p50": round(pct(all_lat, 0.5) * 1000, 1), "p95": round(pct(all_lat, 0.95) * 1000, 1),
                       "max": round(max(all_lat, default=0) * 1000, 1),
                       "mean": round(statistics.fmean(all_lat) * 1000, 1) if all_lat else 0},
    }
    (out / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(summary, ensure_ascii=False), flush=True)
    return 0 if pending == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
