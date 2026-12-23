# /// script
# requires-python = ">=3.10"
# dependencies = ["confluent-kafka>=2.6,<3"]
# ///
"""Write synthetic positional envelopes to oht.live.v1 at a steady rate.

The data is fake. Vehicles drive around one ring of node numbers. Nothing comes from data/.
The envelope has the same fields that ingest's live tap copies (schema_version 1, raw padded to about 250 B).
Event mix per vehicle: COM/UNIT_REPORT, MOT/GATE_CHECK through, MOT/MOVE_ORDER, MOT/ROUTE_PLAN, MOT/REACHED.

  uv run bench/live/feeder.py --vehicles 2000 --rate 3 --seconds 600
"""
import argparse
import json
import random
import signal
import time
from datetime import datetime, timezone

from confluent_kafka import Producer

NODES = 4000
PAD = "x" * 180


def iso(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


class Vehicle:
    def __init__(self, i: int, rnd: random.Random):
        self.id = f"LIVE-{i:05d}"
        self.source = f"bench/{self.id}/SideLogger/SIDEA_20301106_09.jsonl"
        self.offset = 0
        self.node = rnd.randrange(1, NODES)
        self.remain = 1000
        self.rnd = rnd

    def next_event(self):
        r = self.rnd.random()
        nxt = self.node % NODES + 1
        if r < 0.5:
            self.remain = max(0, self.remain - 200)
            return "COM", "UNIT_REPORT", {"at_point": self.node, "ahead_point": nxt, "gap_mm": self.remain,
                                         "vel": 2500 + self.rnd.randrange(500), "goal_point": (self.node + 50) % NODES + 1}
        if r < 0.8:
            frm, self.node, self.remain = self.node, nxt, 1000
            return "MOT", "GATE_CHECK", {"gate": "through", "edge_id": frm, "src_point": frm, "dst_point": nxt}
        if r < 0.9:
            return "MOT", "MOVE_ORDER", {"src_point": self.node, "dst_point": nxt, "halt_point": (self.node + 5) % NODES + 1}
        if r < 0.95:
            return "MOT", "ROUTE_PLAN", {"path": [(self.node + k) % NODES + 1 for k in range(8)]}
        return "MOT", "REACHED", {"node": self.node}

    def envelope(self, now_ms: int) -> bytes:
        grp, ev, data = self.next_event()
        self.offset += 260
        t = iso(now_ms)
        return json.dumps({
            "schema_version": 1, "device_id": self.id, "source": self.source, "offset": self.offset,
            "log_family": "SideLogger", "log_type": "SIDEA", "collected_at": t, "received_at": t, "event_time": t,
            "event_time_source": "raw", "level": "INFO", "event_group": grp, "event_name": ev,
            "data_json": json.dumps(data, separators=(",", ":")), "parse_status": "VALID", "parse_error": "",
            "raw": PAD,
        }, separators=(",", ":")).encode()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="127.0.0.1:19792")
    ap.add_argument("--topic", default="oht.live.v1")
    ap.add_argument("--vehicles", type=int, default=2000)
    ap.add_argument("--rate", type=float, default=3.0, help="positional events per vehicle per second")
    ap.add_argument("--seconds", type=float, default=600)
    ap.add_argument("--seed", type=int, default=20261106)
    a = ap.parse_args()

    rnd = random.Random(a.seed)
    vehicles = [Vehicle(i, rnd) for i in range(1, a.vehicles + 1)]
    p = Producer({"bootstrap.servers": a.bootstrap, "linger.ms": 20, "compression.type": "zstd",
                  "queue.buffering.max.messages": 2_000_000, "acks": "1"})
    stop = False

    def on_signal(*_):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)
    tick = 0.1
    per_tick = a.vehicles * a.rate * tick
    carry = 0.0
    sent = 0
    start = time.monotonic()
    next_t = start
    next_report = start + 10
    while not stop and time.monotonic() - start < a.seconds:
        carry += per_tick
        n = int(carry)
        carry -= n
        now_ms = int(time.time() * 1000)
        for _ in range(n):
            v = vehicles[rnd.randrange(len(vehicles))]
            p.produce(a.topic, key=v.id.encode(), value=v.envelope(now_ms))
        sent += n
        p.poll(0)
        next_t += tick
        now = time.monotonic()
        if now >= next_report:
            print(f"feeder sent={sent} rate={sent / (now - start):.0f}/s", flush=True)
            next_report += 10
        if next_t > now:
            time.sleep(next_t - now)
        elif now - next_t > 1:
            next_t = now  # fell behind: do not burst
    p.flush(10)
    print(f"feeder done sent={sent} seconds={time.monotonic() - start:.1f}", flush=True)


if __name__ == "__main__":
    main()
