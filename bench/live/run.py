# /// script
# requires-python = ">=3.10"
# dependencies = []
# ///
"""Run the live SSE fan-out comparison: same feed, N connections to each api server in turn.

Before: compose up (bench/live/compose.yml) and feeder.py running. This script does not start them.
Per target and round: 30 s idle (no connections) then the client phase.
Server cost comes from the container cgroup: cpu.stat usage_usec (difference) and memory.current (sampled every 2 s).
Java also reports JVM allocation and GC from /actuator/prometheus. The client (client.py) runs in a container on the
compose network; see the comment in measure().

  uv run bench/live/run.py --targets java-old,java-new,rust --rounds 2 --conns 100 --seconds 120 --out bench/live/results/x
"""
import argparse
import json
import os
import re
import subprocess
import sys
import threading
import time
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
PORTS = {"java-old": 18081, "java-new": 18082, "rust": 18083}
PROJECT = "oht-live-bench"
CLIENT_IMAGE = "ghcr.io/astral-sh/uv:python3.12-bookworm-slim"


def container(svc):
    return f"{PROJECT}-{svc}-1"


def cgroup(svc):
    out = subprocess.run(["docker", "exec", container(svc), "cat", "/sys/fs/cgroup/cpu.stat",
                          "/sys/fs/cgroup/memory.current"], capture_output=True, text=True, check=True).stdout
    usec = int(re.search(r"usage_usec (\d+)", out).group(1))
    mem = int(out.strip().splitlines()[-1])
    return usec, mem


def prom(svc):
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{PORTS[svc]}/actuator/prometheus", timeout=5) as r:
            text = r.read().decode()
    except OSError:
        return {}
    want = {
        "alloc_bytes": r"^jvm_gc_memory_allocated_bytes_total(?:\{[^}]*\})? ([0-9.eE+]+)",
        "gc_pause_s": r"^jvm_gc_pause_seconds_sum(?:\{[^}]*\})? ([0-9.eE+]+)",
        "gc_count": r"^jvm_gc_pause_seconds_count(?:\{[^}]*\})? ([0-9.eE+]+)",
        "overflow_closed": r"^oht_live_overflow_closed(?:\{[^}]*\})? ([0-9.eE+]+)",
        "stream_seq": r"^oht_live_stream_seq(?:\{[^}]*\})? ([0-9.eE+]+)",
    }
    res = {}
    for k, pat in want.items():
        vals = [float(m.group(1)) for m in re.finditer(pat, text, re.M)]
        if vals:
            res[k] = sum(vals)
    return res


class Sampler(threading.Thread):
    def __init__(self, svc, every=2.0):
        super().__init__(daemon=True)
        self.svc, self.every, self.mem = svc, every, []
        self.stop = threading.Event()

    def run(self):
        while not self.stop.is_set():
            try:
                self.mem.append(cgroup(self.svc)[1])
            except (subprocess.CalledProcessError, AttributeError):
                pass
            self.stop.wait(self.every)


def measure(svc, seconds, client_args=None):
    s = Sampler(svc)
    c0, _ = cgroup(svc)
    p0 = prom(svc)
    t0 = time.time()
    s.start()
    client = None
    if client_args:
        # The client runs in a container on the compose network: Docker Desktop's host port forward tops out
        # near the link limit and adds queueing at 100 connections , which would hide server differences.
        client = subprocess.run(["docker", "run", "--rm", "--network", f"{PROJECT}_default",
                                 "-v", f"{HERE.replace(os.sep, '/')}:/w", "-v", "oht-live-bench-uvcache:/root/.cache/uv",
                                 CLIENT_IMAGE, "uv", "run", "-q", "/w/client.py", "--url", f"http://{svc}:8080",
                                 *client_args], capture_output=True, text=True,
                                env={**os.environ, "MSYS_NO_PATHCONV": "1"})
        if client.returncode != 0:
            print(client.stderr, file=sys.stderr)
    else:
        time.sleep(seconds)
    wall = time.time() - t0
    s.stop.set()
    s.join()
    c1, _ = cgroup(svc)
    p1 = prom(svc)
    mib = [m / 2**20 for m in s.mem]
    res = {
        "wall_s": round(wall, 1),
        "cpu_cores": round((c1 - c0) / 1e6 / wall, 3),
        "mem_mib": {"avg": round(sum(mib) / len(mib), 1) if mib else None, "max": round(max(mib), 1) if mib else None},
    }
    for k in ("alloc_bytes", "gc_pause_s", "gc_count", "overflow_closed", "stream_seq"):
        if k in p0 and k in p1:
            d = p1[k] - p0[k]
            res[k] = round(d / wall / 2**20, 1) if k == "alloc_bytes" else round(d, 3)
    if "alloc_bytes" in res:
        res["alloc_mib_s"] = res.pop("alloc_bytes")
    if client:
        res["client"] = json.loads(client.stdout[client.stdout.index("{"):])
    return res


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--targets", default="java-old,java-new,rust")
    ap.add_argument("--rounds", type=int, default=2)
    ap.add_argument("--conns", type=int, default=100)
    ap.add_argument("--procs", type=int, default=8)
    ap.add_argument("--seconds", type=float, default=120)
    ap.add_argument("--idle", type=float, default=30)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    targets = a.targets.split(",")
    runs = []
    for rnd in range(1, a.rounds + 1):
        order = targets if rnd % 2 else list(reversed(targets))
        for svc in order:
            idle = measure(svc, a.idle)
            busy = measure(svc, a.seconds, ["--conns", str(a.conns), "--procs", str(a.procs),
                                            "--seconds", str(a.seconds)])
            run = {"round": rnd, "target": svc, "idle": idle, "busy": busy}
            runs.append(run)
            c = busy["client"]
            print(f"[{rnd}] {svc:8s} cpu {idle['cpu_cores']:.2f}->{busy['cpu_cores']:.2f} cores  "
                  f"mem max {busy['mem_mib']['max']} MiB  alloc {busy.get('alloc_mib_s', '-')} MiB/s  "
                  f"lat p50/p99 {c['lat_ms']['p50']}/{c['lat_ms']['p99']} ms  {c['mbit_s']} Mbit/s  "
                  f"done {c['completed']}/{a.conns} gaps {c['seq_gaps']} closed {c['server_closed']}", flush=True)
            with open(os.path.join(a.out, "runs.json"), "w", encoding="utf-8") as f:
                json.dump({"args": vars(a), "runs": runs}, f, ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()
