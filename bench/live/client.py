# /// script
# requires-python = ">=3.10"
# dependencies = ["aiohttp>=3.10,<4"]
# ///
"""Open N SSE connections to /api/v1/live/stream and measure what arrives.

Per delta it takes streamSeq and serverTime from the start of the JSON (no full parse).
Latency = client wall clock - serverTime. Server and client run on the same host.
Connections are spread over several processes so one Python process does not become the bottleneck.

  uv run bench/live/client.py --url http://127.0.0.1:18082 --conns 100 --procs 8 --seconds 120 --out result.json
"""
import argparse
import asyncio
import json
import multiprocessing as mp
import os
import re
import statistics
import time

import aiohttp

SEQ = re.compile(rb'"streamSeq":(\d+),"serverTime":(\d+)')


async def one(session, url, deadline, st):
    t0 = time.time()
    last_seq = None
    try:
        async with session.get(url + "/api/v1/live/stream", headers={"Accept": "text/event-stream"}) as r:
            if r.status != 200:
                st["http_errors"][str(r.status)] = st["http_errors"].get(str(r.status), 0) + 1
                return
            # bytearray + scan position: a 275 KB frame arrives in many chunks; do not copy or rescan it per chunk.
            buf = bytearray()
            scan = 0
            first = True
            async for chunk in r.content.iter_any():
                now = time.time()
                st["bytes"] += len(chunk)
                buf += chunk
                while True:
                    i = buf.find(b"\n\n", scan)
                    if i < 0:
                        scan = max(0, len(buf) - 1)
                        break
                    ev = bytes(buf[:min(i, 256)])
                    size = i + 2
                    del buf[:size]
                    scan = 0
                    if first:
                        st["first_frame_ms"].append((now - t0) * 1000)
                        if not ev.startswith(b"event:heartbeat\ndata:{"):
                            st["bad_first"] += 1
                        first = False
                    if ev.startswith(b"event:delta\n"):
                        m = SEQ.search(ev)
                        if not m:
                            st["unparsed"] += 1
                            continue
                        seq, server_ms = int(m.group(1)), int(m.group(2))
                        st["deltas"] += 1
                        st["delta_bytes"] += size
                        st["lat_ms"].append(now * 1000 - server_ms)
                        if last_seq is not None and seq != last_seq + 1:
                            st["seq_gaps"] += 1
                        last_seq = seq
                    elif ev.startswith(b"event:heartbeat\n"):
                        st["heartbeats"] += 1
                    else:
                        st["other"] += 1
                if now >= deadline:
                    st["completed"] += 1
                    return
        st["server_closed"] += 1
    except (aiohttp.ClientError, asyncio.TimeoutError, ConnectionError) as e:
        if time.time() < deadline:
            st["errors"][type(e).__name__] = st["errors"].get(type(e).__name__, 0) + 1
        else:
            st["completed"] += 1


async def run_proc(url, conns, seconds, start_at):
    while time.time() < start_at:
        await asyncio.sleep(0.01)
    st = {"bytes": 0, "deltas": 0, "delta_bytes": 0, "heartbeats": 0, "other": 0, "unparsed": 0, "seq_gaps": 0,
          "completed": 0, "server_closed": 0, "bad_first": 0, "errors": {}, "http_errors": {}, "lat_ms": [],
          "first_frame_ms": []}
    deadline = time.time() + seconds
    timeout = aiohttp.ClientTimeout(total=None, sock_connect=10, sock_read=30)
    conn = aiohttp.TCPConnector(limit=0, force_close=True)
    async with aiohttp.ClientSession(timeout=timeout, connector=conn) as s:
        await asyncio.gather(*(one(s, url, deadline, st) for _ in range(conns)))
    return st


def proc_main(url, conns, seconds, start_at, q):
    c0 = time.process_time()
    st = asyncio.run(run_proc(url, conns, seconds, start_at))
    st["cpu_s"] = time.process_time() - c0
    q.put(st)


def pct(xs, p):
    if not xs:
        return None
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, int(len(xs) * p))], 1)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", required=True)
    ap.add_argument("--conns", type=int, default=100)
    ap.add_argument("--procs", type=int, default=8)
    ap.add_argument("--seconds", type=float, default=120)
    ap.add_argument("--out")
    a = ap.parse_args()

    q = mp.Queue()
    per = [a.conns // a.procs + (1 if i < a.conns % a.procs else 0) for i in range(a.procs)]
    start_at = time.time() + 2
    ps = [mp.Process(target=proc_main, args=(a.url, n, a.seconds, start_at, q)) for n in per if n]
    for p in ps:
        p.start()
    parts = [q.get() for _ in ps]
    for p in ps:
        p.join()

    lat = [x for s in parts for x in s["lat_ms"]]
    first = [x for s in parts for x in s["first_frame_ms"]]
    tot = lambda k: sum(s[k] for s in parts)
    merge = lambda k: {e: sum(s[k].get(e, 0) for s in parts) for s in parts for e in s[k]}
    deltas = tot("deltas")
    res = {
        "url": a.url, "conns": a.conns, "procs": len(ps), "seconds": a.seconds,
        "completed": tot("completed"), "server_closed": tot("server_closed"), "errors": merge("errors"),
        "http_errors": merge("http_errors"), "bad_first_frame": tot("bad_first"), "unparsed": tot("unparsed"),
        "deltas": deltas, "heartbeats": tot("heartbeats"), "other_events": tot("other"), "seq_gaps": tot("seq_gaps"),
        "mbytes": round(tot("bytes") / 1e6, 2),
        "mbit_s": round(tot("bytes") * 8 / 1e6 / a.seconds, 1),
        "delta_kb_avg": round(tot("delta_bytes") / deltas / 1000, 2) if deltas else None,
        "deltas_per_conn_s": round(deltas / a.conns / a.seconds, 2),
        "lat_ms": {"p50": pct(lat, .5), "p95": pct(lat, .95), "p99": pct(lat, .99), "max": pct(lat, 1),
                   "mean": round(statistics.fmean(lat), 1) if lat else None},
        "first_frame_ms": {"p50": pct(first, .5), "p99": pct(first, .99)},
        "client_cpu_s": round(sum(s["cpu_s"] for s in parts), 1),
    }
    text = json.dumps(res, ensure_ascii=False, indent=1)
    print(text)
    if a.out:
        os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True)
        with open(a.out, "w", encoding="utf-8") as f:
            f.write(text)


if __name__ == "__main__":
    main()
