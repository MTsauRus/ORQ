"""Bounded, fixed-rate synthetic query load. Reports contain timings, never response rows."""
from __future__ import annotations

import argparse
from collections import Counter
import json
import math
import threading
import time
from urllib.parse import urlencode
from urllib.request import urlopen
from urllib.error import HTTPError, URLError


def percentiles(values):
    ordered = sorted(values)
    return {name: ordered[max(0, math.ceil(q * len(ordered)) - 1)]
            for name, q in [('p50', .5), ('p95', .95), ('p99', .99)]} if ordered else {}


class QueryLoad:
    def __init__(self, base, rate, device, start, end):
        self.url = base.rstrip('/') + '/api/v1/logs/summary?' + urlencode(
            {'deviceId': device, 'from': start, 'to': end})
        self.rate = rate
        self.stop = threading.Event()
        self.statuses = Counter()
        self.latencies = []
        self.lateness = []
        self.thread = None

    def run(self):
        due = time.monotonic()
        while not self.stop.is_set():
            if self.stop.wait(max(0, due - time.monotonic())):
                break
            self.lateness.append(max(0, time.monotonic() - due) * 1000)
            before = time.perf_counter()
            try:
                with urlopen(self.url, timeout=5) as response:
                    response.read()
                    code = response.status
            except HTTPError as error:
                code = error.code
                error.close()
            except (OSError, URLError):
                code = 0
            self.statuses[str(code)] += 1
            self.latencies.append((time.perf_counter() - before) * 1000)
            due += 1 / self.rate

    def start(self):
        if self.rate > 0:
            self.thread = threading.Thread(target=self.run, daemon=True)
            self.thread.start()

    def finish(self):
        self.stop.set()
        if self.thread:
            self.thread.join(timeout=7)
            if self.thread.is_alive():
                raise RuntimeError('query worker did not stop')
        return {'target_rps': self.rate, 'statuses': dict(self.statuses),
                'response_ms': percentiles(self.latencies), 'scheduler_lateness_ms': percentiles(self.lateness)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--base-url', default='http://127.0.0.1:18100')
    parser.add_argument('--rate', type=float, default=5)
    parser.add_argument('--seconds', type=float, default=30)
    parser.add_argument('--device', default='OHT-BENCH')
    parser.add_argument('--from-time', required=True)
    parser.add_argument('--to-time', required=True)
    args = parser.parse_args()
    if args.rate <= 0 or args.seconds <= 0:
        parser.error('rate and seconds must be positive')
    load = QueryLoad(args.base_url, args.rate, args.device, args.from_time, args.to_time)
    load.start()
    try:
        time.sleep(args.seconds)
    finally:
        result = load.finish()
    print(json.dumps(result))


if __name__ == '__main__':
    main()
