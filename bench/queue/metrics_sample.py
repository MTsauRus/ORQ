"""BUF-306 수신 서버 지표 표본 — /actuator/prometheus를 주기적으로 읽어 프로듀서 요청 지연 · 동시 처리 수를 CSV로 남긴다.

ACK 지연이 수신 용량을 깎는지 보려고 둘을 같은 시계로 찍는다.
  producer_latency_avg_ms / _max_ms  Kafka 프로듀서 요청(브로커 왕복 = 배치 쓰기 + ACK) 지연. 프로듀서가 30초 창으로
                                     계산한 값을 그대로 옮긴다(kafka.producer.request.latency.avg · .max)
  inflight_requests · inflight_bytes 수신 동시 처리 중인 요청 수 · 바이트(결정 0010의 상한 32 · 64 MiB와 비교)
  requests_<result>                  수신 결과별 누적 요청 수(accepted · rejected_busy · kafka_unavailable …)
  records_sent                       프로듀서 누적 전송 레코드 수
프로듀서가 둘 이상이면(격리용 등) 쓰지 않은 쪽은 NaN이라, 숫자가 있는 값 중 큰 것을 쓴다. 원문은 읽지 않는다.

    python bench/queue/metrics_sample.py --api http://backend:8080 --out bench/results/buf306/ab/x/metrics.csv \
        --stop-file bench/results/buf306/ab/x/.stop [--interval 1]
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import math
import pathlib
import re
import sys
import time
import urllib.error
import urllib.request

LINE = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{([^}]*)\})?\s+(\S+)')
RESULT = re.compile(r'result="([^"]*)"')
COLUMNS = ["t", "utc", "producer_latency_avg_ms", "producer_latency_max_ms", "inflight_requests", "inflight_bytes",
           "records_sent", "requests_accepted", "requests_rejected_busy", "requests_kafka_unavailable",
           "requests_other"]


def parse(text: str) -> dict:
    """Prometheus 텍스트에서 필요한 값만 뽑는다. 같은 이름이 여러 줄이면 NaN이 아닌 값 중 최댓값(합계가 필요한 것은 합)."""
    out: dict[str, float] = {}

    def keep_max(key: str, v: float) -> None:
        if not math.isnan(v):
            out[key] = max(out.get(key, -math.inf), v)

    for line in text.splitlines():
        if not line or line.startswith('#'):
            continue
        m = LINE.match(line)
        if not m:
            continue
        name, labels, raw = m.group(1), m.group(3) or '', m.group(4)
        try:
            v = float(raw)
        except ValueError:
            continue
        if name == 'kafka_producer_request_latency_avg':
            keep_max('producer_latency_avg_ms', v)
        elif name == 'kafka_producer_request_latency_max':
            keep_max('producer_latency_max_ms', v)
        elif name == 'oht_ingest_inflight_requests':
            keep_max('inflight_requests', v)
        elif name == 'oht_ingest_inflight_bytes':
            keep_max('inflight_bytes', v)
        elif name == 'kafka_producer_record_send_total':
            if not math.isnan(v):
                out['records_sent'] = out.get('records_sent', 0.0) + v
        elif name == 'oht_ingest_requests_total':
            r = RESULT.search(labels)
            key = f'requests_{r.group(1)}' if r else 'requests_other'
            if key not in COLUMNS:
                key = 'requests_other'
            out[key] = out.get(key, 0.0) + v
    return out


def fetch(api: str) -> str | None:
    try:
        with urllib.request.urlopen(f'{api}/actuator/prometheus', timeout=5) as r:
            return r.read().decode('utf-8', 'replace')
    except (OSError, urllib.error.URLError):
        return None


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--api', default='http://127.0.0.1:18080')
    ap.add_argument('--out', required=True)
    ap.add_argument('--interval', type=float, default=1.0)
    ap.add_argument('--duration', type=float, default=0, help='0이면 --stop-file이 생길 때까지')
    ap.add_argument('--stop-file')
    args = ap.parse_args()
    out = pathlib.Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    stop = pathlib.Path(args.stop_file) if args.stop_file else None
    t0 = time.monotonic()
    with open(out, 'w', encoding='utf-8', newline='') as f:
        w = csv.writer(f)
        w.writerow(COLUMNS)
        n = 0
        while True:
            text = fetch(args.api)
            vals = parse(text) if text is not None else {}
            utc = dt.datetime.now(dt.timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.%fZ')
            w.writerow([round(time.monotonic() - t0, 2), utc] +
                       ['' if c not in vals else round(vals[c], 3) for c in COLUMNS[2:]])
            f.flush()
            n += 1
            if stop is not None and stop.exists():
                break
            if args.duration and time.monotonic() - t0 >= args.duration:
                break
            time.sleep(max(0.0, t0 + n * args.interval - time.monotonic()))
    return 0


if __name__ == '__main__':
    sys.exit(main())
