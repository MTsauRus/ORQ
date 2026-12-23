"""Sample container memory/CPU and API heap during timed searches, without changing limits."""
import argparse
import datetime as dt
import json
from pathlib import Path
import subprocess
import time
import urllib.request


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--report', type=Path, required=True)
    p.add_argument('--output', type=Path, required=True)
    p.add_argument('--api', default='http://127.0.0.1:19080')
    args = p.parse_args()
    if args.output.exists():
        raise RuntimeError('preserve existing resource samples')
    args.output.parent.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    count = 0
    while time.monotonic() - started < 1200:
        tick = time.monotonic()
        row = {'at': dt.datetime.now(dt.timezone.utc).isoformat()}
        try:
            result = subprocess.run(['docker', 'stats', '--no-stream', '--format', '{{json .}}',
                'buf307-scale-200m-clickhouse-1', 'buf307-scale-200m-backend-1', 'buf307-scale-200m-kafka-1'],
                capture_output=True, text=True, encoding='utf-8', check=True, timeout=20)
            row['containers'] = [json.loads(line) for line in result.stdout.splitlines() if line]
            with urllib.request.urlopen(args.api + '/actuator/metrics/jvm.memory.used?tag=area:heap', timeout=5) as response:
                metric = json.load(response)
            row['jvm_heap_bytes'] = next(m['value'] for m in metric['measurements'] if m['statistic'] == 'VALUE')
        except Exception as error:
            row['error_type'] = type(error).__name__
        with args.output.open('a', encoding='utf-8') as stream:
            stream.write(json.dumps(row) + '\n')
        count += 1
        try:
            report = json.loads(args.report.read_text())
            if report.get('timed_requests_complete') or report.get('benchmark_finished'):
                break
        except (OSError, ValueError):
            pass
        time.sleep(max(0, 5 - (time.monotonic() - tick)))
    print(json.dumps({'samples': count, 'elapsed_seconds': round(time.monotonic() - started, 3)}), flush=True)


if __name__ == '__main__':
    main()
