"""Bounded private-log sample replay through HTTP, Kafka, storage and detail REST.

Source logs and response artifacts must stay below data/. This tracked script contains
no private fixtures; its public report contains counts only. It never deletes data.
Run with uv run --no-project bench/store/check_native_samples.py --source data/...
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import datetime as dt
import hashlib
import json
import math
from pathlib import Path
import random
import re
import time
import urllib.parse
import uuid

from check_native_pipeline import API, ROOT, ch, http

PROMOTED = {'mth', 'result', 'err', 'reason', 'carrier_id', 'carrier', 'port_id', 'node', 'name'}


def equivalent(left, right):
    """Compare objects without hiding bool/int, integer/float or signed-zero changes."""
    if type(left) is not type(right):
        return False
    if isinstance(left, dict):
        return left.keys() == right.keys() and all(equivalent(left[k], right[k]) for k in left)
    if isinstance(left, list):
        return len(left) == len(right) and all(equivalent(a, b) for a, b in zip(left, right))
    if isinstance(left, float) and left == right == 0:
        return math.copysign(1, left) == math.copysign(1, right)
    return left == right


def sample(source, per_type, max_scan, per_file, max_rows, only_types=None):
    seen = Counter()
    selected = defaultdict(list)
    rng = random.Random(403)
    scanned = parsed_rows = invalid = 0
    needles = [kind.split('/', 1)[-1].encode('utf-8') for kind in only_types] if only_types else []
    files = sorted(source.rglob('*.jsonl'))
    for path in files:
        with path.open('rb') as stream:
            for index in range(per_file):
                offset = stream.tell()
                line = stream.readline()
                if not line or scanned >= max_scan:
                    break
                scanned += 1
                if needles and not any(needle in line for needle in needles):
                    continue
                parsed_rows += 1
                raw = line.rstrip(b'\r\n').decode('utf-8')
                try:
                    parsed = json.loads(raw)
                    kind = parsed['grp'] + '/' + parsed['ev']
                    if not isinstance(parsed.get('data'), dict):
                        raise ValueError('non-object data')
                except (ValueError, KeyError, TypeError):
                    invalid += 1
                    kind, parsed = 'INVALID', None
                if only_types and kind not in only_types:
                    continue
                seen[kind] += 1
                candidate = {'relative_source': path.relative_to(source).as_posix(),
                             'offset': offset, 'raw': raw, 'parsed': parsed, 'type': kind}
                bucket = selected[kind]
                if len(bucket) < per_type:
                    bucket.append(candidate)
                else:
                    replacement = rng.randrange(seen[kind])
                    if replacement < per_type:
                        bucket[replacement] = candidate
        if scanned >= max_scan:
            break
    rows = [row for kind in sorted(selected) for row in selected[kind]][:max_rows]
    return rows, {'scanned_rows': scanned, 'parsed_rows': parsed_rows, 'invalid_rows_in_parsed_records': invalid,
                  'input_files': len(files), 'observed_types': len(seen),
                  'selected_by_type': dict(sorted(Counter(row['type'] for row in rows).items()))}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', required=True, type=Path)
    parser.add_argument('--per-type', type=int, default=10)
    parser.add_argument('--max-scan', type=int, default=2_000_000)
    parser.add_argument('--per-file', type=int, default=40_000)
    parser.add_argument('--max-rows', type=int, default=1000)
    parser.add_argument('--only-types', nargs='+')
    parser.add_argument('--report-name', default='native-samples')
    args = parser.parse_args()
    source = args.source.resolve()
    if not source.is_relative_to((ROOT / 'data').resolve()) or not source.is_dir():
        raise ValueError('source must be a directory below data/')
    if not (1 <= args.per_type <= 100 and 1 <= args.max_rows <= 1000
            and 1 <= args.max_scan <= 10_000_000 and 1 <= args.per_file <= 1_000_000):
        raise ValueError('sample bounds exceeded')
    if not re.fullmatch(r'[a-z0-9-]+', args.report_name):
        raise ValueError('invalid report name')
    run = uuid.uuid4().hex[:10]
    device = 'STO403-SAMPLE-' + run
    private = ROOT / 'data/scratch/STO-403' / ('samples-' + run)
    private.mkdir(parents=True, exist_ok=True)
    public = ROOT / 'bench/results/STO-403' / (args.report_name + '.json')
    report = {'run': run, 'scope': 'bounded existing generated logs: HTTP -> Kafka -> ClickHouse -> REST',
              'passed': False, 'checks': {}, 'failures': []}
    try:
        rows, coverage = sample(source, args.per_type, args.max_scan, args.per_file, args.max_rows, args.only_types)
        report.update(coverage)
        if args.only_types:
            report['requested_types'] = args.only_types
        report['selected_rows'] = len(rows)
        if not rows:
            raise RuntimeError('no source rows selected')
        print(f'SAMPLE scanned={coverage["scanned_rows"]} types={coverage["observed_types"]} selected={len(rows)}', flush=True)
        collected = dt.datetime.now(dt.timezone.utc).isoformat(timespec='milliseconds').replace('+00:00', 'Z')
        envelopes = [{'device_id': device, 'source': '/logs/' + device + '/' + row['relative_source'],
                      'offset': row['offset'], 'collected_at': collected, 'raw': row['raw']} for row in rows]
        (private / 'selected.json').write_text(json.dumps(rows, ensure_ascii=False), encoding='utf-8')
        (private / 'input.ndjson').write_text(''.join(json.dumps(row, ensure_ascii=False) + '\n' for row in envelopes), encoding='utf-8')
        accepted_total = 0
        for start in range(0, len(envelopes), 100):
            batch = envelopes[start:start + 100]
            payload = (''.join(json.dumps(row, ensure_ascii=False) + '\n' for row in batch)).encode('utf-8')
            status, body = http('POST', API + '/api/v1/logs', payload, 'application/x-ndjson')
            if status != 200:
                (private / f'ingest-error-{start}.json').write_bytes(body)
                raise RuntimeError(f'ingest HTTP {status}')
            accepted_total += json.loads(body)['accepted']
        report['checks']['all_http_accepted'] = accepted_total == len(rows)
        deadline = time.monotonic() + 120
        counts = [0, 0]
        while time.monotonic() < deadline:
            counts = [int(ch(f'SELECT count() AS n FROM {table} FINAL WHERE device_id={{device:String}}', device=device)[0]['n'])
                      for table in ('logs_v2', 'log_failures')]
            if sum(counts) == len(rows):
                break
            time.sleep(.5)
        report['normal_rows'], report['failure_rows'] = counts
        report['checks']['all_rows_routed'] = sum(counts) == len(rows)
        if not report['checks']['all_rows_routed']:
            raise RuntimeError('storage count did not reach accepted count')
        reasons = ch('SELECT failure_reason,count() AS n FROM log_failures FINAL WHERE device_id={device:String} GROUP BY failure_reason', device=device)
        report['failure_reasons'] = {row['failure_reason']: row['n'] for row in reasons}
        stats = Counter()
        routes = Counter()
        with (private / 'detail.ndjson').open('w', encoding='utf-8') as details:
            for index, row in enumerate(rows):
                source_name = device + '/' + row['relative_source']
                query = urllib.parse.urlencode({'device_id': device, 'source': source_name, 'offset': row['offset']})
                status, body = http('GET', API + '/api/v1/logs/detail?' + query)
                if status != 200:
                    (private / f'detail-error-{index}.json').write_bytes(body)
                    report['failures'].append({'sample': index, 'check': 'detail_http', 'status': status})
                    continue
                detail = json.loads(body)
                details.write(json.dumps({'sample': index, 'response': detail}, ensure_ascii=False) + '\n')
                routes[detail.get('storage_status')] += 1
                original = row['raw'].encode('utf-8')
                restored = detail.get('raw', '').encode('utf-8')
                if original == restored:
                    stats['raw_bytes_equal'] += 1
                else:
                    report['failures'].append({'sample': index, 'check': 'raw_bytes',
                        'expected_sha256': hashlib.sha256(original).hexdigest(),
                        'actual_sha256': hashlib.sha256(restored).hexdigest()})
                if row['parsed'] is not None:
                    expected_data = {key: value for key, value in row['parsed']['data'].items() if key not in PROMOTED}
                    if equivalent(detail.get('data'), expected_data):
                        stats['remaining_data_equal'] += 1
                    else:
                        report['failures'].append({'sample': index, 'check': 'remaining_data_types_and_values'})
                    data = row['parsed']['data']
                    expected_promoted = {'method': data.get('mth') or '', 'result': data.get('result'),
                        'err_text': data.get('err'), 'reason': data.get('reason'),
                        'carrier_id': data.get('carrier_id') if data.get('carrier_id') is not None else data.get('carrier'),
                        'port_id': data.get('port_id'), 'node': data.get('node'), 'alarm_name': data.get('name')}
                    if all(equivalent(detail.get(key), value) for key, value in expected_promoted.items()):
                        stats['promoted_values_equal'] += 1
                    else:
                        report['failures'].append({'sample': index, 'check': 'promoted_values'})
                if (index + 1) % 100 == 0:
                    print(f'DETAIL checked={index + 1} mismatches={len(report["failures"])}', flush=True)
        valid = sum(row['parsed'] is not None for row in rows)
        report['comparison_counts'] = dict(stats)
        report['detail_route_counts'] = dict(routes)
        report['checks']['all_raw_bytes_equal'] = stats['raw_bytes_equal'] == len(rows)
        report['checks']['all_remaining_data_types_and_values_equal'] = stats['remaining_data_equal'] == valid
        report['checks']['all_promoted_values_equal'] = stats['promoted_values_equal'] == valid
        report['passed'] = all(report['checks'].values()) and not report['failures']
        print(f'RESULT passed={report["passed"]} normal={counts[0]} failed={counts[1]} mismatches={len(report["failures"])}', flush=True)
    except Exception as error:
        report['error_type'] = type(error).__name__
        raise
    finally:
        public.parent.mkdir(parents=True, exist_ok=True)
        public.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding='utf-8')
        (private / 'report.json').write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding='utf-8')
    if not report['passed']:
        raise SystemExit(1)


if __name__ == '__main__':
    main()
