"""Export allowlisted numeric evidence. Payloads, logs, and host identifiers stay private."""
from pathlib import Path
import argparse
import json
import math
import re
from paths import OUT

DEST = Path(__file__).resolve().parent / 'results' / '2026-11-02'
RUN_FIELDS = ('label', 'concurrency', 'batch', 'heap_mib', 'insert_cap', 'passed',
              'drain_seconds', 'records_per_s', 'central_records_per_s', 'insert_mean_ms',
              'mean_batch_rows', 'insert_failures', 'gc_seconds', 'heap_peak_bytes',
              'cpu_peak', 'rebalance_total', 'sample_count', 'pool')
LIVE_FIELDS = ('label', 'concurrency', 'batch', 'target_rate', 'passed', 'accepted_full',
               'kafka_offsets', 'stored_full', 'load_complete_seconds', 'drained_seconds',
               'post_load_drain_seconds', 'peak_lag', 'steady_lag_slope', 'insert_failures',
               'ingest_records_per_s', 'http_p95_ms', 'schedule_delay_p95_ms',
               'schedule_delay_max_ms', 'http_non_200', 'gc_store_seconds',
               'gc_ingest_seconds', 'producer_queue_ms_peak', 'producer_request_ms_peak',
               'producer_errors', 'producer_retries', 'quarantined', 'retention_lost')
VERIFY_FIELDS = ('rows', 'identities', 'raw_bytes', 'offset_sum', 'failure_rows')
CHECK_FIELDS = ('io_wait_normalized_max', 'io_wait_normalized_mean',
                'fetch_queue_p95_snapshot_max_ms', 'observed_cgroup_oom_kill_max',
                'observer_samples', 'windows_available_phys_min_bytes',
                'windows_available_commit_min_bytes', 'windows_memory_load_max_pct')


def subset(value, fields):
    return {k: value[k] for k in fields if k in value}


def safe_run(value):
    result = subset(value, RUN_FIELDS)
    result['verified'] = subset(value['verified'], VERIFY_FIELDS)
    return result


def validate(data):
    expected = {(c, b) for c in (1, 2, 4, 6, 8, 12, 24)
                for b in (500, 100, 2000, 3000, 4000, 5000)}
    matrix = data['matrix']
    if len(matrix) != 42 or {(r['concurrency'], r['batch']) for r in matrix} != expected:
        raise ValueError('Matrix is incomplete or contains duplicate configurations')
    if len(data['runs']) != 54 or len(data['live']) != 3 or len(data['pool']) != 4:
        raise ValueError('Expected 54 drain runs and 3 unique-input steady trials')
    for r in data['runs'] + data['matrix'] + data['pool']:
        if r['passed'] is not True or r['verified']['rows'] != 1_200_000:
            raise ValueError('Unverified drain trial')
        if r['verified']['identities'] != 1_200_000 or r['verified']['failure_rows'] != 0:
            raise ValueError('Drain identity/failure mismatch')
        if r['verified']['raw_bytes'] != 384_649_000 or r['verified']['offset_sum'] != 230_962_503_000:
            raise ValueError('Drain byte-length/offset mismatch')
    for r in data['live']:
        if r['passed'] is not True or not all(r[k] == 4_194_304 for k in
                                            ('accepted_full', 'kafka_offsets', 'stored_full')):
            raise ValueError('Steady trial physical count mismatch')
        expected_verify = dict(rows=4_194_304, identities=4_194_304,
                               raw_bytes=1_343_037_440, offset_sum=688_517_038_080,
                               failure_rows=0)
        if r['verified'] != expected_verify:
            raise ValueError('Steady trial verification mismatch')
    if any(r['insert_failures'] for r in data['runs'] + data['live']):
        raise ValueError('INSERT failures must not be published as success')
    # Only labels and immutable source/image hashes may be strings in evidence.
    def check(value, key=''):
        if isinstance(value, dict):
            for k, v in value.items():
                check(v, k)
        elif isinstance(value, list):
            for item in value:
                check(item, key)
        elif isinstance(value, str):
            patterns = {'label': r'[a-z0-9-]+', 'source_revision': r'[a-f0-9]{40}',
                        'image_id': r'sha256:[a-f0-9]{64}'}
            if key not in patterns or re.fullmatch(patterns[key], value) is None:
                raise ValueError('Non-allowlisted string in numeric evidence: ' + key)
        elif isinstance(value, float) and not math.isfinite(value):
            raise ValueError('Non-finite evidence value')
    check(data)


def export(source=OUT, destination=DEST):
    full = json.loads((source / 'final-results.json').read_text(encoding='utf-8'))
    live = []
    for r in full['live']:
        item = subset(r, LIVE_FIELDS)
        item['verified'] = subset(r['verified'], VERIFY_FIELDS)
        live.append(item)
    checks = subset(full['additional_checks'], CHECK_FIELDS)
    checks['db_error_event_counter_max'] = subset(
        full['additional_checks']['db_error_event_counter_max'],
        ('DelayedInserts', 'RejectedInserts', 'FailedInsertQuery'))
    provenance = json.loads((source / 'provenance.json').read_text(encoding='utf-8'))
    data = dict(schema_version=1, matrix=[safe_run(r) for r in full['matrix']],
                runs=[safe_run(json.loads(p.read_text(encoding='utf-8')))
                      for p in sorted((source / 'results').glob('*/summary.json'))],
                pool=[safe_run(r) for r in full['pool']], live=live,
                selection=full['selection'], recommended=full['recommended'],
                additional_checks=checks,
                source_revision=provenance['source_revision'], image_id=provenance['image_id'])
    validate(data)
    destination.mkdir(parents=True, exist_ok=True)
    (destination / 'measurements.json').write_text(
        json.dumps(data, ensure_ascii=False, indent=2, allow_nan=False) + '\n', encoding='utf-8')
    # Post-change default binding and backend regression evidence are separate from historical timings.
    for name in ('defaults-smoke-summary.json', 'backend-defaults-test-summary.json'):
        path = source / name
        if path.exists():
            value = json.loads(path.read_text(encoding='utf-8'))
            if name.startswith('defaults'):
                keys = ('passed','concurrency','consumer_members','assigned_partitions','max_poll_records',
                        'concurrency_environment_override','poll_environment_override','accepted','stored','lag',
                        'store_heap_mib','store_container_mib')
                verified = subset(value['verified'], ('rows', 'identities'))
                value = subset(value, keys)
                value['verified'] = verified
                if verified != {'rows': 128, 'identities': 128}:
                    raise ValueError('Default smoke identity mismatch')
                if not (value['passed'] and value['concurrency'] == value['consumer_members'] == 12
                        and value['max_poll_records'] == 3000 and value['accepted'] == value['stored'] == 128
                        and value['lag'] == 0 and not value['concurrency_environment_override']
                        and not value['poll_environment_override']):
                    raise ValueError('Default configuration smoke failed')
            else:
                value = subset(value, ('tests','failures','errors','skipped','suites'))
                if value['tests'] == 0 or value['failures'] or value['errors']:
                    raise ValueError('Backend regression failed')
            (destination / name).write_text(json.dumps(value, indent=2) + '\n', encoding='utf-8')
    return data


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--validate-only', action='store_true')
    args = parser.parse_args()
    if args.validate_only:
        validate(json.loads((DEST / 'measurements.json').read_text(encoding='utf-8')))
        print('Verified published evidence: 42 configurations, 57 successful trials')
    else:
        export()
        print('Published allowlisted numeric evidence to', DEST)
