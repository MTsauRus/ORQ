"""Replay saved local content queries after the explicitly approved memory change.

Reads the existing API/DB only. Request/response bodies and EXPLAIN text remain
under data/. Public results contain timings, resource counters and assertions.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
from pathlib import Path
import time

import benchmark_content as b


DEFAULT_NAMES = [
    'without_content_device_1hour',
    'tokens_common_device_1hour',
    'tokens_cursor_page2_device_1hour',
    'tokens_cursor_page3_device_1hour',
    'tokens_common_all_1min',
    'tokens_common_all_1hour',
    'field_string_eq_all_1hour',
    'field_number_eq_all_1hour',
    'without_content_all_1hour',
    'tokens_common_multi_1hour',
]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--cases', type=Path, required=True)
    parser.add_argument('--baseline', type=Path, required=True)
    parser.add_argument('--repeats', type=int, default=3)
    parser.add_argument('--case', action='append', dest='names')
    args = parser.parse_args()
    saved = json.loads(args.cases.read_text(encoding='utf-8'))
    by_name = {case['name']: case for case in saved}
    cases = [by_name[name] for name in (args.names or DEFAULT_NAMES)]
    baseline = json.loads(args.baseline.read_text(encoding='utf-8'))
    baseline_summary = {row['case']: row for row in baseline['summary']}
    baseline_requests = {(row['case'], row['round']): row for row in baseline['requests']}
    tag = dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    private = b.ROOT / 'data/scratch/BUF-307/search' / ('memory-3g-' + tag)
    private.mkdir(parents=True)
    out = b.ROOT / 'bench/sim/results' / ('buf307-query-memory-3g-' + tag + '.json')
    b.write(private / 'cases.json', cases)

    dataset = b.ch("""SELECT count() AS rows,countIf(parse_status='INVALID') AS invalid
        FROM oht.logs FINAL""")[0]
    schema = b.ch("""SELECT engine,sorting_key,primary_key,partition_key
        FROM system.tables WHERE database='oht' AND name='logs'""")
    indexes = b.ch("""SELECT name,type,expr FROM system.data_skipping_indices
        WHERE database='oht' AND table='logs'""")
    projections = b.ch("""SELECT name,type FROM system.projections
        WHERE database='oht' AND table='logs'""")
    if int(dataset['rows']) != int(baseline['dataset']['rows']):
        raise RuntimeError('Dataset row count differs from baseline; review before comparison')

    # EXPLAIN analyzes the same table, bounds, FINAL and ordering without running
    # a data scan. It isolates the index impact of adding a device predicate.
    one = by_name['without_content_device_1hour']['body']
    parameters = {'param_from': str(b.millis(one['from'])),
                  'param_to': str(b.millis(one['to'])),
                  'param_device': one['deviceIds'][0]}
    plans = {}
    for scope, device_clause in [('all', ''), ('device', ' AND device_id={device:String}')]:
        plans[scope] = b.ch("""EXPLAIN indexes=1
            SELECT device_id,source,offset,event_time FROM oht.logs FINAL
            WHERE event_time>=fromUnixTimestamp64Milli({from:Int64},'UTC')
              AND event_time<fromUnixTimestamp64Milli({to:Int64},'UTC')"""
            + device_clause + " ORDER BY event_time DESC,device_id DESC,source DESC,offset DESC LIMIT 51",
            parameters)
    b.write(private / 'index-plans.json', plans)
    # Avoid exporting any predicate text (device IDs can occur in EXPLAIN).
    plan_sizes = {scope: [str(next(iter(row.values()))).strip() for row in rows
                         if str(next(iter(row.values()))).strip().startswith(('Parts:', 'Granules:'))]
                  for scope, rows in plans.items()}
    report = {
        'run': tag, 'target': 'local Spring POST /api/v1/logs/search; approved 3GiB query memory',
        'started_unix': time.time(), 'dataset': dataset, 'integrity_passed': False,
        'repeats': args.repeats, 'case_count': len(cases), 'requests': [],
        'baseline': str(args.baseline.as_posix()),
        'input_cases_sha256': hashlib.sha256(args.cases.read_bytes()).hexdigest(),
        'expected_settings': {'memory_bytes': 3221225472, 'threads': 2,
                              'timeout_seconds': 10, 'client_retries': 3},
        'schema': schema, 'indexes': indexes, 'projections': projections,
        'explain_selected_ranges': plan_sizes,
        'limitations': [
            'Only the API query memory limit was raised; container resources, SQL and dataset unchanged.',
            'Services restarted since baseline; caches are not identical. Sequential observations, not p95 or capacity.',
            'Known input/raw/offset integrity failure remains; response checks validate stored content only.',
            'A 503 duration is time until failure, not successful search latency.',
            'EXPLAIN probes isolate device/time filtering; full API expressions add other work.',
        ],
    }
    b.write(out, report)
    print(json.dumps({'prepared': True, 'report': str(out.relative_to(b.ROOT)),
                      'dataset': dataset, 'index_ranges': plan_sizes}), flush=True)
    for round_no in range(1, args.repeats + 1):
        state = {}
        for case in cases:
            result, st = b.run_case(case, round_no, state.get(case['cursor_parent']), private)
            if result.get('status') == 200:
                old = baseline_requests.get((case['name'], round_no), {})
                if old.get('status') == 200 and old.get('identity_digest'):
                    result['checks']['same_identities_as_baseline'] = result['identity_digest'] == old['identity_digest']
                    result['passed'] = result['passed'] and result['checks']['same_identities_as_baseline']
            report['requests'].append(result)
            state[case['name']] = st
            b.write(out, report)
            print(json.dumps({key: result.get(key) for key in
                  ['case', 'round', 'status', 'seconds', 'rows', 'passed', 'error', 'skipped']}), flush=True)
            if result.get('status') is None:
                raise RuntimeError('No completed HTTP response; stop before sending overlapping requests')
        time.sleep(10)
        b.attach_db_stats(report)
        b.summarize(report)
        report['comparison'] = [
            {'case': row['case'], 'baseline': baseline_summary[row['case']], 'current': row}
            for row in report['summary']
        ]
        completed = [row for row in report['requests'] if row.get('db', {}).get('attempts')]
        report['settings_verified'] = bool(completed) and all(
            row['db']['configured_memory_limits'] == ['3221225472']
            and row['db']['configured_threads'] == ['2']
            and row['db']['configured_timeouts'] == ['10'] for row in completed)
        b.write(out, report)
        print(json.dumps({'round_finished': round_no, 'settings_verified': report['settings_verified'],
                          'matched_db_records': report['db_telemetry']['matched_records'],
                          'summary': [{'case': row['case'], 'statuses': row['statuses'],
                                       'db_error_codes': row['db_error_codes'],
                                       'peak_memory_mib': round(row['peak_query_memory_bytes']/1048576, 2)}
                                      for row in report['summary']]}), flush=True)
        if not report['settings_verified']:
            raise RuntimeError('Observed query settings differ from the approved comparison')
    report['finished_at'] = dt.datetime.now(dt.timezone.utc).isoformat()
    report['all_expected_outcomes_passed'] = all(row.get('passed', False) for row in report['requests'])
    b.write(out, report)
    print(json.dumps({'finished': True, 'report': str(out.relative_to(b.ROOT)),
                      'requests': len(report['requests']),
                      'passed': sum(row.get('passed', False) for row in report['requests'])}), flush=True)


if __name__ == '__main__':
    main()
