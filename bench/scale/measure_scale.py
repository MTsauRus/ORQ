"""Fixed-rate ingest comparison with delivery-set checks and optional concurrent queries.

No lifecycle changes by default. Explicit --store-outage-seconds injects and restores
ClickHouse faults in dedicated test projects only. Each trial has a unique synthetic
source. HTTP ACK, persistence and ambiguous delivery are reported separately.
"""
from __future__ import annotations

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import datetime as dt
import http.client
import json
import os
from pathlib import Path
import platform
import subprocess
import threading
import time
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen
import uuid

from query_load import QueryLoad, percentiles


def docker(command):
    return subprocess.run(['docker', *command], check=True, capture_output=True,
                          text=True, timeout=15).stdout


def snapshot(project):
    """Only this project's resource/role metadata. Never save full env or credentials."""
    if not project:
        return {'status': 'NOT_REQUESTED'}
    ids = docker(['ps', '-q', '--filter', 'label=com.docker.compose.project=' + project]).split()
    if not ids:
        raise RuntimeError('no running containers for project ' + project)
    result = []
    for container in json.loads(docker(['inspect', *ids])):
        safe_env = [item for item in container['Config']['Env']
                    if item.startswith(('SPRING_PROFILES_ACTIVE=', 'JAVA_TOOL_OPTIONS='))]
        result.append({'id': container['Id'], 'name': container['Name'], 'image_id': container['Image'],
                       'role_and_heap': safe_env, 'memory_limit_bytes': container['HostConfig']['Memory']})
    stats = [json.loads(line) for line in docker(['stats', '--no-stream', '--format', '{{json .}}', *ids]).splitlines()]
    return {'epoch': time.time(), 'containers': result, 'stats': stats}


def observe(containers):
    ids = [container['id'] for container in containers]
    sample = {'epoch': time.time(), 'stats': [json.loads(line) for line in
              docker(['stats', '--no-stream', '--format', '{{json .}}', *ids]).splitlines()], 'jvm': {}}
    for container in containers:
        if not container['role_and_heap']:
            continue
        output = docker(['exec', container['id'], 'curl', '-fsS', '--max-time', '3',
                         'http://127.0.0.1:8080/actuator/metrics/jvm.memory.used?tag=area:heap'])
        meters = json.loads(output)
        sample['jvm'][container['name']] = {'heap_used_bytes': meters['measurements'][0]['value']}
        if any(role in item for item in container['role_and_heap'] for role in
               ['SPRING_PROFILES_ACTIVE=store', 'SPRING_PROFILES_ACTIVE=all']):
            output = docker(['exec', container['id'], 'curl', '-sS', '--max-time', '8',
                             'http://127.0.0.1:8080/actuator/health'])
            pipeline = json.loads(output).get('components', {}).get('pipeline', {}).get('details', {})
            sample['jvm'][container['name']]['kafka_lag'] = pipeline.get('kafkaLag')
    return sample


def stored_offsets(args, source):
    # Source is generated internally from a UUID, never interpolated from external input.
    sql = f"SELECT toString(`offset`) AS offset FROM logs FINAL WHERE device_id='OHT-BENCH' AND source='{source}' FORMAT JSONEachRow"
    url = args.clickhouse.rstrip('/') + '/?' + urlencode(
        {'user': args.ch_user, 'password': os.environ.get('OHT_CLICKHOUSE_PASSWORD', 'oht_local_dev'), 'database': 'oht'})
    with urlopen(Request(url, data=sql.encode(), method='POST'), timeout=10) as response:
        return {int(json.loads(line)['offset']) for line in response if line.strip()}


def store_outage(args, start, cancel, events):
    """Inject the same storage dependency outage in all/split, restoring it even on failure."""
    root = Path(__file__).resolve().parents[2]
    if args.project == 'oht-lb-scale':
        compose = ['docker', 'compose', '--env-file', 'infra/lb/lb.scale.env.example',
                   '-p', args.project, '-f', 'infra/compose.lb.scale.yml']
    elif args.project == 'oht-lb-all-bench':
        compose = ['docker', 'compose', '--env-file', 'bench/scale/all.env.example', '-p', args.project,
                   '-f', 'infra/compose.lb.yml', '-f', 'bench/scale/compose.all.yml']
    else:
        events.append({'error': 'storage fault allowed only in dedicated test projects'})
        return
    if cancel.wait(max(0, start + 3 - time.monotonic())):
        return
    try:
        subprocess.run(compose + ['stop', '-t', '5', 'clickhouse'], cwd=root, check=True,
                       capture_output=True, timeout=30)
        events.append({'event': 'clickhouse_stopped', 'epoch': time.time()})
        cancel.wait(args.store_outage_seconds)
    except (OSError, subprocess.SubprocessError) as error:
        events.append({'error': type(error).__name__})
    finally:
        try:
            subprocess.run(compose + ['up', '-d', '--no-build', '--pull', 'never', '--wait',
                                      '--wait-timeout', '90', 'clickhouse'], cwd=root,
                           check=True, capture_output=True, timeout=120)
            events.append({'event': 'clickhouse_restored', 'epoch': time.time()})
        except (OSError, subprocess.SubprocessError) as error:
            events.append({'error': 'restore_' + type(error).__name__})


def phase(args, seconds, label):
    run = 'srv208-' + uuid.uuid4().hex[:16]
    source = run + '/OHT-BENCH/SideLogger/SIDEA_synthetic.jsonl'
    now = dt.datetime.now(dt.timezone.utc)
    stamp = now.isoformat(timespec='milliseconds')
    raw = json.dumps({'time': stamp, 'lvl': 'INFO', 'grp': 'BENCH', 'ev': 'SCALE',
                      'data': {'padding': 'x' * args.padding}}, separators=(',', ':'))
    stride = len(raw.encode()) + 1
    total = max(1, int(seconds * args.rate))
    start = time.monotonic() + .2
    stop = threading.Event()
    failures = 0
    lock = threading.Lock()
    load = QueryLoad(args.base_url, args.query_rate, 'OHT-BENCH',
                     (now - dt.timedelta(minutes=1)).isoformat(), (now + dt.timedelta(minutes=10)).isoformat())
    before = snapshot(args.project)
    monitor_stop = threading.Event()
    samples = []

    def monitor():
        while not monitor_stop.is_set():
            try:
                samples.append(observe(before['containers']))
            except (OSError, ValueError, subprocess.SubprocessError) as error:
                samples.append({'epoch': time.time(), 'error': type(error).__name__})
            monitor_stop.wait(2)

    monitor_thread = threading.Thread(target=monitor, daemon=True) if args.project else None
    if monitor_thread:
        monitor_thread.start()
    # Start scheduling after resource observation, which can take several seconds.
    start = time.monotonic() + .2
    load.start()
    start_epoch = time.time() + .2
    fault_cancel = threading.Event()
    fault_events = []
    fault_thread = None
    if getattr(args, 'store_outage_seconds', 0) > 0 and label != 'warmup':
        fault_thread = threading.Thread(target=store_outage, args=(args, start, fault_cancel, fault_events), daemon=True)
        fault_thread.start()
    cpu_start = time.process_time()

    def worker(index):
        nonlocal failures
        u = urlsplit(args.base_url)
        connection_type = http.client.HTTPSConnection if u.scheme == 'https' else http.client.HTTPConnection
        connection = connection_type(u.hostname, u.port, timeout=args.timeout)
        rows = []
        try:
            for seq in range(index, total, args.connections):
                if stop.is_set():
                    break
                due = start + seq / args.rate
                if stop.wait(max(0, due - time.monotonic())):
                    break
                late = max(0, time.monotonic() - due) * 1000
                collected = dt.datetime.now(dt.timezone.utc).isoformat(timespec='microseconds')
                offsets = [(seq * args.batch + i) * stride for i in range(args.batch)]
                body = ('\n'.join(json.dumps({'device_id': 'OHT-BENCH', 'source': '/logs/' + source,
                         'offset': offset, 'collected_at': collected, 'raw': raw}, separators=(',', ':'))
                         for offset in offsets) + '\n').encode()
                began = time.perf_counter()
                status, accepted, error = 0, 0, ''
                try:
                    connection.request('POST', '/api/v1/logs', body, {'Content-Type': 'application/x-ndjson'})
                    response = connection.getresponse()
                    content = response.read()
                    status = response.status
                    decoded = json.loads(content)
                    accepted = decoded.get('accepted', 0) if status == 200 else 0
                    error = decoded.get('error', '')
                except (OSError, http.client.HTTPException, ValueError):
                    connection.close()
                    error = 'TRANSPORT_OR_RESPONSE'
                ok = status == 200 and accepted == args.batch
                rows.append({'seq': seq, 'status': status, 'accepted': accepted, 'ok': ok, 'error': error,
                             'ms': (time.perf_counter() - began) * 1000, 'late': late, 'bytes': len(body)})
                if not ok:
                    with lock:
                        failures += 1
                        if failures >= args.max_errors:
                            stop.set()
        finally:
            connection.close()
        return rows

    try:
        with ThreadPoolExecutor(max_workers=args.connections) as pool:
            rows = [row for group in pool.map(worker, range(args.connections)) for row in group]
    finally:
        ingest_end = time.monotonic()
        query_result = load.finish()
        fault_cancel.set()
        if fault_thread:
            fault_thread.join(timeout=155)
            if fault_thread.is_alive() or any('error' in event for event in fault_events):
                raise RuntimeError('storage fault or restoration failed: ' + json.dumps(fault_events))
        monitor_stop.set()
        if monitor_thread:
            monitor_thread.join(timeout=30)
            if monitor_thread.is_alive():
                raise RuntimeError('resource monitor did not stop')
    cpu_seconds = time.process_time() - cpu_start
    confirmed = {((r['seq'] * args.batch + i) * stride) for r in rows if r['ok'] for i in range(args.batch)}
    attempted = {((r['seq'] * args.batch + i) * stride) for r in rows for i in range(args.batch)}
    deadline = time.monotonic() + args.store_timeout
    while True:
        actual = stored_offsets(args, source)
        if confirmed <= actual or time.monotonic() >= deadline:
            break
        time.sleep(.5)
    observed = time.monotonic()
    elapsed = max(.001, ingest_end - start)
    errors = sum(not r['ok'] for r in rows)
    result = {'label': label, 'run': run, 'start_epoch': start_epoch, 'storage_fault_events': fault_events,
              'duration_seconds': elapsed, 'target_rps': args.rate,
              'target_requests': total, 'requests': len(rows), 'actual_rps': len(rows) / elapsed,
              'batch_lines': args.batch, 'connections': args.connections, 'raw_bytes_with_newline': stride,
              'statuses': dict(Counter(str(r['status']) for r in rows)),
              'error_codes': dict(Counter(r['error'] for r in rows if r['error'])), 'http_errors': errors,
              'accepted_lines': sum(r['accepted'] for r in rows), 'confirmed_lines': len(confirmed),
              'accepted_lines_per_second': len(confirmed) / elapsed, 'stored_logical_lines': len(actual),
              'stored_lines_per_second_until_observed': len(actual) / max(.001, observed - start),
              'confirmed_missing': len(confirmed - actual), 'unconfirmed_stored': len(actual - confirmed),
              'outside_attempted': len(actual - attempted),
              'identity_match': confirmed == actual and errors == 0,
              'response_ms': percentiles([r['ms'] for r in rows]),
              'scheduler_lateness_ms': percentiles([r['late'] for r in rows]),
              'generator_cpu_seconds': cpu_seconds, 'queries': query_result,
              'resources_before': before, 'resource_samples': samples, 'resources_after': snapshot(args.project)}
    query_ok = args.query_rate == 0 or (query_result['statuses'].get('200', 0) > 0
                                        and set(query_result['statuses']) == {'200'})
    result['queries']['actual_rps'] = sum(query_result['statuses'].values()) / elapsed
    result['passed'] = (result['identity_match'] and len(rows) == total and query_ok)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--base-url', default='http://127.0.0.1:18100')
    parser.add_argument('--clickhouse', default='http://127.0.0.1:18323')
    parser.add_argument('--ch-user', default='oht')
    parser.add_argument('--project', default='oht-lb-scale', help='Docker project to observe; empty disables stats')
    parser.add_argument('--label', required=True, help='configuration name, e.g. split-1 or all-query')
    parser.add_argument('--output', required=True)
    parser.add_argument('--seconds', type=float, default=120)
    parser.add_argument('--warmup', type=float, default=30)
    parser.add_argument('--rate', type=float, default=50)
    parser.add_argument('--connections', type=int, default=4)
    parser.add_argument('--batch', type=int, default=10)
    parser.add_argument('--padding', type=int, default=128)
    parser.add_argument('--query-rate', type=float, default=0)
    parser.add_argument('--trials', type=int, default=3)
    parser.add_argument('--timeout', type=float, default=30)
    parser.add_argument('--store-timeout', type=float, default=120)
    parser.add_argument('--max-errors', type=int, default=10)
    parser.add_argument('--store-outage-seconds', type=float, default=0,
                        help='explicit ClickHouse stop/restore in this dedicated test project; starts at +3s')
    args = parser.parse_args()
    if any(v <= 0 for v in [args.seconds, args.rate, args.connections, args.batch, args.trials,
                            args.timeout, args.store_timeout, args.max_errors]) or min(args.warmup, args.padding, args.query_rate) < 0:
        parser.error('positive counts/durations required; warmup/padding/query-rate must be nonnegative')
    if args.store_outage_seconds < 0 or (args.store_outage_seconds > 0 and (
            args.project not in ['oht-lb-scale', 'oht-lb-all-bench'] or args.seconds < args.store_outage_seconds + 8)):
        parser.error('storage fault requires a dedicated project and seconds >= outage + 8')
    if args.batch * args.rate * max(args.seconds, args.warmup) > 2_000_000:
        parser.error('trial too large for in-memory identity verification; split the run')
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    report = {'kind': 'synthetic short local comparison; not sustained capacity or admission validation',
              'host': platform.platform(), 'logical_cpus': os.cpu_count(),
              'args': vars(args), 'results': []}
    if args.project:
        report['docker_capacity'] = json.loads(docker(['info', '--format',
                                                       '{"cpus":{{.NCPU}},"memory_bytes":{{.MemTotal}}}']))
    if args.warmup:
        warmup = phase(args, args.warmup, 'warmup')
        if not warmup['passed']:
            report['warmup_failure'] = warmup
            output.write_text(json.dumps(report, indent=2), encoding='utf-8')
            raise SystemExit('warmup failed; inspect summary (no raw data)')
    for trial in range(args.trials):
        result = phase(args, args.seconds, f'{args.label}-{trial + 1}')
        report['results'].append(result)
        output.write_text(json.dumps(report, indent=2), encoding='utf-8')
        print(json.dumps({k: result[k] for k in ['label', 'passed', 'actual_rps', 'response_ms', 'confirmed_missing']}), flush=True)
        if not result['passed']:
            raise SystemExit('trial failed; no performance claim should be made')


if __name__ == '__main__':
    main()
