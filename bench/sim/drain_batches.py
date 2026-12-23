# /// script
# requires-python = ">=3.10"
# dependencies = ["psutil>=7.2,<8"]
# ///
"""Compare consumption of identical preloaded Kafka backlogs in fresh local stacks.

Replays completed files under data/, then starts a fresh backend with consumption enabled.
No generator runs during drain measurement. Test data and volumes are preserved.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import shutil
import sys
import threading
import time
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from bench.sim import compare_batches as probe
from bench.sim.batch_stack import compose_config
from bench.sim.legacy_writer import require_legacy_writer


def manifest(source):
    digest = hashlib.sha256()
    for path in sorted(source.rglob('*.jsonl')):
        digest.update(path.relative_to(source).as_posix().encode())
        digest.update(b'\0')
        with path.open('rb') as stream:
            while block := stream.read(1024 * 1024):
                digest.update(block)
        digest.update(b'\0')
    return digest.hexdigest()


def wait_for(condition, seconds=180):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            if condition():
                return
        except (OSError, ValueError):
            pass
        time.sleep(.5)
    raise RuntimeError('test phase exceeded its time budget')


def resource_peaks(rows, project):
    result = {}
    for service in ('backend', 'kafka', 'clickhouse'):
        samples = [item for row in rows for item in row['containers']
                   if item['Name'] == f'{project}-{service}-1']
        if not samples:
            raise RuntimeError(f'no resource samples for {service}')
        peak = max(samples, key=lambda item: float(item['MemPerc'].strip('%')))
        result[service] = {'memory': peak['MemUsage'], 'limit_percent': float(peak['MemPerc'].strip('%')),
                           'cpu_peak_percent': max(float(item['CPUPerc'].strip('%')) for item in samples)}
    return result


def run_case(source, expected, source_hash, project, batch, runtime_image, jar=None, content_digest=False):
    jar = require_legacy_writer(jar or ROOT / 'backend/build/libs/backend-0.0.1-SNAPSHOT.jar')
    probe.PROJECT = project
    probe.DATA = ROOT / 'data/scratch/QA-910/batches' / project / 'reports'
    probe.DATA.mkdir(parents=True)
    config = ROOT / 'bench/results/qa910' / f'{project}.compose.json'
    config.parent.mkdir(parents=True, exist_ok=True)
    stack = compose_config(ROOT, project, batch, runtime_image)
    backend = stack['services']['backend']
    if jar is not None:
        backend['volumes'][0]['source'] = str(Path(jar).resolve(strict=True))
    backend['environment']['OHT_PIPELINE_AUTO_STARTUP'] = 'false'
    backend['healthcheck']['test'][-1] = 'curl -fsS http://127.0.0.1:8080/actuator/health/liveness >/dev/null'
    config.write_text(json.dumps(stack, indent=2), encoding='utf-8')
    destination = probe.DATA.parent / 'runs' / 'replay'
    if destination.resolve().is_relative_to(source.resolve()):
        raise ValueError('source must not contain the generated test destination')
    shutil.copytree(source, destination)
    if manifest(destination) != source_hash:
        raise RuntimeError('copied input does not match the source')
    print(json.dumps({'phase': 'preloading', 'project': project, 'batch': batch}), flush=True)
    try:
        probe.compose(['up', '-d'], config)
        wait_for(lambda: probe.get_json(probe.BACKEND + '/actuator/health/liveness')['status'] == 'UP')
        wait_for(lambda: probe.numeric_health()['ingested'] == expected and probe.numeric_health()['lag'] == expected)
        before = probe.numeric_health()
        if before['stored'] != 0 or int(probe.ch('SELECT count() AS n FROM oht.logs')[0]['n']) != 0:
            raise RuntimeError('store must remain empty during preload')
        probe.compose(['stop', 'agent', 'backend'], config)
        backend['environment']['OHT_PIPELINE_AUTO_STARTUP'] = 'true'
        config.write_text(json.dumps(stack, indent=2), encoding='utf-8')

        samples, docker_rows = [], []
        stop = threading.Event()
        stats = threading.Thread(target=probe.docker_samples, args=(stop, docker_rows), daemon=True)
        stats.start()
        started = time.monotonic()
        print(json.dumps({'phase': 'draining', 'project': project, 'batch': batch, 'records': expected}), flush=True)
        try:
            probe.compose(['up', '-d', '--no-deps', 'backend'], config)
            wait_for(lambda: probe.get_json(probe.BACKEND + '/actuator/health/liveness')['status'] == 'UP')
            while True:
                row = {'elapsed': time.monotonic() - started, **probe.numeric_health(),
                       'heap_used': probe.metric_value('jvm.memory.used', 'VALUE', 'area:heap')}
                samples.append(row)
                if row['stored'] == expected and row['lag'] == 0:
                    break
                if time.monotonic() - started > 180:
                    raise RuntimeError('backlog did not drain within the time budget')
                time.sleep(.5)
        finally:
            stop.set()
            stats.join(timeout=20)

        db = probe.ch("SELECT count() AS rows, countIf(parse_status='INVALID') AS invalid FROM oht.logs FINAL")[0]
        metrics = probe.metrics_snapshot()
        digest = None
        if content_digest:
            # Only the hash is retained. Raw rows pass through bounded HTTP read buffers, never a public artifact.
            sql = ("SELECT device_id,source,offset,log_family,log_type,raw,data_json,parse_status,parse_error "
                   "FROM oht.logs FINAL ORDER BY device_id,source,offset FORMAT JSONEachRow")
            request = urllib.request.Request(probe.CH, data=sql.encode(), headers=probe.HEADERS)
            hashed = hashlib.sha256()
            with urllib.request.urlopen(request, timeout=120) as response:
                while chunk := response.read(1024 * 1024):
                    hashed.update(chunk)
            digest = hashed.hexdigest()
        (probe.DATA / 'drain-samples.json').write_text(json.dumps(
            {'samples': samples, 'docker_samples': docker_rows, 'db': db, 'metrics': metrics}, indent=2),
            encoding='utf-8')
        # Flush only this disposable test server's system logs before aggregate timing queries.
        request = urllib.request.Request(probe.CH, data=b'SYSTEM FLUSH LOGS', headers=probe.HEADERS)
        with urllib.request.urlopen(request, timeout=30) as response:
            response.read()
        inserts = probe.ch("""SELECT count() AS queries, sum(q.written_rows) AS written_rows,
            round(avg(q.written_rows),2) AS mean_rows,
            dateDiff('microsecond',min(query_start_time_microseconds),max(event_time_microseconds))/1000000.0 AS span_seconds,
            sum(query_duration_ms)/1000.0 AS query_seconds,
            quantilesExact(0.5,0.95,0.99)(query_duration_ms) AS duration_ms
            FROM system.query_log AS q WHERE type='QueryFinish' AND query_kind='Insert'
            AND has(tables,'oht.logs') AND startsWith(query_id,'oht-store-')""")[0]
        if int(db['rows']) != expected or int(db['invalid']) or int(inserts['written_rows']) != expected:
            raise RuntimeError('database cardinality/parsing/INSERT count verification failed')
        if samples[-1]['quarantined'] or samples[-1]['failing_partitions'] or samples[-1]['retention_lost']:
            raise RuntimeError('unexpected quarantine, storage failure or retention loss')
        result = {'project': project, 'batch_limit': batch, 'source_lines': expected, 'source_sha256': source_hash,
                  'db': db, 'inserts': inserts, 'metrics_since_consumer_boot': metrics,
                  'resources': resource_peaks(docker_rows, project),
                  'peak_heap_used_bytes': max(row['heap_used'] for row in samples),
                  'restart_to_lag_zero_seconds': samples[-1]['elapsed'], 'final_health': samples[-1],
                  'complete': True}
        if content_digest:
            result['stored_content_sha256'] = digest
        (probe.DATA / 'drain-result.json').write_text(json.dumps(
            {**result, 'samples': samples, 'docker_samples': docker_rows}, indent=2), encoding='utf-8')
        print(json.dumps({'phase': 'measured', **result}), flush=True)
        return result
    finally:
        probe.compose(['down', '--remove-orphans'], config)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', type=Path, required=True, help='completed generator output tree under data/')
    parser.add_argument('--batches', type=int, nargs='+', default=[500, 1000, 2000])
    parser.add_argument('--runtime-image', default='qa910-backend-runtime:local')
    parser.add_argument('--jar', type=Path, required=True, help='immutable pre-STO-403 logs/raw backend JAR')
    args = parser.parse_args()
    source = args.source.resolve()
    if not source.is_dir() or not source.is_relative_to(ROOT / 'data'):
        parser.error('--source must be an existing completed output directory under data/')
    if any(not 1 <= value <= 10000 for value in args.batches):
        parser.error('batch limits must be 1..10000')
    counts = probe.source_counts(source)
    if not counts['lines']:
        parser.error('source contains no JSONL records')
    source_hash = manifest(source)
    campaign = uuid.uuid4().hex[:8]
    report = ROOT / 'bench/results/qa910' / f'drain-batches-{campaign}.json'
    report.parent.mkdir(parents=True, exist_ok=True)
    results = []
    for index, batch in enumerate(args.batches, 1):
        project = f'qa910-drain-{campaign}-{index}-b{batch}'
        results.append(run_case(source, counts['lines'], source_hash, project, batch, args.runtime_image, jar=args.jar))
        report.write_text(json.dumps(results, indent=2), encoding='utf-8')
    print(json.dumps({'phase': 'complete', 'report': str(report)}), flush=True)


if __name__ == '__main__':
    main()
