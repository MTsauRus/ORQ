# /// script
# requires-python = ">=3.10"
# dependencies = ["psutil>=7.2,<8"]
# ///
"""Replay an immutable existing manifest through fresh official Fluent Bit agents.

Uses the existing local backend/Kafka/native-JSON ClickHouse stack unchanged.
Does not delete input, rows, volumes, or existing services. Completion here means
input drained; check_native_scale.py independently checks logical identities.
"""
from __future__ import annotations

import argparse
import base64
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import time
import urllib.request

import psutil

ROOT = Path(__file__).resolve().parents[2]
API = 'http://127.0.0.1:19080'
CH = 'http://127.0.0.1:19423'


def now():
    return dt.datetime.now(dt.timezone.utc).isoformat()


def save(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')


def get(url, timeout=10):
    try:
        with urllib.request.urlopen(url, timeout=timeout) as response:
            return json.load(response)
    except urllib.error.HTTPError as error:
        if error.code == 503:
            return json.load(error)
        raise


def ch(sql):
    user = os.getenv('OHT_BENCH_CH_USER', 'oht')
    password = os.getenv('OHT_BENCH_CH_PASSWORD', 'oht_local_dev')
    auth = base64.b64encode(f'{user}:{password}'.encode()).decode()
    request = urllib.request.Request(CH, data=(sql + ' FORMAT JSONEachRow').encode(),
                                     headers={'Authorization': 'Basic ' + auth})
    with urllib.request.urlopen(request, timeout=30) as response:
        return [json.loads(line) for line in response if line.strip()]


def docker(*args, timeout=120):
    process = subprocess.run(['docker', *args], capture_output=True, text=True,
                             encoding='utf-8', timeout=timeout)
    if process.returncode:
        raise RuntimeError('docker command failed: ' + process.stderr[-1000:])
    return process.stdout


def parts():
    return {r['table']: {'rows': int(r['rows']), 'bytes': int(r['bytes']), 'parts': int(r['parts'])}
            for r in ch("SELECT table,sum(rows) AS rows,sum(bytes_on_disk) AS bytes,count() AS parts "
                        "FROM system.parts WHERE active AND database='oht' "
                        "AND table IN ('logs_v2','log_failures') GROUP BY table")}


def agent_metrics(index):
    data = get(f'http://127.0.0.1:{19100 + index}/api/v1/metrics')
    totals = Counter()
    for value in data.get('input', {}).values():
        totals['input_records'] += value.get('records', 0)
    for value in data.get('output', {}).values():
        for key in ('proc_records', 'errors', 'retries', 'retries_failed', 'dropped_records'):
            totals[key] += value.get(key, 0)
    return totals


def metric(name, statistic, tag=None):
    url = API + '/actuator/metrics/' + name
    if tag:
        url += '?tag=' + tag
    value = get(url)
    return next((m['value'] for m in value.get('measurements', [])
                 if m['statistic'] == statistic), 0)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--project', default='sto403-native-200m-20261029')
    ap.add_argument('--base-compose', type=Path,
                    default=ROOT/'bench/results/scale200m/buf307-scale-200m.compose.json')
    ap.add_argument('--manifest', type=Path,
                    default=ROOT/'data/scratch/BUF-307/scale200m/buf307-scale-200m/private/manifest.json')
    ap.add_argument('--start', action='store_true', help='Start fresh agents and monitor to drain.')
    ap.add_argument('--resume', action='store_true', help='Continue the same stopped agents, positions, and report.')
    args = ap.parse_args()
    if not args.project.startswith('sto403-native-') or not all(c.isalnum() or c == '-' for c in args.project):
        raise ValueError('use an isolated sto403-native-* project')
    report = ROOT/'bench/results/STO-403'/args.project
    if report.exists() and not args.resume:
        raise ValueError('report already exists; do not overwrite a prior run')
    if args.resume and not (report/'run.json').exists():
        raise ValueError('resume requires the original run record')
    manifest = json.loads(args.manifest.read_text(encoding='utf-8-sig'))
    if manifest.get('error') or manifest['generated'] != 200_000_000:
        raise ValueError('requires a complete 200M manifest')
    base = json.loads(args.base_compose.read_text(encoding='utf-8-sig'))
    agents = {key: deepcopy(value) for key, value in base['services'].items() if key.startswith('agent-')}
    if len(agents) != 16:
        raise ValueError('expected the approved sixteen-agent configuration')
    source_root = Path(agents['agent-01']['volumes'][0]['source'])
    total_bytes = 0
    for source, item in manifest['files'].items():
        path = (source_root/source).resolve()
        if not path.is_relative_to(source_root.resolve()) or path.stat().st_size != item['bytes']:
            raise ValueError('manifest input size/path mismatch')
        total_bytes += item['bytes']
    if sum(item['rows'] for item in manifest['files'].values()) != manifest['generated']:
        raise ValueError('manifest row sum mismatch')
    if args.resume:
        ids = docker('ps', '-aq', '--filter', f'label=com.docker.compose.project={args.project}').split()
        if len(ids) != 16 or any(c['State']['Running'] for c in json.loads(docker('inspect', *ids))):
            raise ValueError('resume requires the sixteen existing agents to be stopped')
        meta = json.loads((report/'run.json').read_text(encoding='utf-8-sig'))
        if meta['manifest_sha256'] != hashlib.sha256(args.manifest.read_bytes()).hexdigest():
            raise ValueError('resume manifest changed')
        baseline = meta['baseline']
        # Regression fixtures may have been added while agents were stopped. Exclude
        # their current physical rows without counting them toward the replay target.
        for table in ('logs_v2', 'log_failures'):
            unrelated = int(ch(f"SELECT count() AS n FROM oht.{table} WHERE NOT startsWith(source,'replay/')")[0]['n'])
            baseline.setdefault(table, {})['rows'] = unrelated
        prior = json.loads((report/'progress.json').read_text(encoding='utf-8'))
        counters_before = Counter(prior['agents'])
        elapsed_before = prior['elapsed_seconds']
    else:
        for kind in ('container', 'volume', 'network'):
            command = ['ps', '-aq'] if kind == 'container' else [kind, 'ls', '-q']
            if docker(*command, '--filter', f'label=com.docker.compose.project={args.project}').strip():
                raise ValueError('project resources already exist')
        baseline = parts()
        counters_before = Counter()
        elapsed_before = 0
        for table in ('logs_v2', 'log_failures'):
            count = int(ch(f"SELECT count() AS n FROM oht.{table} FINAL WHERE startsWith(source,'replay/')")[0]['n'])
            if count:
                raise ValueError('replay identities already exist; use the resume observer, not fresh agents')
    indexes = ch("SELECT name FROM system.data_skipping_indices WHERE database='oht' AND table='logs_v2'")
    if len(indexes) != 10 or 'st_ng2' not in {r['name'] for r in indexes}:
        raise ValueError('native search indexes are not ready')
    version = ch('SELECT version() AS version')[0]['version']
    if version != '26.8.34.13':
        raise ValueError('unexpected ClickHouse version')
    health = get(API+'/actuator/health')
    if health['status'] != 'UP' or health['components']['queue']['details']['lag'] != 0:
        raise ValueError('existing pipeline must be healthy and drained')
    volumes = {}
    for name, agent in agents.items():
        agent.pop('depends_on', None)
        for suffix in ('db', 'buffer'):
            volumes[name+'-'+suffix] = {}
    config = {'name': args.project, 'services': agents, 'volumes': volumes,
              'networks': {'default': {'external': True, 'name': base['name']+'_default'}}}
    report.mkdir(parents=True, exist_ok=args.resume)
    compose = report/'agents.compose.json'
    if not args.resume:
        save(compose, config)
        meta = {'started_at': now(), 'target_rows': manifest['generated'], 'input_files': len(manifest['files']),
            'input_bytes': total_bytes, 'input_mode': 'existing immutable file replay; generator not timed',
            'manifest_sha256': hashlib.sha256(args.manifest.read_bytes()).hexdigest(),
            'version': version, 'index_names': [r['name'] for r in indexes],
            'baseline': baseline, 'input_drained': False, 'integrity_passed': None,
            'agent_count': len(agents), 'consumer_count': health['components']['pipeline']['details']['concurrency'],
                'resource_settings_changed': False}
    phase = {'started_at': now(), 'resume': args.resume, 'counters_before': dict(counters_before)}
    meta.setdefault('phases', []).append(phase)
    meta.pop('error', None)
    save(report/'run.json', meta)
    print(json.dumps({'phase': 'prepared', **meta}), flush=True)
    if not args.start:
        return
    docker('compose', '-f', str(compose), 'up', '-d', '--no-deps', timeout=180)
    started = time.monotonic()
    previous = None
    quiet_since = None
    failures = 0
    last_change = started
    with ThreadPoolExecutor(max_workers=16) as pool:
        try:
            while True:
                at = time.monotonic()
                try:
                    health = get(API+'/actuator/health')
                    details = health['components']['queue']['details']
                    pipeline = health['components']['pipeline']['details']
                    current = parts()
                    total = counters_before.copy()
                    for metrics in pool.map(agent_metrics, range(1, 17)):
                        total.update(metrics)
                    failures = 0
                except (OSError, TimeoutError, KeyError, TypeError):
                    failures += 1
                    print(json.dumps({'phase': 'monitor_retry', 'attempt': failures}), flush=True)
                    if failures >= 8:
                        raise RuntimeError('monitor unavailable for eight samples')
                    time.sleep(10)
                    continue
                physical = sum(v['rows'] - baseline.get(k, {}).get('rows', 0) for k, v in current.items())
                kafka_ends = sum(p.get('end', 0) for p in details.get('partitionStates', []))
                row = {'observed_at': now(), 'elapsed_seconds': round(elapsed_before+at-started, 2),
                       'phase_elapsed_seconds': round(at-started, 2),
                       'physical_rows_added': physical, 'tables': current, 'agents': dict(total),
                       'kafka_end_sum': kafka_ends, 'lag': details['lag'],
                       'failing_partitions': len(pipeline.get('failingPartitions', [])),
                       'quarantined': pipeline.get('recordsQuarantined', 0),
                       'retention_lost': details.get('retentionLostRecords', 0),
                       'heap_used_bytes': metric('jvm.memory.used', 'VALUE', 'area:heap'),
                       'gc_pause_seconds': metric('jvm.gc.pause', 'TOTAL_TIME'),
                       'host_available_bytes': psutil.virtual_memory().available,
                       'disk_free_bytes': shutil.disk_usage(ROOT).free}
                if previous:
                    row['physical_store_rps'] = round((physical-previous[1])/(at-previous[0]), 1)
                    row['kafka_ingest_rps'] = round((kafka_ends-previous[2])/(at-previous[0]), 1)
                    if physical != previous[1] or total['input_records'] != previous[3]:
                        last_change = at
                previous = (at, physical, kafka_ends, total['input_records'])
                save(report/'progress.json', row)
                with (report/'progress.jsonl').open('a', encoding='utf-8') as out:
                    out.write(json.dumps(row)+'\n')
                print(json.dumps({'phase': 'loading', **row}), flush=True)
                if int(row['elapsed_seconds']) % 30 < 12:
                    stats = docker('stats', '--no-stream', '--format', '{{json .}}')
                    containers = [json.loads(line) for line in stats.splitlines() if line.strip()]
                    selected = [c for c in containers if c['Name'].startswith((args.project+'-', base['name']+'-'))]
                    with (report/'resources.jsonl').open('a', encoding='utf-8') as out:
                        out.write(json.dumps({'at': now(), 'containers': selected})+'\n')
                if row['retention_lost'] or row['quarantined'] or total['retries_failed'] or total['dropped_records']:
                    raise RuntimeError('retention loss, quarantine, or dropped agent records')
                if row['disk_free_bytes'] < 30*1024**3:
                    raise RuntimeError('workspace free disk below 30 GiB')
                quiet = total['input_records'] >= manifest['generated'] and total['proc_records'] >= manifest['generated'] and details['lag'] == 0 and not row['failing_partitions']
                quiet_since = (quiet_since or at) if quiet else None
                if quiet_since and at-quiet_since >= 30:
                    phase.update(ended_at=now(), elapsed_seconds=at-started)
                    meta.update(input_drained=True, ended_at=now(), elapsed_seconds=elapsed_before+at-started, final_observation=row)
                    save(report/'run.json', meta)
                    print(json.dumps({'phase': 'input_drained', 'elapsed_seconds': at-started,
                                      'physical_rows_added': physical, 'integrity_passed': None}), flush=True)
                    break
                if at-last_change > 300:
                    raise RuntimeError('no new input or stored rows for five minutes')
                time.sleep(10)
        except BaseException as error:
            phase.update(ended_at=now(), elapsed_seconds=time.monotonic()-started,
                         error=type(error).__name__+': '+str(error))
            meta.update(ended_at=now(), error=type(error).__name__+': '+str(error))
            save(report/'run.json', meta)
            raise
        finally:
            docker('compose', '-f', str(compose), 'stop', timeout=90)


if __name__ == '__main__':
    main()
