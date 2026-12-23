# /// script
# requires-python = ">=3.10"
# dependencies = ["psutil>=7.2,<8"]
# ///
"""Observe an already published Kafka backlog; never start agents or reset data.

Run after checking preserved offsets and starting the existing backend. This is
an observation phase, not a controlled A/B test or a logical integrity verdict.
Numeric metrics only are persisted; no payload, SQL text, or exception message.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
from pathlib import Path
import shutil
import time

import psutil

from replay_native_scale import API, ROOT, ch, docker, get, now, parts, save


def parse_offsets(text):
    result = {}
    for line in text.splitlines():
        cells = line.split()
        if len(cells) >= 6 and cells[:2] == ['oht-store-v1', 'oht.logs.v1']:
            partition, committed, end, lag = map(int, cells[2:6])
            if end - committed != lag:
                raise ValueError('inconsistent Kafka offset snapshot')
            result[partition] = {'committed': committed, 'end': end, 'lag': lag}
    if not result:
        raise ValueError('no committed offsets in checkpoint')
    return result


def append(path, row):
    with path.open('a', encoding='utf-8') as output:
        output.write(json.dumps(row, ensure_ascii=False) + '\n')


def measurements(name, tag=None):
    suffix = '?tag=' + tag if tag else ''
    try:
        data = get(API + '/actuator/metrics/' + name + suffix)
        return {m['statistic']: m['value'] for m in data.get('measurements', [])}
    except OSError:
        return None


def fresh_queue(component, previous_sample=None):
    queue = component['details']
    stamp = dt.datetime.fromisoformat(queue['sampledAt'].replace('Z', '+00:00'))
    if component['status'] != 'UP' or queue.get('error') or queue.get('staleSeconds'):
        raise ValueError('queue monitor is unhealthy')
    age = (dt.datetime.now(dt.timezone.utc)-stamp).total_seconds()
    if age < -5 or age > 30 or (previous_sample is not None and stamp <= previous_sample):
        raise ValueError('queue sample is stale or repeated')
    return queue, stamp


def diagnostics():
    return {
        'at': now(),
        'insert_60s': ch("SELECT toString(type) AS outcome, exception_code, count() AS attempts, "
            "sum(written_rows) AS written_rows, avg(query_duration_ms) AS avg_ms, "
            "quantile(0.95)(query_duration_ms) AS p95_ms, max(memory_usage) AS max_memory "
            "FROM system.query_log WHERE event_date >= today()-1 AND event_time > now()-INTERVAL 60 SECOND "
            "AND query_kind='Insert' AND has(tables,'oht.logs_v2') AND type!='QueryStart' "
            "GROUP BY type,exception_code"),
        'merge_60s': ch("SELECT error,count() AS attempts,sum(rows) AS rows, "
            "avg(duration_ms) AS avg_ms FROM system.part_log WHERE event_date >= today()-1 "
            "AND event_time > now()-INTERVAL 60 SECOND AND database='oht' AND table='logs_v2' "
            "AND event_type='MergeParts' GROUP BY error"),
        'active_merges': ch("SELECT count() AS tasks,sum(memory_usage) AS memory, "
            "sum(num_parts) AS source_parts,max(elapsed) AS max_elapsed "
            "FROM system.merges WHERE database='oht'"),
        'active_inserts': ch("SELECT count() AS tasks,sum(memory_usage) AS memory,max(elapsed) AS max_elapsed "
            "FROM system.processes WHERE query_kind='Insert'"),
        'delays': ch("SELECT event,value FROM system.events WHERE event IN "
            "('DelayedInserts','DelayedInsertsMilliseconds','RejectedInserts')"),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run-dir', type=Path, required=True)
    parser.add_argument('--report', type=Path, required=True)
    args = parser.parse_args()
    args.report.mkdir(parents=True, exist_ok=True)
    if (args.report/'drain-run.json').exists():
        raise ValueError('drain report exists; choose a new phase directory')
    checkpoint = json.loads((args.run_dir/'paused-counts-final.json').read_text(encoding='utf-8-sig'))
    offsets = parse_offsets((args.run_dir/'paused-kafka-offsets.txt').read_text(encoding='utf-8-sig'))
    if not checkpoint['complete'] or sum(x['lag'] for x in offsets.values()) != checkpoint['kafka_pending_records']:
        raise ValueError('pause checkpoint is incomplete or inconsistent')
    settings = ch("SELECT name,value FROM system.server_settings WHERE name IN "
                  "('merges_mutations_memory_usage_soft_limit','background_pool_size',"
                  "'background_merges_mutations_concurrency_ratio','max_server_memory_usage')")
    if dict((x['name'], x['value']) for x in settings).get('merges_mutations_memory_usage_soft_limit') != '2147483648':
        raise ValueError('approved 2GiB trial setting not active')
    if ch('SELECT version() AS version')[0]['version'] != '26.8.34.13':
        raise ValueError('unexpected ClickHouse version')
    indexes = ch("SELECT name FROM system.data_skipping_indices WHERE database='oht' AND table='logs_v2'")
    if len(indexes) != 10:
        raise ValueError('expected ten search indexes')
    # Generators must remain stopped: this phase measures only existing Kafka.
    running_agents = docker('ps', '-q', '--filter', 'label=com.docker.compose.project=sto403-native-200m-20261029')
    if running_agents.strip():
        raise ValueError('replay agents must remain stopped')
    meta = {'started_at': now(), 'status': 'observing', 'initial_checkpoint': checkpoint,
            'settings': settings, 'index_names': [x['name'] for x in indexes],
            'integrity_passed': None, 'notes': 'Restarted backlog drain; not controlled A/B. Metrics are not unique rows.'}
    save(args.report/'drain-run.json', meta)
    prior = None
    quiet_since = None
    failures = 0
    started = time.monotonic()
    last_diagnostics = -60.0
    last_sample = None
    try:
        while True:
            tick = time.monotonic()
            try:
                health = get(API + '/actuator/health')
                queue, sampled_at = fresh_queue(health['components']['queue'], last_sample)
                pipeline = health['components']['pipeline']['details']
                states = queue['partitionStates']
                if len(states) != 24 or {p['partition'] for p in states} != set(range(24)) or not pipeline['listenerRunning']:
                    raise ValueError('queue snapshot or listener not ready')
                tables = parts()
                failures = 0
            except (OSError, ValueError, KeyError, TypeError):
                failures += 1
                quiet_since = None
                if failures >= 12:
                    raise RuntimeError('health unavailable for twelve samples')
                time.sleep(10)
                continue
            last_sample = sampled_at
            for p in states:
                expected = offsets.get(p['partition'], {'committed': 0, 'end': 0})
                committed = p.get('committed') or 0
                if p['end'] != expected['end'] or committed < expected['committed'] or p['start'] > committed:
                    raise RuntimeError('offset continuity or topic inventory changed')
                if prior:
                    old_commit = next(x.get('committed') or 0 for x in prior[1]['partition_states'] if x['partition'] == p['partition'])
                    if committed < old_commit:
                        raise RuntimeError('committed offset moved backwards')
            if queue.get('retentionLostRecords', 0) or pipeline.get('recordsQuarantined', 0):
                raise RuntimeError('retention loss or quarantine observed')
            if pipeline['concurrency'] != 12:
                raise RuntimeError('unexpected consumer concurrency')
            row = {'at': now(), 'queue_sampled_at': sampled_at.isoformat(), 'elapsed_seconds': round(tick-started, 2),
                'lag': queue['lag'], 'partition_states': states,
                'consumed_from_checkpoint': checkpoint['kafka_pending_records']-queue['lag'],
                'tables_physical': tables, 'failing_partitions': pipeline.get('failingPartitions', []),
                'quarantined': pipeline.get('recordsQuarantined', 0),
                'retention_lost': queue.get('retentionLostRecords', 0),
                'heap': measurements('jvm.memory.used', 'area:heap'),
                'gc': measurements('jvm.gc.pause'),
                'insert_ok': measurements('oht.store.insert', 'result:ok'),
                'insert_failed': measurements('oht.store.insert', 'result:failed'),
                'batch_rows': measurements('oht.store.batch.rows'),
                'host_available_bytes': psutil.virtual_memory().available,
                'disk_free_bytes': shutil.disk_usage(ROOT).free}
            if prior:
                seconds = tick-prior[0]
                old = {p['partition']: p for p in prior[1]['partition_states']}
                row['committed_rps'] = (prior[1]['lag']-row['lag'])/seconds
                row['partition_rps'] = {str(p['partition']): ((p.get('committed') or 0)-(old[p['partition']].get('committed') or 0))/seconds for p in states}
            prior = (tick, row)
            append(args.report/'progress.jsonl', row)
            save(args.report/'progress.json', row)
            print(json.dumps({k: row[k] for k in ('at','lag','consumed_from_checkpoint','elapsed_seconds')}), flush=True)
            if tick-last_diagnostics >= 60:
                try:
                    append(args.report/'diagnostics.jsonl', diagnostics())
                except Exception as error:
                    append(args.report/'diagnostic-errors.jsonl', {'at': now(), 'stage': 'clickhouse', 'error_type': type(error).__name__})
                try:
                    stats = docker('stats', '--no-stream', '--format', '{{json .}}',
                        'buf307-scale-200m-backend-1', 'buf307-scale-200m-clickhouse-1', 'buf307-scale-200m-kafka-1')
                    append(args.report/'resources.jsonl', {'at': now(), 'containers': [json.loads(x) for x in stats.splitlines() if x.strip()]})
                except Exception as error:
                    append(args.report/'diagnostic-errors.jsonl', {'at': now(), 'stage': 'resources', 'error_type': type(error).__name__})
                last_diagnostics = tick
            if row['disk_free_bytes'] < 30*1024**3:
                raise RuntimeError('workspace free disk below 30GiB')
            quiet = row['lag'] == 0 and not row['failing_partitions']
            quiet_since = (quiet_since or tick) if quiet else None
            if quiet_since is not None and tick-quiet_since >= 30:
                meta.update(status='drained', ended_at=now(), final_observation=row)
                save(args.report/'drain-run.json', meta)
                break
            time.sleep(max(0, 10-(time.monotonic()-tick)))
    except BaseException as error:
        meta.update(status='observer_stopped', ended_at=now(), error_type=type(error).__name__,
                    services_left_running=True)
        save(args.report/'drain-run.json', meta)
        # Observation failure must never silently reset offsets or discard data.
        raise


if __name__ == '__main__':
    main()
