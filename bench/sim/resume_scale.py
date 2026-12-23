# /// script
# requires-python = ">=3.10"
# dependencies = ["psutil>=7.2,<8"]
# ///
"""Observe and verify an existing scale replay after intentional service restarts.

Progress uses database physical rows and persistent Kafka offsets, not reset JVM
counters. Final success requires exact logical identities/counts and raw samples.
Never deletes data or automatically changes resource settings.
"""
from __future__ import annotations
import argparse
import datetime as dt
import json
from pathlib import Path
import shutil
import sys
import threading
import time
import psutil

ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT))
from bench.sim import compare_batches as p
from bench.sim.scale_pipeline import ch, docker_samples, emit, metric_snapshot, numeric_agents, save, verify_raw_samples
from bench.sim.legacy_writer import require_legacy_compose


def observe(project,timeout,performance_only=False):
    private=ROOT/'data/scratch/BUF-307/scale200m'/project/'private'
    manifest_doc=json.loads((private/'manifest.json').read_text())
    manifest=manifest_doc['files']
    target=manifest_doc['generated']
    if manifest_doc['error'] or target != sum(f['rows'] for f in manifest.values()):
        raise RuntimeError('input manifest is incomplete')
    config_path=ROOT/'bench/results/scale200m'/f'{project}.compose.json'
    config=json.loads(config_path.read_text())
    agents=[n for n in config['services'] if n.startswith('agent-')]
    p.PROJECT=project
    p.DATA=private
    run_id=dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    observations=private/f'resume-observations-{run_id}.json'
    integrity_failures=[]
    if performance_only:
        integrity_failures.append('Previously confirmed source/raw/offset corruption; performance observations only.')
    baseline=ch("SELECT count() AS rows,countIf(parse_status='INVALID') AS invalid FROM oht.logs FINAL SETTINGS max_execution_time=600")[0]
    save(private/f'resume-baseline-{run_id}.json',{'counts':baseline,'performance_only':performance_only})
    checkpoint=json.loads((private/'phase-1-end.json').read_text())
    # LastWriteTime is retained when the original checkpoint is copied.
    started_wall=(private/'phase-1-end.json').stat().st_mtime-checkpoint['elapsed']
    samples=[]
    stats=[]
    stop=threading.Event()
    worker=threading.Thread(target=docker_samples,args=(stop,stats,project),daemon=True)
    worker.start()
    began=time.monotonic()
    last_change=began
    previous=None
    next_integrity=0
    failures=0
    failure=None
    quiet_since=None
    previous_agent_records=None
    try:
        while True:
            try:
                health=p.get_json(p.BACKEND+'/actuator/health')
                queue=health['components']['queue']['details']
                pipeline=health['components']['pipeline']['details']
                if queue.get('lag') is None:
                    raise OSError('queue monitoring is warming up')
                physical=int(ch("SELECT sum(rows) AS n FROM system.parts WHERE active AND database='oht' AND table='logs'")[0]['n'])
                metrics=metric_snapshot()
                failures=0
            except (OSError,TimeoutError):
                failures+=1
                emit(phase='resume_health_retry',attempt=failures)
                if failures>=6:
                    raise RuntimeError('six consecutive health failures')
                time.sleep(10)
                continue
            now=time.monotonic()
            ends=sum(s.get('end',0) for s in queue.get('partitionStates',[]))
            row={'observed_at':dt.datetime.now(dt.timezone.utc).isoformat(),
                 'elapsed_wall_seconds':time.time()-started_wall,'physical_rows':physical,'target':target,
                 'kafka_records':ends,'lag':queue['lag'],'max_partition_lag':queue.get('maxPartitionLag'),
                 'oldest_seconds':queue.get('oldestUnprocessedSeconds'),'workers':pipeline.get('concurrency'),
                 'failing_partitions':len(pipeline.get('failingPartitions',[])),
                 'quarantined':pipeline.get('recordsQuarantined',0),'retention_lost':queue.get('retentionLostRecords',0),
                 'heap_used':metrics['heap_used'],'jvm_gc_seconds':metrics['gc_seconds'],
                 'host_available_bytes':psutil.virtual_memory().available,
                 'host_swap_used_bytes':psutil.swap_memory().used}
            if previous:
                elapsed=now-previous[0]
                row['store_rps_physical']=(physical-previous[1])/elapsed
                row['ingest_rps_kafka']=(ends-previous[2])/elapsed
                if metrics['gc_seconds']>=previous[3]:
                    row['gc_pause_fraction']=(metrics['gc_seconds']-previous[3])/elapsed
                if physical!=previous[1]:
                    last_change=now
            previous=(now,physical,ends,metrics['gc_seconds'])
            samples.append(row)
            emit(phase='resumed_loading',**row)
            save(private/'progress.json',row)
            save(observations,{'samples':samples,'docker':stats,'failure':None,'performance_only':performance_only})
            if row['quarantined'] or row['retention_lost']:
                raise RuntimeError('quarantine or retention loss')
            agent_metrics=numeric_agents(len(agents))
            if any(agent_metrics.get(k,0) for k in ('errors','retries_failed','dropped_records')):
                raise RuntimeError('agent output failure or dropped records')
            if physical>=next_integrity:
                invalid=int(ch("SELECT count() AS n FROM oht.logs WHERE parse_status='INVALID'")[0]['n'])
                emit(phase='integrity_checkpoint',physical_rows=physical,invalid=invalid)
                if invalid:
                    if not performance_only:
                        raise RuntimeError('invalid row detected')
                    integrity_failures.append(f'INVALID observed at physical rows {physical}: {invalid}')
                next_integrity=(physical//10_000_000+1)*10_000_000
            if performance_only:
                records=agent_metrics.get('proc_records',0)
                # Do not stop at 200M physical rows: retries/shifted identities may inflate it.
                # Wait for input/output quiescence; final file/count checks still report failures.
                quiet=(queue['lag']==0 and not agent_metrics.get('unavailable')
                       and records==previous_agent_records and now-last_change>=10)
                quiet_since=(quiet_since or now) if quiet else None
                previous_agent_records=records
                if quiet_since and now-quiet_since>=90:
                    emit(phase='input_quiescent',seconds=now-quiet_since,physical_rows=physical)
                    break
            elif physical>=target and queue['lag']==0 and not agent_metrics.get('unavailable'):
                break
            if now-last_change>180 or now-began>timeout:
                raise RuntimeError('storage stalled or duration exceeded')
            if shutil.disk_usage(ROOT).free<30*1024**3:
                raise RuntimeError('workspace free disk below 30 GiB')
            time.sleep(10)
    except BaseException as error:
        failure=type(error).__name__+': '+str(error)
        raise
    finally:
        stop.set()
        worker.join(timeout=20)
        save(observations,{'samples':samples,'docker':stats,'failure':failure,'performance_only':performance_only,
                           'integrity_failures':integrity_failures})
        if failure:
            p.compose(['stop',*agents],config_path)
    emit(phase='verifying_logical_rows',target=target)
    counts=ch("SELECT count() AS rows,countIf(parse_status='INVALID') AS invalid FROM oht.logs FINAL SETTINGS max_execution_time=600")[0]
    if int(counts['rows'])!=target or int(counts['invalid']):
        if not performance_only:
            raise RuntimeError('final logical count or validity mismatch')
        integrity_failures.append('Final logical count or validity mismatch')
    groups=ch('SELECT device_id,source,count() AS rows,min(offset) AS first_offset,max(offset) AS last_offset '
              'FROM oht.logs FINAL GROUP BY device_id,source SETTINGS max_execution_time=600')
    if len(groups)!=len(manifest):
        if not performance_only:
            raise RuntimeError('source file count mismatch')
        integrity_failures.append('Source file count mismatch')
    bad_groups=[]
    for group in groups:
        f=manifest.get(group['source'])
        if f is None or (group['device_id'],int(group['rows']),int(group['first_offset']),int(group['last_offset'])) != (f['device'],f['rows'],0,f['last_offset']):
            if not performance_only:
                raise RuntimeError('file count or identity offset mismatch')
            bad_groups.append(group)
    if bad_groups:
        integrity_failures.append(f'File count or identity offset mismatch: {len(bad_groups)} files')
    save(private/f'final-file-checks-{run_id}.json',{'groups':groups,'mismatches':bad_groups})
    raw_samples=None
    try:
        raw_samples=verify_raw_samples(manifest)
    except RuntimeError as error:
        if not performance_only:
            raise
        integrity_failures.append(str(error))
    storage=ch("SELECT sum(rows) AS physical_rows,sum(bytes_on_disk) AS disk_bytes,sum(data_uncompressed_bytes) AS uncompressed_bytes,count() AS active_parts FROM system.parts WHERE active AND database='oht' AND table='logs'")[0]
    result={'project':project,'complete':not integrity_failures,'performance_observation_complete':True,
            'integrity_passed':not integrity_failures,'integrity_failures':integrity_failures,
            'target_rows':target,'rows':int(counts['rows']),'cardinality':counts,'storage':storage,
            'source_files_checked':len(groups),'source_file_mismatches':len(bad_groups),'raw_samples_verified':raw_samples,
            'resume_seconds':samples[-1]['elapsed_wall_seconds']-(samples[0]['elapsed_wall_seconds']),
            'resume_added_logical_rows':int(counts['rows'])-int(baseline['rows']),
            'generated_bytes':sum(f['bytes'] for f in manifest.values()),
            'elapsed_wall_seconds_approx':samples[-1]['elapsed_wall_seconds'],
            'mean_rps_including_tuning_pauses':target/samples[-1]['elapsed_wall_seconds'],
            'agent_metrics_since_last_restart':numeric_agents(len(agents)),
            'whole_run_agent_ack_count_available':False,
            'limitations':['Resource settings changed during the run; not a fixed-configuration benchmark.',
                          'Agent counters reset during restarts; final DB/file verification is authoritative.',
                          'Memory samples before the observer restart are incomplete.',
                          'Input repeats a completed source dataset; not unique natural simulation events.'],
            'final_backend_config':json.loads(config_path.read_text())['services']['backend']['environment']}
    out=ROOT/'bench/results/scale200m'/f'{project}-{run_id}.json'
    save(out,result)
    p.compose(['stop',*agents],config_path)
    emit(phase='performance_observation_complete' if performance_only else 'complete',report=str(out),rows=int(counts['rows']),
         integrity_passed=result['integrity_passed'],cardinality=counts,raw_samples_verified=raw_samples,
         elapsed_wall_seconds_approx=result['elapsed_wall_seconds_approx'])


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--project',required=True)
    parser.add_argument('--timeout',type=int,default=21600)
    parser.add_argument('--performance-only',action='store_true',
                        help='Observe a known failed dataset without claiming integrity success; retains all failure evidence.')
    args=parser.parse_args()
    if not args.project.startswith('buf307-scale-') or any(c not in 'abcdefghijklmnopqrstuvwxyz0123456789-' for c in args.project):
        parser.error('invalid scale project')
    config = json.loads((ROOT/'bench/results/scale200m'/f'{args.project}.compose.json').read_text())
    require_legacy_compose(config)
    observe(args.project,args.timeout,args.performance_only)


if __name__=='__main__':
    main()
