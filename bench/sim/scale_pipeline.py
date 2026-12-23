# /// script
# requires-python = ">=3.10"
# dependencies = ["psutil>=7.2,<8"]
# ///
"""Replay local logs through Fluent Bit, HTTP ingest, Kafka and the real store worker.

Bounded producer memory and backlog; all input files and detailed state stay in data/.
Only numeric progress is printed. Does not delete existing database rows or volumes.
"""
from __future__ import annotations

import argparse
from collections import Counter
from copy import deepcopy
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys
import threading
import time
import urllib.request
import psutil

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from bench.sim import compare_batches as probe
from bench.sim.batch_stack import compose_config
from bench.sim.legacy_writer import require_legacy_writer
from bench.sim.drain_batches import wait_for


def emit(**values):
    print(json.dumps(values), flush=True)


def save(path, value):
    path.write_text(json.dumps(value, indent=2), encoding='utf-8')


def build_stack(project, batch, concurrency, devices, jar, scratch, resource_profile):
    config = compose_config(ROOT, project, batch, 'qa910-backend-runtime:local')
    services = config['services']
    backend = services['backend']
    backend['volumes'][0]['source'] = str(jar)
    high = resource_profile == 'throughput'
    backend['mem_limit'] = '4g' if high else '1536m'
    backend['environment'].update({
        'OHT_PIPELINE_CONCURRENCY': str(concurrency),
        'JAVA_TOOL_OPTIONS': '-Xms1g -Xmx2g' if high else '-Xms256m -Xmx768m',
        'OHT_INGEST_MAX_IN_FLIGHT_BYTES': '268435456' if high else '33554432',
        'OHT_INGEST_MAX_CONCURRENT_REQUESTS': '64' if high else '16',
    })
    services['clickhouse']['mem_limit'] = '6g' if high else '3g'
    if high:
        services['kafka']['mem_limit'] = '1536m'
        services['kafka']['environment']['KAFKA_HEAP_OPTS'] = '-Xms512m -Xmx1g'
        backend['environment']['SPRING_KAFKA_PRODUCER_BATCH_SIZE'] = '131072'
    tuning = scratch / 'memory.xml'
    tuning.write_text(f'<clickhouse><profiles><default><max_threads>{8 if high else 4}</max_threads>'
                      f'<max_memory_usage>{3*1024**3 if high else 1024**3}</max_memory_usage>'
                      '<max_bytes_before_external_group_by>268435456</max_bytes_before_external_group_by>'
                      '<max_bytes_before_external_sort>268435456</max_bytes_before_external_sort>'
                      '</default></profiles></clickhouse>', encoding='utf-8')
    services['clickhouse']['volumes'].append({'type':'bind', 'source':str(tuning),
        'target':'/etc/clickhouse-server/users.d/zz-bench-memory.xml', 'read_only':True})
    template = services.pop('agent')
    config['volumes'].pop('agent-db')
    config['volumes'].pop('agent-buffer')
    # Immutable replay files can safely pause: they are never rotated or deleted.
    # Bound pending chunks so a 55 GB prefilled source cannot overflow the disk queue.
    agent_config = (ROOT/'agent/fluent-bit/fluent-bit.conf').read_text(encoding='utf-8')
    agent_config = agent_config.replace('[SERVICE]', '[SERVICE]\n    storage.max_chunks_up     4')
    agent_config = agent_config.replace('[INPUT]', '[INPUT]\n    storage.pause_on_chunks_overlimit On')
    agent_config_path = scratch/'private/fluent-bit.conf'
    agent_config_path.write_text(agent_config,encoding='utf-8')
    for index in range(1, devices + 1):
        name = f'agent-{index:02d}'
        agent = deepcopy(template)
        agent['environment']['OHT_DEVICE_ID'] = f'OHT-{index:04d}'
        agent['ports'] = [f'127.0.0.1:{19100+index}:2020']
        agent['volumes'][0]['source'] = str(scratch / 'runs')
        agent['volumes'][1]['source'] = str(agent_config_path)
        agent['volumes'][-2:] = [f'{name}-db:/fluent-bit/db', f'{name}-buffer:/fluent-bit/buffer']
        config['volumes'][f'{name}-db'] = {}
        config['volumes'][f'{name}-buffer'] = {}
        services[name] = agent
    # The SQL server log files are private test data too.
    services['clickhouse']['volumes'][1]['source'] = str(scratch / 'clickhouse-log')
    return config


def metric_snapshot():
    return {**probe.metrics_snapshot(),
            'heap_used':probe.metric_value('jvm.memory.used','VALUE','area:heap')}


def ch(query, timeout=600):
    request = urllib.request.Request(probe.CH,data=(query+' FORMAT JSONEachRow').encode(),headers=probe.HEADERS)
    with urllib.request.urlopen(request,timeout=timeout) as response:
        return [json.loads(line) for line in response if line.strip()]


def verify_raw_samples(manifest):
    expected = {}
    for source, file in manifest.items():
        expected[(file['device'],source,0)] = file['first_sha256']
        expected[(file['device'],source,file['last_offset'])] = file['last_sha256']
    quote = lambda value: "'" + value.replace('\\','\\\\').replace("'","\\'") + "'"
    keys = list(expected)
    verified = 0
    for start in range(0,len(keys),100):
        batch = keys[start:start+100]
        tuples = ','.join(f'({quote(device)},{quote(source)},{offset})' for device,source,offset in batch)
        rows = ch('SELECT device_id,source,offset,hex(SHA256(raw)) AS digest FROM oht.logs FINAL '
                  'WHERE (device_id,source,offset) IN ('+tuples+') SETTINGS max_execution_time=120')
        if len(rows)!=len(batch):
            raise RuntimeError('raw sample cardinality mismatch')
        for row in rows:
            key=(row['device_id'],row['source'],int(row['offset']))
            if row['digest'].lower()!=expected[key]:
                raise RuntimeError('raw sample bytes mismatch')
            verified += 1
    return verified


class Replay:
    def __init__(self, source, target, rows, devices, shared, stop, manifest):
        self.files = sorted(source.rglob('*.jsonl'))
        self.source, self.target = source, target
        self.rows, self.devices = rows, devices
        self.shared, self.stop, self.manifest = shared, stop, manifest
        self.file_stats = {}
        self.generated = 0
        self.chunk_index = 0
        self.write_seconds = 0.0
        self.wait_seconds = 0.0
        self.error = None

    def append(self, original, lines):
        # At most 2M rows ahead of ClickHouse: bounds file/agent/Kafka pending work.
        before_wait = time.monotonic()
        while self.generated - self.shared.get('stored', 0) >= 2_000_000:
            if self.stop.wait(.25):
                return False
        self.wait_seconds += time.monotonic() - before_wait
        if self.stop.is_set():
            return False
        device = f'OHT-{self.chunk_index % self.devices + 1:04d}'
        self.chunk_index += 1
        relative = original.relative_to(self.source)
        # source tree must have DEVICE/<family>/... beneath it.
        relative = Path(*relative.parts[1:])
        path = self.target / device / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        key = path.relative_to(self.target.parent).as_posix()
        item = self.file_stats.setdefault(key, {'device':device,'rows':0,'bytes':0,'first_sha256':None,
                                                'last_sha256':None,'last_offset':0})
        data = b''.join(lines)
        before = time.monotonic()
        with path.open('ab', buffering=1024*1024) as out:
            out.write(data)
        self.write_seconds += time.monotonic() - before
        item['first_sha256'] = item['first_sha256'] or hashlib.sha256(lines[0].rstrip(b'\r\n')).hexdigest()
        item['last_sha256'] = hashlib.sha256(lines[-1].rstrip(b'\r\n')).hexdigest()
        item['last_offset'] = item['bytes'] + len(data) - len(lines[-1])
        item['bytes'] += len(data)
        item['rows'] += len(lines)
        self.generated += len(lines)
        self.shared['generated'] = self.generated
        return True

    def run(self):
        try:
            while self.generated < self.rows and not self.stop.is_set():
                for original in self.files:
                    with original.open('rb', buffering=1024*1024) as inp:
                        lines, size = [], 0
                        for line in inp:
                            if not line.endswith(b'\n'):
                                line += b'\n'
                            lines.append(line)
                            size += len(line)
                            if size >= 512*1024 or len(lines) >= 2048 or self.generated + len(lines) == self.rows:
                                if not self.append(original, lines):
                                    return
                                lines, size = [], 0
                                if self.generated == self.rows:
                                    return
                        if lines and not self.append(original, lines):
                            return
        except BaseException as e:
            self.error = type(e).__name__
            self.stop.set()
        finally:
            save(self.manifest, {'generated':self.generated,'write_seconds':self.write_seconds,
                                 'throttle_seconds':self.wait_seconds,'files':self.file_stats,'error':self.error})


def numeric_agents(devices):
    totals = Counter()
    for i in range(1,devices+1):
        try:
            data = probe.get_json(f'http://127.0.0.1:{19100+i}/api/v1/metrics')
            for output in data.get('output',{}).values():
                for key in ('proc_records','errors','retries','retries_failed','dropped_records'):
                    totals[key] += output.get(key,0)
        except OSError:
            totals['unavailable'] += 1
    return dict(totals)


def docker_samples(stop, rows, project):
    while not stop.is_set():
        result = subprocess.run(['docker','stats','--no-stream','--format','{{json .}}'],
                                capture_output=True,text=True,timeout=20)
        if result.returncode == 0:
            containers = [json.loads(line) for line in result.stdout.splitlines() if line.strip()]
            rows.append({'at':time.monotonic(),'containers':[c for c in containers if c['Name'].startswith(project+'-')]})
        stop.wait(2)


def run(args):
    project = args.project
    scratch = ROOT / 'data/scratch/BUF-307/scale200m' / project
    if scratch.exists():
        raise ValueError('use a fresh project name; existing data is never overwritten')
    for folder in ('runs','clickhouse-log','private'):
        (scratch / folder).mkdir(parents=True)
    probe.PROJECT = project
    probe.DATA = scratch / 'private'
    config_path = ROOT / 'bench/results/scale200m' / f'{project}.compose.json'
    config_path.parent.mkdir(parents=True, exist_ok=True)
    config = build_stack(project,args.batch,args.concurrency,args.devices,args.jar,scratch,args.resource_profile)
    save(config_path,config)
    probe.compose(['run','--rm','--no-deps','agent-01','--dry-run','-c','/fluent-bit/etc/fluent-bit.conf'],
                  config_path,timeout=60)
    out_path = ROOT / 'bench/results/scale200m' / f'{project}.json'
    emit(phase='starting',project=project,rows=args.rows,batch=args.batch,concurrency=args.concurrency)
    shared = {'generated':0,'stored':args.rows if args.prefill else 0}
    stop = threading.Event()
    replay = Replay(args.source,scratch/'runs'/'replay',args.rows,args.devices,shared,stop,scratch/'private/manifest.json')
    generator = threading.Thread(target=replay.run,daemon=True)
    prepare_seconds = 0.0
    if args.prefill:
        prepare_start = time.monotonic()
        generator.start()
        while generator.is_alive():
            generator.join(timeout=10)
            emit(phase='preparing_files',generated=shared['generated'],target=args.rows,
                 elapsed=time.monotonic()-prepare_start)
        if replay.error or shared['generated'] != args.rows:
            raise RuntimeError('file preparation failed')
        prepare_seconds = time.monotonic()-prepare_start
        shared['stored'] = 0
    probe.compose(['up','-d',*(['backend'] if args.prefill else [])],config_path,timeout=240)
    probe.ready()
    if int(probe.ch('SELECT count() AS n FROM oht.logs')[0]['n']):
        raise RuntimeError('refusing to load a nonempty database')
    stats = []
    stat_stop = threading.Event()
    stat_thread = threading.Thread(target=docker_samples,args=(stat_stop,stats,project),daemon=True)
    initial = metric_snapshot()
    samples = []
    start = time.monotonic()
    stat_thread.start()
    if args.prefill:
        probe.compose(['up','-d','--no-deps',*[n for n in config['services'] if n.startswith('agent-')]],config_path,timeout=240)
    else:
        generator.start()
    previous = (start,0,0)
    last_change = start
    last_stored = -1
    next_integrity = 10_000_000
    health_failures = 0
    failure = None
    try:
        while True:
            try:
                health = probe.numeric_health()
                health_failures = 0
            except (OSError, TimeoutError):
                health_failures += 1
                emit(phase='health_retry',attempt=health_failures)
                if health_failures >= 6:
                    raise RuntimeError('health endpoint unavailable for six consecutive samples')
                time.sleep(10)
                continue
            shared['stored'] = health['stored']
            now = time.monotonic()
            dt = now-previous[0]
            sample = {'elapsed':now-start,'generated':shared['generated'],**health,
                      'store_rps':(health['stored']-previous[1])/dt,
                      'ingest_rps':(health['ingested']-previous[2])/dt,
                      'heap_used':probe.metric_value('jvm.memory.used','VALUE','area:heap'),
                      'host_available_bytes':psutil.virtual_memory().available,
                      'host_swap_used_bytes':psutil.swap_memory().used}
            samples.append(sample)
            previous = (now,health['stored'],health['ingested'])
            if health['stored'] != last_stored:
                last_change = now
                last_stored = health['stored']
            emit(phase='loading',**sample)
            save(scratch/'private/progress.json',sample)
            agents = numeric_agents(args.devices)
            if any(agents.get(k,0) for k in ('errors','retries_failed','dropped_records')):
                raise RuntimeError('agent failure or dropped records during replay')
            if replay.error:
                raise RuntimeError('file replay failed: '+replay.error)
            if health['quarantined'] or health['retention_lost']:
                raise RuntimeError('quarantine or retention loss during replay')
            if health['stored'] >= next_integrity:
                invalid = int(ch("SELECT count() AS n FROM oht.logs WHERE parse_status='INVALID'")[0]['n'])
                emit(phase='integrity_checkpoint',stored=health['stored'],invalid=invalid)
                if invalid:
                    raise RuntimeError('invalid row detected during large replay')
                next_integrity += 10_000_000
            if now-last_change > 180:
                raise RuntimeError('no storage progress for 180 seconds')
            if shared['generated']==args.rows and health['stored']>=args.rows and health['lag']==0:
                if agents.get('proc_records') == args.rows:
                    break
            if shutil.disk_usage(ROOT).free < 30*1024**3:
                raise RuntimeError('free workspace disk below 30 GiB')
            if now-start > args.timeout:
                raise RuntimeError('run duration budget exceeded')
            time.sleep(10)
    except BaseException as error:
        failure = type(error).__name__+': '+str(error)
        raise
    finally:
        stop.set()
        generator.join(timeout=30)
        stat_stop.set()
        stat_thread.join(timeout=20)
        final = metric_snapshot()
        save(scratch/'private/observations.json',{'samples':samples,'docker':stats,'initial':initial,'final':final,'failure':failure})
        if failure:
            probe.compose(['stop',*[n for n in config['services'] if n.startswith('agent-')]],config_path)
            emit(phase='stopped_on_error',failure=failure,project=project)
    agent_metrics = numeric_agents(args.devices)
    if any(agent_metrics.get(k,0) for k in ('errors','retries_failed','dropped_records','unavailable')):
        raise RuntimeError('agent failure counters require investigation')
    if agent_metrics.get('proc_records') != args.rows:
        raise RuntimeError('agent acknowledged count differs from generated count')
    cardinality = ch("SELECT count() AS rows,countIf(parse_status='INVALID') AS invalid FROM oht.logs FINAL SETTINGS max_execution_time=600")[0]
    if int(cardinality['rows']) != args.rows or int(cardinality['invalid']):
        raise RuntimeError('logical database count or parsing check failed')
    # Group by source to compare every produced file without returning raw rows.
    groups = ch('SELECT device_id,source,count() AS rows,min(offset) AS first_offset,max(offset) AS last_offset FROM oht.logs FINAL GROUP BY device_id,source SETTINGS max_execution_time=600')
    manifest = json.loads((scratch/'private/manifest.json').read_text())['files']
    if len(groups)!=len(manifest):
        raise RuntimeError('source count differs from manifest')
    for group in groups:
        expected = manifest[group['source']]
        if (group['device_id'],int(group['rows']),int(group['first_offset']),int(group['last_offset'])) != (expected['device'],expected['rows'],0,expected['last_offset']):
            raise RuntimeError('source identity/count/offset verification failed')
    raw_samples = verify_raw_samples(manifest)
    storage = probe.ch("SELECT sum(rows) AS physical_rows,sum(bytes_on_disk) AS disk_bytes,sum(data_uncompressed_bytes) AS uncompressed_bytes,count() AS active_parts FROM system.parts WHERE active AND database='oht' AND table='logs'")[0]
    peaks = {}
    for row in stats:
        for c in row['containers']:
            if c['Name'].startswith(project+'-'):
                name = c['Name'][len(project)+1:]
                if name not in peaks or float(c['MemPerc'].strip('%'))>float(peaks[name]['MemPerc'].strip('%')):
                    peaks[name] = c
    result = {'project':project,'rows':args.rows,'batch':args.batch,'concurrency':args.concurrency,'devices':args.devices,
              'resource_profile':args.resource_profile,
              'files_prepared_before_ingest':args.prefill,'prepare_seconds':prepare_seconds,
              'elapsed_seconds':samples[-1]['elapsed'],'mean_store_rps':args.rows/samples[-1]['elapsed'],
              'metrics_initial':initial,'metrics_final':final,'memory_peaks':peaks,'peak_heap_bytes':max(r['heap_used'] for r in samples),
              'cardinality':cardinality,'storage':storage,'agent_metrics':agent_metrics,
              'source_files_verified':len(groups),'generated_bytes':sum(r['bytes'] for r in manifest.values()),
              'raw_samples_verified':raw_samples,
              'writer_sha256':hashlib.sha256(args.jar.read_bytes()).hexdigest(),'complete':True}
    save(out_path,result)
    emit(phase='complete',report=str(out_path),rows=args.rows,mean_store_rps=result['mean_store_rps'],
         elapsed_seconds=result['elapsed_seconds'],cardinality=cardinality,agent_metrics=agent_metrics)
    if args.down:
        probe.compose(['down','--remove-orphans'],config_path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source',type=Path,required=True)
    parser.add_argument('--jar',type=Path,required=True)
    parser.add_argument('--project',required=True)
    parser.add_argument('--rows',type=int,required=True)
    parser.add_argument('--batch',type=int,default=2000)
    parser.add_argument('--concurrency',type=int,default=1)
    parser.add_argument('--devices',type=int,default=16)
    parser.add_argument('--resource-profile',choices=['compact','throughput'],default='compact')
    parser.add_argument('--timeout',type=int,default=21600)
    parser.add_argument('--down',action='store_true')
    parser.add_argument('--prefill',action='store_true',help='finish all input files before agents start')
    args = parser.parse_args()
    args.source = args.source.resolve(strict=True)
    args.jar = args.jar.resolve(strict=True)
    require_legacy_writer(args.jar)
    if not args.source.is_relative_to(ROOT/'data') or not list(args.source.rglob('*.jsonl')):
        parser.error('source must contain private JSONL under data/')
    if not 1<=args.rows<=200_000_000 or not 1<=args.devices<=32 or not 1<=args.concurrency<=8 or not 500<=args.batch<=100000:
        parser.error('invalid size or concurrency')
    if not args.project.startswith('buf307-scale-') or any(c not in 'abcdefghijklmnopqrstuvwxyz0123456789-' for c in args.project):
        parser.error('project must start with buf307-scale- and contain lowercase letters/digits/hyphens')
    run(args)


if __name__=='__main__':
    main()
