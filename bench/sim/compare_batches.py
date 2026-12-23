# /// script
# requires-python = ">=3.10"
# dependencies = ["psutil>=7.2,<8"]
# ///
import base64
import argparse
import datetime as dt
import json
from pathlib import Path
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
import psutil

ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT))
from bench.sim.runner import ProgressParser
from bench.sim.observe_io import windows_snapshot,interval,summarize

from bench.sim.batch_stack import compose_config
from bench.sim.legacy_writer import require_legacy_writer
TOKEN = None
DATA = None
PROJECT = None
DURATION = 21600
BACKEND='http://127.0.0.1:19080'
CH='http://127.0.0.1:19423'
# Public local test defaults, not production credentials. All exposed ports bind to loopback.
HEADERS={'Authorization':'Basic '+base64.b64encode(b'oht:oht_local_dev').decode()}

def get_json(url):
    try:
        with urllib.request.urlopen(url,timeout=5) as response: return json.load(response)
    except urllib.error.HTTPError as error:
        if error.code==503: return json.load(error)
        if error.code==404: return None
        raise

def ch(query):
    request=urllib.request.Request(CH,data=(query+' FORMAT JSONEachRow').encode(),headers=HEADERS)
    with urllib.request.urlopen(request,timeout=30) as response:
        return [json.loads(line) for line in response if line.strip()]

def numeric_health():
    health=get_json(BACKEND+'/actuator/health')
    components=health.get('components',{})
    queue=components.get('queue',{}).get('details',{})
    store=components.get('pipeline',{}).get('details',{})
    metric=get_json(BACKEND+'/actuator/metrics/oht.ingest.records')
    ingested=next((m['value'] for m in (metric or {}).get('measurements',[]) if m['statistic']=='COUNT'),0)
    return {'ingested':ingested,'stored':store.get('recordsStored'),'lag':queue.get('lag'),
            'oldest_seconds':queue.get('oldestUnprocessedSeconds'),'queue_sampled_at':queue.get('sampledAt'),
            'failing_partitions':len(store.get('failingPartitions',[])),
            'retention_lost':queue.get('retentionLostRecords'),'quarantined':store.get('recordsQuarantined')}

def docker_samples(stop,rows):
    names=[f'{PROJECT}-{name}-1' for name in ['agent','backend','kafka','clickhouse']]
    while not stop.is_set():
        result=subprocess.run(['docker','stats','--no-stream','--format','{{json .}}',*names],capture_output=True,text=True,timeout=15)
        if result.returncode==0:
            rows.append({'at':time.monotonic(),'containers':[json.loads(line) for line in result.stdout.splitlines() if line.strip()]})
        stop.wait(1)

def source_counts(output):
    lines=0; byte_count=0; files=0
    for path in output.rglob('*.jsonl'):
        files+=1; byte_count+=path.stat().st_size
        with path.open('rb') as source:
            lines+=sum(1 for _ in source)
    return {'lines':lines,'bytes':byte_count,'files':files}

def run_case(label,pipeline=False,plain=False):
    run_id=f'qa910-{TOKEN}-{label}'
    output=(ROOT/'data/scratch/QA-910/batches'/PROJECT/'runs'/run_id if pipeline else DATA/run_id)
    report=DATA/f'{label}-profile.json'; stdout=DATA/f'{label}.out'
    args=[sys.executable,str(ROOT/'bench/sim/profile_generator.py'),'--generator',str(ROOT/'data/ohtsim/ohtsim.pyz'),
          '--report',str(report),'--stdout',str(stdout)]
    if plain: args+=['--plain']
    args+=['--','--out',str(output),'--vehicles','1','--profile','peak','--speed','0','--duration',f'{DURATION}s',
           '--seed','1','--workers','1','--retain-hours','0','--start','2026-10-20T10:00:00']
    baseline=numeric_health() if pipeline else None
    metrics_before=metrics_snapshot()
    started_utc=dt.datetime.now(dt.timezone.utc).isoformat()
    events_before=ch("SELECT event,value FROM system.events WHERE event IN ('InsertedRows','InsertedBytes','DiskWriteElapsedMicroseconds','DiskReadElapsedMicroseconds','OSIOWaitMicroseconds','OSCPUVirtualTimeMicroseconds')") if pipeline else []
    progress=ProgressParser(); offset=0; samples=[]; io_rows=[]; docker_rows=[]; stop=threading.Event()
    stats=threading.Thread(target=docker_samples,args=(stop,docker_rows),daemon=True) if pipeline else None
    if stats: stats.start()
    started=time.monotonic(); generator=subprocess.Popen(args,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,encoding='utf-8')
    previous=windows_snapshot(pid=generator.pid); generation_end=None
    measured_process=psutil.Process(generator.pid)
    memory={'peak_sampled_tree_rss_bytes':0,'peak_sampled_tree_private_bytes':0,'max_processes':0,'per_process_peaks':{},'samples':0}
    try:
        while True:
            now=time.monotonic()
            if now-started>180: raise RuntimeError('generation/drain time budget exceeded')
            if stdout.exists():
                with stdout.open('rb') as stream:
                    stream.seek(offset); chunk=stream.read(); offset+=len(chunk); progress.feed(chunk)
            current=windows_snapshot(pid=generator.pid)
            try:
                tree=[measured_process,*measured_process.children(recursive=True)]
                resident=private=observed=0
                for process in tree:
                    try:
                        info=process.memory_info()
                        resident+=info.rss; private+=info.private; observed+=1
                        key=str(process.pid)+':'+str(process.create_time())
                        previous_peak=memory['per_process_peaks'].get(key,{'working_set':0,'private_commit':0})
                        memory['per_process_peaks'][key]={'working_set':max(previous_peak['working_set'],info.peak_wset),'private_commit':max(previous_peak['private_commit'],info.peak_pagefile)}
                    except (psutil.NoSuchProcess,psutil.AccessDenied):
                        pass
                memory['peak_sampled_tree_rss_bytes']=max(memory['peak_sampled_tree_rss_bytes'],resident)
                memory['peak_sampled_tree_private_bytes']=max(memory['peak_sampled_tree_private_bytes'],private)
                memory['max_processes']=max(memory['max_processes'],observed)
                memory['samples']+=1
            except (psutil.NoSuchProcess,psutil.AccessDenied):
                pass
            io_rows.append(interval(previous,current,1)); previous=current
            row={'elapsed':now-started,'generated':progress.snapshot()['lines']}
            if pipeline: row.update(numeric_health())
            row['heap_used_bytes']=metric_value('jvm.memory.used','VALUE','area:heap')
            samples.append(row)
            if generator.poll() is not None:
                if generation_end is None:
                    generation_end=now
                    progress.close()
                if generator.returncode: raise RuntimeError('generator failed; private stdout retained in data/')
                expected=progress.snapshot()['lines']
                if not pipeline: break
                if expected is not None and row['stored']-baseline['stored']>=expected and row['lag']==0:
                    break
            time.sleep(.5)
    finally:
        if generator.poll() is None: generator.terminate()
        generator.communicate(timeout=15)
        stop.set()
        if stats: stats.join(timeout=20)
    # The generator is finished: no second reader while source files are being appended.
    counts=source_counts(output)
    timing=json.loads(report.read_text(encoding='utf-8'))
    snapshot=progress.snapshot()
    result={'metrics_before':metrics_before,'metrics_after':metrics_snapshot(),'started_utc':started_utc,'generator_memory':memory,'label':label,'run_id':run_id,'pipeline':pipeline,'parameters':{'vehicles':1,'duration_seconds':DURATION,
            'profile':'peak','speed':0,'seed':1,'workers':1,'start':'2026-10-20T10:00:00'},
            'generator':snapshot,'source':counts,'timing':timing,'os_io_summary':summarize(io_rows),
            'samples':samples,'os_io_samples':io_rows,'docker_samples':docker_rows,
            'generation_observed_seconds':generation_end-started,'total_observed_seconds':time.monotonic()-started}
    if pipeline:
        result['baseline']=baseline
        result['final_health']=numeric_health()
        result['db']=ch("SELECT count() AS rows,countIf(parse_status='INVALID') AS invalid FROM oht.logs FINAL WHERE position(source,'"+run_id+"')>0")[0]
        result['clickhouse_events_before']=events_before
        result['clickhouse_events_after']=ch("SELECT event,value FROM system.events WHERE event IN ('InsertedRows','InsertedBytes','DiskWriteElapsedMicroseconds','DiskReadElapsedMicroseconds','OSIOWaitMicroseconds','OSCPUVirtualTimeMicroseconds')")
        result['max_sampled_lag']=max((row['lag'] or 0) for row in samples)
        result['stored_observed_seconds']=next(row['elapsed'] for row in samples if row['stored']-baseline['stored']>=snapshot['lines'])
        result['ingested_observed_seconds']=next(row['elapsed'] for row in samples if row['ingested']-baseline['ingested']>=snapshot['lines'])
        result['receive_to_store']=ch("SELECT quantilesExact(0.5,0.95,0.99)(dateDiff('millisecond',received_at,stored_at)) AS ms, countIf(stored_at<received_at) AS negative FROM oht.logs FINAL WHERE position(source,'"+run_id+"')>0")[0]
        result['complete']=int(result['db']['rows'])==counts['lines']==snapshot['lines']
    else: result['complete']=counts['lines']==snapshot['lines']
    (DATA/f'{label}-result.json').write_text(json.dumps(result,indent=2),encoding='utf-8')
    summary={key:result[key] for key in ['label','parameters','generator','source','timing','complete','generator_memory']}
    for key in ['db','max_sampled_lag','total_observed_seconds','generation_observed_seconds','stored_observed_seconds','ingested_observed_seconds','final_health']:
        if key in result: summary[key]=result[key]
    print(json.dumps({'phase':'case_complete','project':PROJECT,**summary}),flush=True)
    if not result['complete']: raise RuntimeError('source/generated/stored counts do not match')
    return result


def metric_value(name, statistic='COUNT', tag=None):
    endpoint=BACKEND+'/actuator/metrics/'+name
    if tag: endpoint+='?tag='+tag
    metric=get_json(endpoint) or {}
    return next((m['value'] for m in metric.get('measurements',[]) if m['statistic']==statistic),0)


def metrics_snapshot():
    return {'gc_seconds':metric_value('jvm.gc.pause','TOTAL_TIME'),
            'allocated_bytes':metric_value('jvm.gc.memory.allocated'),
            'promoted_bytes':metric_value('jvm.gc.memory.promoted'),
            'busy_requests':metric_value('oht.ingest.requests',tag='result:rejected_busy'),
            'store_batches':metric_value('oht.pipeline.batches',tag='result:stored')}


def compose(command, path, timeout=180):
    result=subprocess.run(['docker','compose','-f',str(path),*command],capture_output=True,text=True,timeout=timeout)
    if result.returncode:
        # Startup diagnostics can contain application output; keep them under data/.
        (DATA/'compose-error.txt').write_text(result.stdout+'\n'+result.stderr,encoding='utf-8')
        raise RuntimeError('compose failed; diagnostics retained in data/')


def ready():
    deadline=time.monotonic()+180
    while time.monotonic()<deadline:
        try:
            if get_json(BACKEND+'/actuator/health')['status']=='UP': return
        except (OSError,ValueError): pass
        time.sleep(1)
    raise RuntimeError('backend readiness timeout')


def compact_result(result,batch_size):
    memory={}
    for component in ['agent','backend','kafka','clickhouse']:
        samples=[c for row in result['docker_samples'] for c in row['containers'] if c['Name']==f'{PROJECT}-{component}-1']
        peak=max(samples,key=lambda c:float(c['MemPerc'].strip('%')))
        memory[component]={'peak':peak['MemUsage'],'peak_limit_percent':float(peak['MemPerc'].strip('%')),'peak_cpu_percent':max(float(c['CPUPerc'].strip('%')) for c in samples)}
    delta={key:result['metrics_after'][key]-value for key,value in result['metrics_before'].items()}
    return {'project':PROJECT,'batch_limit':batch_size,'generator_seconds':result['timing']['wall_seconds'],
            'stored_seconds':result['stored_observed_seconds'],'ingested_seconds':result['ingested_observed_seconds'],
            'lag_peak':result['max_sampled_lag'],'counts':result['db'],'metrics_delta':delta,
            'receive_to_store':result['receive_to_store'],'peak_heap_used_bytes':max(row['heap_used_bytes'] for row in result['samples']),
            'generator_memory':result['generator_memory'],'containers':memory,'complete':result['complete']}


def main():
    global TOKEN,DATA,PROJECT,DURATION
    parser=argparse.ArgumentParser(description='QA-910: compare real generator pipeline batches in fresh local Docker stacks. Windows + uv. Existing services using ports 19080/19423/19020 must be stopped first. Test volumes and raw data are preserved.')
    parser.add_argument('--batches',type=int,nargs='+',default=[500,1000,2000])
    parser.add_argument('--duration',type=int,default=21600,help='simulated seconds per measured run')
    parser.add_argument('--warmup-duration',type=int,default=1800)
    parser.add_argument('--jar',type=Path,required=True,help='immutable pre-STO-403 logs/raw backend JAR')
    parser.add_argument('--runtime-image',default='qa910-backend-runtime:local',help='Java image with /app/app.jar entrypoint (JDK 25+ for JARs built after OPS-816, class file 69); latest built JAR is mounted read-only')
    args=parser.parse_args()
    args.jar=require_legacy_writer(args.jar)
    if sys.platform!='win32':parser.error('local process memory sampler currently requires Windows')
    if any(n<1 or n>10000 for n in args.batches) or not 1<=args.duration<=86400 or not 1<=args.warmup_duration<=86400:
        parser.error('batch must be 1..10000; duration must be 1..86400')
    campaign=uuid.uuid4().hex[:8]; summaries=[]
    report=ROOT/'bench/results/qa910'/f'batches-{campaign}.json'
    report.parent.mkdir(parents=True,exist_ok=True)
    for index,batch_size in enumerate(args.batches,1):
        TOKEN=f'{campaign}-{index}'
        PROJECT=f'qa910-batch-{TOKEN}-b{batch_size}'
        DATA=ROOT/'data/scratch/QA-910/batches'/PROJECT/'reports';DATA.mkdir(parents=True)
        config=report.parent/f'{PROJECT}.compose.json'
        stack=compose_config(ROOT,PROJECT,batch_size,args.runtime_image)
        stack['services']['backend']['volumes'][0]['source']=str(args.jar)
        config.write_text(json.dumps(stack,indent=2),encoding='utf-8')
        print(json.dumps({'phase':'starting','project':PROJECT,'batch_limit':batch_size}),flush=True)
        try:
            compose(['up','-d'],config);ready()
            DURATION=args.warmup_duration
            run_case('warmup',pipeline=True,plain=True)
            DURATION=args.duration
            result=run_case('measured',pipeline=True,plain=True)
            summary=compact_result(result,batch_size);summaries.append(summary)
            report.write_text(json.dumps(summaries,indent=2),encoding='utf-8')
            print(json.dumps({'phase':'measured','summary':summary,'report':str(report)}),flush=True)
        finally:
            compose(['down','--remove-orphans'],config)
    print(json.dumps({'phase':'complete','report':str(report),'cases':len(summaries)}),flush=True)


if __name__=='__main__': main()
