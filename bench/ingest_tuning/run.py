"""Run one isolated configuration; emits exact settings, image ID, JFR, raw metrics and results."""
import argparse
import json
import os
import pathlib
import subprocess
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parents[2]
OUT = ROOT / 'data/scratch/INGEST-TUNING-1102'
PROJECT = 'oht-ingest-tune-1102'
COMPOSE = ['docker','compose','-f',str(ROOT/'bench/ingest_tuning/compose.yml')]

def command(args, env=None, timeout=180):
    p = subprocess.run(args,cwd=ROOT,env=env,text=True,encoding='utf-8',errors='replace',capture_output=True,timeout=timeout)
    if p.returncode:
        raise RuntimeError(' '.join(args[:5])+'\n'+p.stdout[-3000:]+'\n'+p.stderr[-3000:])
    return p.stdout

def offsets():
    value=command(['docker','exec',PROJECT+'-kafka-1','/opt/kafka/bin/kafka-get-offsets.sh',
                   '--bootstrap-server','localhost:9092','--topic','oht.logs.v1'])
    return sum(int(line.rsplit(':',1)[1]) for line in value.splitlines() if line.startswith('oht.logs.v1:'))

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument('--label',required=True)
    ap.add_argument('--requests',type=int,default=32)
    ap.add_argument('--bytes-mib',type=int,default=32)
    ap.add_argument('--heap',type=int,default=384)
    ap.add_argument('--initial-heap',type=int,default=128)
    ap.add_argument('--memory',default='512m')
    ap.add_argument('--gc',choices=['Serial','G1','Parallel'],default='Serial')
    ap.add_argument('--clients',type=int,default=32)
    ap.add_argument('--lines',type=int,default=1024)
    ap.add_argument('--seconds',type=int,default=45)
    ap.add_argument('--warmup',type=int,default=20)
    ap.add_argument('--encoding',default='gzip')
    ap.add_argument('--jfr',action='store_true')
    ap.add_argument('--rate',type=float,default=0)
    ap.add_argument('--entropy',type=int,default=0)
    ap.add_argument('--producer-batch',type=int,default=16384)
    ap.add_argument('--region-mib',type=int,default=0)
    args=ap.parse_args()
    case=OUT/'results'/args.label
    case.mkdir(parents=True,exist_ok=True)
    java=f'-Xms{args.initial_heap}m -Xmx{args.heap}m -XX:+Use{args.gc}GC -Xlog:gc*:file=/measure/results/{args.label}/gc.log:time,uptime,level,tags'
    if args.region_mib:
        if args.gc != 'G1':
            raise ValueError('G1 region size requires G1')
        java += f' -XX:G1HeapRegionSize={args.region_mib}m'
    env=os.environ.copy()
    env.update(TUNE_REQUESTS=str(args.requests),TUNE_BYTES=str(args.bytes_mib*1048576),TUNE_JAVA=java,TUNE_MEMORY=args.memory,TUNE_BATCH=str(args.producer_batch))
    print('START '+json.dumps(vars(args)),flush=True)
    command(COMPOSE+['up','-d','--no-build','--pull','never','--force-recreate','--wait','--wait-timeout','120','ingest'],env,180)
    container=command(COMPOSE+['ps','-q','ingest']).strip()
    info=json.loads(command(['docker','inspect',container]))[0]
    metadata={'config':vars(args),'java':java,'image':info['Image'],'memory_limit':info['HostConfig']['Memory'],
              'nano_cpus':info['HostConfig']['NanoCpus'],'revision':(OUT/'source-revision.txt').read_text().strip()}
    metadata['vm_flags']=command(['docker','exec',container,'jcmd','1','VM.flags'])
    (case/'configuration.json').write_text(json.dumps(metadata,indent=2),encoding='utf-8')
    if args.jfr:
        command(['docker','exec',container,'jcmd','1','JFR.start','name=bench','settings=profile',
                 f'filename=/measure/results/{args.label}/profile.jfr'])
    kafka_before=offsets()
    output=command(['docker','run','--rm','--network',PROJECT+'_default',
                    '-v',str(ROOT/'bench/ingest_tuning')+':/bench:ro',
                    '-v',str(OUT)+':/measure','python:3.13-slim','python','/bench/load.py',
                    '--label',args.label,'--clients',str(args.clients),'--lines',str(args.lines),
                    '--seconds',str(args.seconds),'--warmup',str(args.warmup),'--encoding',args.encoding,
                    '--rate',str(args.rate),'--entropy',str(args.entropy)],timeout=args.seconds+args.warmup+180)
    (case/'generator-output.json').write_text(output,encoding='utf-8')
    kafka_after=offsets()
    if args.jfr:
        command(['docker','exec',container,'jcmd','1','JFR.stop','name=bench'])
    (case/'service.log').write_text(command(['docker','logs',container]),encoding='utf-8')
    s=json.loads((case/'summary.json').read_text())
    s['kafka_offset_delta_full']=kafka_after-kafka_before
    s['kafka_counter_match']=s['kafka_offset_delta_full']==s['client_accepted_records_full']
    (case/'summary.json').write_text(json.dumps(s,indent=2),encoding='utf-8')
    if s['server_metrics_accepted_delta_full'] != s['client_accepted_records_full'] or not s['kafka_counter_match']:
        raise RuntimeError('Client/server/Kafka physical-record counts do not agree; case is invalid')
    print('RESULT '+json.dumps({'label':args.label,'records_s':s['accepted_records_per_s'],'busy_pct':s['busy_pct'],
        'p95_ms':s['success_latency_ms']['p95'],'gc_seconds':s['gc_pause_seconds'],
        'busy_reason':s['busy_by_reason'],'stage_ms':{k:round(v['mean_ms'] or 0,3) for k,v in s['phase_timings'].items()},
        'counter_match':s['server_metrics_accepted_delta_full']==s['client_accepted_records_full']}),flush=True)

if __name__=='__main__':
    main()
