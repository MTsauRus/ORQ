# /// script
# requires-python = ">=3.10"
# dependencies = ["psutil>=7.2,<8"]
# ///
"""Measure bounded, sequential tuning phases in an existing private scale replay.

Agents must already be stopped. Never deletes rows, source files or volumes.
Numeric results only. Different backlog phases are exploratory, not controlled A/B.
"""
import argparse
import json
from pathlib import Path
import sys
import threading
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT))
from bench.sim import compare_batches as p
from bench.sim.scale_pipeline import docker_samples, metric_snapshot, save, emit
from bench.sim.legacy_writer import require_legacy_compose


def phase(name, seconds, output):
    initial = metric_snapshot()
    first = p.numeric_health()
    stats = []
    stop = threading.Event()
    worker = threading.Thread(target=docker_samples,args=(stop,stats,p.PROJECT),daemon=True)
    worker.start()
    began = time.monotonic()
    samples=[]
    try:
        while time.monotonic()-began < seconds:
            time.sleep(10)
            health = p.numeric_health()
            samples.append(health)
            emit(phase=name,elapsed=time.monotonic()-began,**health)
    finally:
        stop.set()
        worker.join(timeout=20)
    elapsed = time.monotonic()-began
    final = metric_snapshot()
    last = p.numeric_health()
    gc = final['gc_seconds']-initial['gc_seconds']
    result={'phase':name,'seconds':elapsed,'first':first,'last':last,
            'store_rps':(last['stored']-first['stored'])/elapsed,
            'gc_pause_seconds':gc,'gc_pause_fraction':gc/elapsed,
            'allocated_bytes':final['allocated_bytes']-initial['allocated_bytes'],
            'docker':stats,'samples':samples}
    save(output,result)
    emit(phase=name+'_result',store_rps=result['store_rps'],gc_pause_fraction=result['gc_pause_fraction'])


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--project',required=True)
    parser.add_argument('--live',action='store_true',help='compare with agent input running, preserving all volumes')
    args=parser.parse_args()
    if not args.project.startswith('buf307-scale-') or any(c not in 'abcdefghijklmnopqrstuvwxyz0123456789-' for c in args.project):
        parser.error('invalid scale project')
    p.PROJECT=args.project
    private=ROOT/'data/scratch/BUF-307/scale200m'/args.project/'private'
    p.DATA=private
    config_path=ROOT/'bench/results/scale200m'/f'{args.project}.compose.json'
    config=json.loads(config_path.read_text())
    require_legacy_compose(config)
    if args.live:
        agents=[n for n in config['services'] if n.startswith('agent-')]
        for workers,batch in [(6,50000),(12,25000)]:
            p.compose(['stop',*agents],config_path,timeout=90)
            p.compose(['stop','-t','60','backend'],config_path,timeout=90)
            backend=config['services']['backend']
            backend['mem_limit']='5g'
            env=backend['environment']
            env['JAVA_TOOL_OPTIONS']='-Xms1g -Xmx3g'
            env['OHT_PIPELINE_CONCURRENCY']=str(workers)
            env['SPRING_KAFKA_CONSUMER_MAX_POLL_RECORDS']=str(batch)
            env.pop('SPRING_APPLICATION_JSON',None)
            if workers==12:
                env['SPRING_APPLICATION_JSON']=json.dumps({'spring':{'kafka':{'consumer':{'properties':{
                    'partition.assignment.strategy':'org.apache.kafka.clients.consumer.RoundRobinAssignor',
                    'max.partition.fetch.bytes':4194304}}}}})
            save(config_path,config)
            p.compose(['up','-d','--no-deps','backend'],config_path,timeout=120)
            p.ready()
            p.compose(['start',*agents],config_path,timeout=120)
            time.sleep(20)
            phase(f'live_heap3g_workers{workers}',60,private/f'tuning-live-{workers}.json')
        emit(phase='live_tuning_complete_input_running',project=args.project)
        return
    if (private/'tuning-before.compose.json').exists():
        parser.error('tuning evidence already exists')
    save(private/'tuning-before.compose.json',config)
    phase('heap2g_workers6',30,private/'tuning-1.json')
    for name,workers,batch in [('heap3g_workers6',6,50000),('heap3g_workers12',12,25000)]:
        p.compose(['stop','-t','60','backend'],config_path,timeout=90)
        backend=config['services']['backend']
        backend['mem_limit']='5g'
        backend['environment']['JAVA_TOOL_OPTIONS']='-Xms1g -Xmx3g'
        backend['environment']['OHT_PIPELINE_CONCURRENCY']=str(workers)
        backend['environment']['SPRING_KAFKA_CONSUMER_MAX_POLL_RECORDS']=str(batch)
        if workers==12:
            backend['environment']['SPRING_APPLICATION_JSON']=json.dumps({'spring':{'kafka':{'consumer':{'properties':{
                'partition.assignment.strategy':'org.apache.kafka.clients.consumer.RoundRobinAssignor',
                'max.partition.fetch.bytes':4194304}}}}})
        save(config_path,config)
        p.compose(['up','-d','--no-deps','backend'],config_path,timeout=120)
        p.ready()
        time.sleep(10)
        phase(name,30,private/f'tuning-{2 if workers==6 else 3}.json')
    emit(phase='tuning_complete_agents_still_paused',project=args.project)


if __name__=='__main__':
    main()
