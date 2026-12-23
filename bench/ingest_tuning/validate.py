"""Choose simple paired winner, compare large bodies, then validate a paced stream."""
import json
import pathlib
import subprocess
import sys

HERE=pathlib.Path(__file__).resolve().parent
ROOT=HERE.parents[1]
OUT=ROOT/'data/scratch/INGEST-TUNING-1102'

def result(label):
    p=OUT/'results'/label
    return json.loads((p/'summary.json').read_text()),json.loads((p/'configuration.json').read_text())['config']

def run(label,config,bytes_mib,lines,seconds,warmup,rate=0):
    subprocess.run([sys.executable,'-u',str(HERE/'run.py'),'--label',label,
                    '--heap','768','--initial-heap','768','--memory','1280m','--gc','G1',
                    '--region-mib',str(config['region_mib']),'--producer-batch',str(config['producer_batch']),
                    '--requests','32','--bytes-mib',str(bytes_mib),'--clients','64','--entropy','24',
                    '--lines',str(lines),'--warmup',str(warmup),'--seconds',str(seconds),'--rate',str(rate)],check=True)

base,config=result('paired-g1-default')
chosen='paired-g1-default'
for label in ['paired-g1-region2','paired-g1-region2-batch64']:
    candidate,c=result(label)
    if candidate['accepted_records_per_s']>base['accepted_records_per_s']*1.05 and candidate['success_latency_ms']['p95']<=base['success_latency_ms']['p95']*1.1:
        base,config,chosen=candidate,c,label
print('CHOSEN paired candidate '+chosen,flush=True)
run('large-b32',config,32,4096,45,15)
run('large-b64',config,64,4096,45,15)
a,_=result('large-b32');b,_=result('large-b64')
byte_limit=32
if (b['accepted_records_per_s']>a['accepted_records_per_s']*1.05 and
    b['success_latency_ms']['p95']<=a['success_latency_ms']['p95']*1.2 and b['after_gc_peak_ratio']<.8):
    byte_limit=64
selection={'paired_winner':chosen,'bytes_mib':byte_limit,'config':config,
           'criterion':'Additional region/batch setting needs >5% throughput gain with <=10% p95 regression. Extra byte budget needs >5% large-body throughput gain with <=20% p95 regression and sampled after-GC occupancy <80%. These are experiment selection criteria, not production SLOs.'}
(OUT/'selection.json').write_text(json.dumps(selection,indent=2),encoding='utf-8')
run('steady-150k',config,byte_limit,1024,90,20,150000)
