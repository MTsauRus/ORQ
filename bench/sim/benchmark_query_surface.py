"""Supplement content timings with read-only list, timeline, aggregate and context checks."""
import argparse
import datetime as dt
import json
from pathlib import Path
import re
import sys
import time
import urllib.parse

sys.path.insert(0,str(Path(__file__).resolve().parent))
import benchmark_content as b


def main():
    p=argparse.ArgumentParser();p.add_argument('--selection',type=Path,required=True);p.add_argument('--repeats',type=int,default=2)
    args=p.parse_args();selection=json.loads(args.selection.read_text(encoding='utf-8'));anchor=selection['anchor']
    tag=dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    private=b.ROOT/'data/scratch/BUF-307/search'/('surface-'+tag);private.mkdir(parents=True)
    out=b.ROOT/'bench/sim/results'/('buf307-search-surface-'+tag+'.json')
    start=int(anchor['event_ms'])//60000*60000
    minute={'from':b.iso(start),'to':b.iso(start+60000),'limit':50}
    hour={**minute,'to':b.iso(start+3600000)}
    device=anchor['device_id'];cases=[]
    def add(name,path,params,kind):cases.append((name,path,params,kind))
    for label,window in [('1min',minute),('1hour',hour)]:
        for scope in ['all','device']:
            single={} if scope=='all' else {'deviceId':device}
            plural={} if scope=='all' else {'deviceIds':[device]}
            add('list_'+scope+'_'+label,'',dict(window,**single),'list')
            add('timeline_'+scope+'_'+label,'/search',dict(window,**plural),'timeline')
    add('list_noise_exclude_device_1hour','',{**hour,'deviceId':device,'noise':'exclude'},'list')
    add('list_noise_only_device_1hour','',{**hour,'deviceId':device,'noise':'only'},'list')
    add('timeline_asc_device_1hour','/search',{**hour,'deviceIds':[device],'order':'asc'},'timeline')
    add('timeline_filters_device_1hour','/search',{**hour,'deviceIds':[device],'logTypes':[anchor['log_type']],'levels':[anchor['level']]},'timeline')
    add('timeline_page1_device_1hour','/search',{**hour,'deviceIds':[device],'page':1},'timeline')
    for scope in ['all','device']:
        bounds={k:v for k,v in hour.items() if k!='limit'}
        if scope=='device':bounds['deviceId']=device
        add('summary_'+scope+'_1hour','/summary',bounds,'summary')
        add('noise_'+scope+'_1hour','/noise',bounds,'noise')
    # Anchor identifiers are fetched privately; no raw log or search term is printed.
    detail=b.ch("SELECT device_id,source,toInt64(offset) AS offset,hex(SHA256(raw)) AS raw_hash FROM oht.logs FINAL WHERE device_id={device:String} AND parse_status='VALID' LIMIT 1",{'param_device':device})[0]
    for count in [0,5]:
        add('context_'+str(count)+'_neighbors','/context',{'deviceId':device,'source':detail['source'],'offset':detail['offset'],'before':count,'after':count},'context')
    report={'run':tag,'started_unix':time.time(),'target':'local GET query API on existing 200M DB','integrity_passed':False,'repeats':args.repeats,'case_count':len(cases),'requests':[],
            'limitations':['Sequential observations with existing caches; not percentiles or concurrency capacity.','Known source integrity failure remains. Content benchmark is in a separate result file.']}
    for repeat in range(1,args.repeats+1):
        for name,path,params,kind in cases:
            start_wall=time.time();t=time.perf_counter();status=None;raw=b'';payload={};error=None
            try:
                status,raw=b.http(b.API+'/api/v1/logs'+path+'?'+urllib.parse.urlencode(params,doseq=True),timeout=75)
                payload=json.loads(raw)
            except (OSError,ValueError) as exc:error=type(exc).__name__
            elapsed=time.perf_counter()-t;end_wall=time.time();checks={}
            if status==200:
                items=payload.get('items',[])
                if kind in ['list','timeline']:
                    checks['count_limit']=payload.get('count')==len(items) and len(items)<=params['limit']
                    checks['identity_unique']=len({b.identity(i) for i in items})==len(items)
                    checks['time_range']=all(b.millis(params['from'])<=b.millis(i['eventTime'])<b.millis(params['to']) for i in items)
                    if params.get('deviceId') or params.get('deviceIds'):checks['device']=all(i['deviceId']==device for i in items)
                    if params.get('noise')=='exclude':checks['noise_filter']=all(i['noiseClass']=='none' for i in items)
                    if params.get('noise')=='only':checks['noise_filter']=all(i['noiseClass']!='none' for i in items)
                    if params.get('logTypes'):checks['logtype_filter']=all(i['logType'] in params['logTypes'] for i in items)
                    if params.get('levels'):checks['level_filter']=all(i['level'] in params['levels'] for i in items)
                    keys=[(b.millis(i['eventTime']),*b.identity(i)) for i in items]
                    checks['order']=keys==sorted(keys,reverse=kind=='timeline' and params.get('order','desc')=='desc')
                elif kind=='summary':
                    checks['status_sum']=sum(payload['byParseStatus'].values())==payload['total']
                    checks['noise_sum']=sum(payload['byNoiseClass'].values())==payload['total']
                elif kind=='noise':checks['hidden_within_total']=0<=payload['hidden']<=payload['total']
                elif kind=='context':
                    checks['anchor_identity']=b.identity(payload['anchor'])==(device,detail['source'],detail['offset'])
                    checks['anchor_raw_hash']=b.hashlib.sha256(payload['anchor']['raw'].encode()).hexdigest().upper()==detail['raw_hash']
            elif isinstance(payload.get('error'),str) and re.fullmatch('[A-Z_0-9]+',payload['error']):error=payload['error']
            row={'case':name,'round':repeat,'group':kind,'scope':'device' if 'device' in name or kind=='context' else 'all','window_seconds':60 if '1min' in name else 3600,'expected_status':200,
                 'status':status,'seconds':round(elapsed,6),'rows':payload.get('count',payload.get('total')),'bytes':len(raw),'checks':checks,'passed':status==200 and all(checks.values()),
                 'error':error,'started_unix':start_wall,'finished_unix':end_wall}
            report['requests'].append(row);b.write(out,report)
            b.write(private/(name+'-'+str(repeat)+'.json'),{'params':params,'status':status,'response':payload})
            print(json.dumps({k:row[k] for k in ['case','round','status','seconds','rows','passed','error']}),flush=True)
            if status is None:raise RuntimeError('Transport error; stopped')
    time.sleep(10);b.attach_db_stats(report);b.summarize(report);report['finished_at']=dt.datetime.now(dt.timezone.utc).isoformat();b.write(out,report)
    print(json.dumps({'finished':True,'report':str(out.relative_to(b.ROOT)),'requests':len(report['requests']),'passed':sum(r['passed'] for r in report['requests'])}),flush=True)


if __name__=='__main__':main()
