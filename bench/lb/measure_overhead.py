"""같은 backend 1대의 direct/LB 추가 비용. Docker 내부에서 고정 요청률로 교차 실행한다.

최대 처리량 또는 여러 ingest 확장 시험이 아니다. 원문은 합성이며 결과에는 수치만 저장한다.
"""
from __future__ import annotations
import argparse, concurrent.futures, datetime as dt, http.client, json, math, pathlib, statistics, threading, time, uuid
from urllib.parse import urlsplit, urlencode

def http_request(base,method,path,body=None,headers=None):
    u=urlsplit(base); c=http.client.HTTPConnection(u.hostname,u.port or 80,timeout=15)
    try:
        c.request(method,path,body,headers or {}); r=c.getresponse(); return r.status,r.read()
    finally:c.close()

def ch(sql):
    code,body=http_request('http://clickhouse:8123','POST','/?'+urlencode({'user':'oht','password':'oht_local_dev','database':'oht','default_format':'JSONEachRow'}),sql.encode())
    assert code==200,f'ClickHouse status {code}'
    return [json.loads(line) for line in body.splitlines()]

def quantiles(values):
    v=sorted(values)
    if not v:return {}
    return {'p50':statistics.median(v),'p95':v[max(0,math.ceil(.95*len(v))-1)],'p99':v[max(0,math.ceil(.99*len(v))-1)],'max':v[-1]}

def phase(base,label,seconds,args):
    run='lb-cost-'+uuid.uuid4().hex[:16]
    source=f'{run}/OHT-BENCH/SideLogger/SIDEA_synthetic.jsonl'
    tstamp=dt.datetime.now(dt.timezone.utc).isoformat(timespec='milliseconds')
    raw=json.dumps({'time':tstamp,'lvl':'INFO','grp':'BENCH','ev':'COST','data':{'padding':'x'*128}},separators=(',',':'))
    rawbytes=len(raw.encode())+1
    target=int(args.rate*seconds); begin=time.monotonic()+.3; cpu=time.process_time(); wall=time.time()+.3
    cancel=threading.Event()
    def worker(w):
        u=urlsplit(base); c=http.client.HTTPConnection(u.hostname,u.port or 80,timeout=5); records=[]
        try:
            for seq in range(w,target,args.connections):
                if cancel.is_set():break
                scheduled=begin+seq/args.rate; remaining=scheduled-time.monotonic()
                if remaining>0:time.sleep(remaining)
                late=max(0,time.monotonic()-scheduled)
                collected=dt.datetime.now(dt.timezone.utc).isoformat(timespec='microseconds')
                batch=[{'device_id':'OHT-BENCH','source':'/logs/'+source,'offset':(seq*args.batch+i)*rawbytes,'collected_at':collected,'raw':raw} for i in range(args.batch)]
                body=('\n'.join(json.dumps(x,separators=(',',':')) for x in batch)+'\n').encode()
                started=time.perf_counter(); status=0; accepted=0
                try:
                    c.request('POST','/api/v1/logs',body,{'Content-Type':'application/x-ndjson'})
                    r=c.getresponse(); response=r.read(); status=r.status
                    if status==200: accepted=json.loads(response)['accepted']
                except (OSError,http.client.HTTPException,ValueError): c.close()
                records.append((status,accepted,(time.perf_counter()-started)*1000,late*1000,len(body)))
                if status!=200 or accepted!=args.batch:cancel.set()
        finally:c.close()
        return records
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.connections) as pool:
        allrows=[r for part in pool.map(worker,range(args.connections)) for r in part]
    end=time.monotonic(); endwall=time.time(); cpuused=time.process_time()-cpu
    accepted=sum(r[1] for r in allrows); errors=sum(r[0]!=200 or r[1]!=args.batch for r in allrows)
    sql=f"SELECT count() AS n,uniqExact(`offset`) AS identities FROM logs FINAL WHERE source='{source}' AND device_id='OHT-BENCH'"
    deadline=time.monotonic()+120; stored={}
    while time.monotonic()<deadline:
        stored=ch(sql)[0]
        if int(stored['n'])==accepted:break
        time.sleep(.5)
    verified_at=time.monotonic()
    exact=int(stored['n'])==accepted and int(stored['identities'])==accepted
    store=ch(f"SELECT quantilesExact(0.5,0.95,0.99)(dateDiff('microsecond',collected_at,stored_at)/1000.0) AS ms FROM logs FINAL WHERE source='{source}'")[0]['ms'] if accepted else []
    result={'label':label,'run':run,'endpoint':base,'start_epoch':wall,'end_epoch':endwall,'duration_seconds':end-begin,
            'target_rps':args.rate,'connections':args.connections,'batch_lines':args.batch,'raw_line_bytes_with_newline':rawbytes,
            'request_bytes_mean':statistics.mean(r[4] for r in allrows) if allrows else 0,'requests':len(allrows),'target_requests':target,
            'http_errors':errors,'accepted_lines':accepted,'stored_logical_lines':int(stored['n']),'unique_identities':int(stored['identities']),
            'identity_counts_match':exact,'rps':len(allrows)/(end-begin),'accepted_lines_per_second':accepted/(end-begin),
            'stored_lines_per_second_until_observed':accepted/(verified_at-begin),
            'response_ms':quantiles([r[2] for r in allrows]),'scheduler_lateness_ms':quantiles([r[3] for r in allrows]),
            'collected_to_stored_ms_p50_p95_p99':store,'generator_cpu_seconds':cpuused}
    if errors or len(allrows)!=target or not exact:raise AssertionError(json.dumps(result))
    return result

def main():
    ap=argparse.ArgumentParser(); ap.add_argument('--output',required=True); ap.add_argument('--seconds',type=int,default=30)
    ap.add_argument('--warmup',type=int,default=5); ap.add_argument('--rate',type=int,default=100); ap.add_argument('--connections',type=int,default=4); ap.add_argument('--batch',type=int,default=10)
    args=ap.parse_args(); out=pathlib.Path(args.output); out.parent.mkdir(parents=True,exist_ok=True)
    report={'kind':'single-backend fixed-rate LB cost, not capacity','args':vars(args),'results':[]}
    endpoints={'direct':'http://backend:8080','lb':'http://lb:80'}
    for pair,order in enumerate([['direct','lb'],['lb','direct'],['direct','lb']],1):
        for route in order:
            print(f'WARMUP pair={pair} route={route}',flush=True)
            phase(endpoints[route],f'warmup-{pair}-{route}',args.warmup,args)
            print(f'MEASURE pair={pair} route={route}',flush=True)
            r=phase(endpoints[route],f'{pair}-{route}',args.seconds,args)
            report['results'].append(r); out.write_text(json.dumps(report,indent=2),encoding='utf-8')
            print(json.dumps(r),flush=True)
    print('PASS 3 paired direct/LB comparisons',flush=True)

if __name__=='__main__': main()
