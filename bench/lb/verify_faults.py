"""OPS-804 전용 프로젝트의 합성 장애 시험. 중지한 서비스는 finally에서 복구한다."""
from __future__ import annotations
import argparse, datetime as dt, json, pathlib, subprocess, time, uuid
from urllib.parse import urlencode
import verify_pipeline as p
import verify_proxy as proxy

ROOT = pathlib.Path(__file__).resolve().parents[2]
COMPOSE = ['docker','compose','--env-file',str(ROOT/'infra/lb/lb.env.example'),'-p','oht-lb','-f',str(ROOT/'infra/compose.lb.yml')]
TEST = ['docker','compose','-p','oht-lb-test','-f',str(ROOT/'bench/lb/compose.test.yml')]
BASE = 'http://127.0.0.1:18000'
CH = p.smoke.ClickHouse('http://127.0.0.1:18223','oht','oht_local_dev')
DEVICE = 'OHT-0001'

def cmd(args, capture=False):
    r = subprocess.run(args,cwd=ROOT,check=True,capture_output=capture,text=True,encoding='utf-8',timeout=180)
    return r.stdout if capture else ''

def wait(check, timeout=150):
    end=time.monotonic()+timeout
    while time.monotonic()<end:
        try:
            result=check()
            if result: return result
        except (OSError,ValueError,KeyError): pass
        time.sleep(1)
    raise AssertionError('bounded recovery wait expired')

def ready(service):
    def check():
        state=json.loads(cmd(['docker','inspect',f'oht-lb-{service}-1','--format','{{json .State}}'],True))
        return state['Running'] and state.get('Health',{}).get('Status','healthy')=='healthy'
    return wait(check)

def health():
    return json.loads(cmd(COMPOSE+['exec','-T','backend','curl','-sS','--max-time','20','http://127.0.0.1:8080/actuator/health'],True))

def agent_metrics():
    code,body=p.smoke.http('GET','http://127.0.0.1:12120/api/v1/metrics')
    return json.loads(body) if code==200 else {}

def new_run(kind): return f'fault-{kind}-'+uuid.uuid4().hex[:12]

def fixture(run,n=20):
    now=p.smoke.utc_now()
    source=p.smoke.Source(ROOT/'data/scratch/OPS-804/runs',run,f'{DEVICE}/SideLogger/SIDEA_{now.strftime("%Y%m%d_%H")}.jsonl')
    for i in range(n): source.append(p.smoke.record(now,'INFO','TEST','FAULT',{'index':i}))
    return {(source.source,off):raw for off,raw in source.expected.items()}

def direct(run,n=1):
    now=p.smoke.utc_now(); source=f'{run}/{DEVICE}/SideLogger/SIDEA_direct.jsonl'; records=[]; expected={}
    offset=0
    for i in range(n):
        raw=p.smoke.record(now,'INFO','TEST','DIRECT',{'index':i})
        records.append({'device_id':DEVICE,'source':'/logs/'+source,'offset':offset,'collected_at':p.smoke.iso_ms(now),'raw':raw})
        expected[(source,offset)]=raw; offset+=len(raw.encode())+1
    return ('\n'.join(json.dumps(r) for r in records)+'\n').encode(),expected

def post(body): return p.smoke.http('POST',BASE+'/api/v1/logs',body,{'Content-Type':'application/x-ndjson'})

def rows(run):
    return CH.rows('SELECT source,toString(`offset`) AS offset,raw FROM logs FINAL WHERE device_id={d:String} AND startsWith(source,{p:String})',d=DEVICE,p=run+'/')

def verify(run,expected):
    start=time.monotonic()
    def check():
        got=rows(run)
        return len(got)==len(expected) and {(r['source'],int(r['offset'])):r['raw'] for r in got}==expected
    wait(check,180)
    return {'expected':len(expected),'logical_rows':len(rows(run)),'missing':0,'extra':0,'raw_mismatch':0,'recovery_to_visible_seconds':round(time.monotonic()-start,3)}

def service_fault(service):
    run=new_run(service); expected={}; result={'case':service,'run':run,'metrics_before':agent_metrics()}
    before=health()['components']['pipeline']['details']
    try:
        cmd(COMPOSE+['stop',service]); t=time.monotonic()
        expected.update(fixture(run))
        if service=='backend':
            body,more=direct(run); code,_=post(body)
            # Docker's stale endpoint can reject immediately (502) or time out (504).
            assert code in (502,504),code
            assert p.smoke.http('GET',BASE+'/healthz')[0]==200
            result['http_during_fault']=code
        elif service=='kafka':
            body,more=direct(run); code,_=post(body)
            result['http_during_fault']=code
            assert code==503,code
            assert not rows(run),'stored rows while broker stopped'
        else:
            body,more=direct(run,3); code,response=post(body)
            assert code==200 and json.loads(response)['accepted']==3,(code,response[:100])
            expected.update(more); result['http_during_fault']=code
        time.sleep(8)
        result['held_seconds']=round(time.monotonic()-t,3)
        result['metrics_during']=agent_metrics()
        if service=='clickhouse':
            during=health()['components']['pipeline']['details']
            result['pipeline_before']=before; result['pipeline_during']=during
            assert during['kafkaLag']>=len(expected),during
            assert during['kafkaCommittedOffset']==before['kafkaCommittedOffset'], 'commit advanced while store unavailable'
            assert during['consecutiveFailures']>0,during
    finally:
        cmd(COMPOSE+['start',service]); ready(service)
    # A failed direct HTTP probe is a client-owned request, so explicitly retry the same identity.
    if service in ('backend','kafka'):
        wait(lambda: post(body)[0]==200,90); expected.update(more)
    result.update(verify(run,expected)); result['pipeline_after']=health()['components']['pipeline']['details']
    result['metrics_after']=agent_metrics()
    return result

def ip_replacement():
    run=new_run('ip'); container='oht-lb-backend-1'; network='oht-lb_default'; holder='oht-lb-ip-reservation'
    old=json.loads(cmd(['docker','inspect',container,'--format','{{json .NetworkSettings.Networks}}'],True))[network]['IPAddress']
    held=False
    try:
        cmd(COMPOSE+['stop','backend']); expected=fixture(run)
        assert post(direct(run)[0])[0] in (502,504)
        # Remove only the disposable backend container; its bind state is preserved.
        cmd(COMPOSE+['rm','-f','backend'])
        cmd(['docker','run','-d','--name',holder,'--pull','never','--network',network,'--ip',old,'alpine:3.20','sleep','300']); held=True
        started=time.monotonic()
        cmd(COMPOSE+['up','-d','--no-deps','--no-build','--pull','never','backend']); ready('backend')
        new=json.loads(cmd(['docker','inspect',container,'--format','{{json .NetworkSettings.Networks}}'],True))[network]['IPAddress']
        assert new!=old,(old,new)
        body,more=direct(run)
        wait(lambda: post(body)[0]==200,60); expected.update(more)
        result={'case':'backend_new_ip','run':run,'old_ip':old,'new_ip':new,'restart_to_accepted_seconds':round(time.monotonic()-started,3)}
        result.update(verify(run,expected)); return result
    finally:
        if held: cmd(['docker','rm','-f',holder])
        cmd(COMPOSE+['up','-d','--no-deps','--no-build','--pull','never','backend']); ready('backend')

def peer_failure():
    nodes=['http://127.0.0.1:18011','http://127.0.0.1:18012','http://127.0.0.1:18013']; base='http://127.0.0.1:18001'
    cmd(TEST+['up','-d','--pull','never']); wait(lambda:proxy.request(base,'GET','/healthz')[0]==200,30)
    proxy.reset(nodes); c=proxy.connection(base); codes=[]; selected=[]; paused=False
    try:
        cmd(['docker','pause','oht-lb-test-ingest-1-1']); paused=True
        for i in range(10):
            code,_,event=proxy.request(base,'POST','/api/v1/logs',b'{}\n',{'X-Probe-Id':f'fault-peer-{i}'},conn=c)
            codes.append(code)
            if code==200: selected.append(event['node'])
        assert 504 in codes,codes
        assert codes.count(504)==1 and set(codes)<= {200,504},codes
        assert set(selected)=={'ingest-2'},selected
    finally:
        c.close()
        if paused: cmd(['docker','unpause','oht-lb-test-ingest-1-1'])
    try:
        time.sleep(11)
        hits=proxy.events(nodes[:2])
        assert all(sum(e['probe']==f'fault-peer-{i}' for e in hits)==1 for i in range(10)), 'single POST replayed'
        proxy.reset(nodes)
        c=proxy.connection(base)
        try:
            for _ in range(100): assert proxy.request(base,'POST','/api/v1/logs',b'{}\n',conn=c)[0]==200
        finally: c.close()
        counts={name:sum(e['node']==name for e in proxy.events(nodes[:2])) for name in ('ingest-1','ingest-2')}
        # Passive failure temporarily reduces effective weight; recovery need not be exactly 50:50.
        assert sum(counts.values())==100 and all(n>0 for n in counts.values()),counts
        return {'case':'synthetic_peer_hang','statuses':codes,'survivor':'ingest-2','post_replays':0,'after_recovery_counts':counts}
    finally: cmd(TEST+['stop'])

def main():
    ap=argparse.ArgumentParser(); ap.add_argument('--case',choices=['backend','kafka','clickhouse','ip','peer','all'],default='all'); ap.add_argument('--output',required=True)
    a=ap.parse_args(); out=pathlib.Path(a.output); out.parent.mkdir(parents=True,exist_ok=True)
    report={'started_at':dt.datetime.now(dt.timezone.utc).isoformat(),'results':[]}
    for case in (['backend','kafka','clickhouse','ip','peer'] if a.case=='all' else [a.case]):
        print('START',case,flush=True)
        try:
            result=ip_replacement() if case=='ip' else peer_failure() if case=='peer' else service_fault(case)
            report['results'].append({'status':'PASS',**result}); print('PASS',case,json.dumps({k:v for k,v in result.items() if not k.startswith(('metrics','pipeline'))}),flush=True)
        except Exception as e:
            report['results'].append({'case':case,'status':'FAIL','error':str(e)}); raise
        finally: out.write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding='utf-8')

if __name__=='__main__': main()
