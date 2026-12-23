"""Read-only latency observations on the existing scale DB; prints numeric metadata only."""
import base64, datetime as dt, hashlib, json, re, time, urllib.request, urllib.parse, urllib.error
from pathlib import Path

ROOT=Path(__file__).resolve().parents[2]
OUT=ROOT/'bench/results/scale200m'
PRIVATE=ROOT/'data/scratch/BUF-307/scale200m/buf307-scale-200m/private'
HEADERS={'Authorization':'Basic '+base64.b64encode(b'oht:oht_local_dev').decode()}
API='http://127.0.0.1:19080/api/v1/logs'

def ch(sql):
    req=urllib.request.Request('http://127.0.0.1:19423',data=(sql+' FORMAT JSONEachRow').encode(),headers=HEADERS)
    with urllib.request.urlopen(req,timeout=120) as r:return [json.loads(s) for s in r if s.strip()]

def iso(ms):return dt.datetime.fromtimestamp(ms/1000,dt.timezone.utc).isoformat(timespec='milliseconds').replace('+00:00','Z')
def ident(row):return (row['deviceId'],row['source'],row['offset'])
def strings(value):
    if isinstance(value,str):yield value
    elif isinstance(value,dict):
        for v in value.values():yield from strings(v)
    elif isinstance(value,list):
        for v in value:yield from strings(v)

report={'target':'local Spring API with existing ClickHouse data','integrity_passed':False,'requests':[],
        'limitations':['Known source/raw/offset corruption remains. These checks compare API behavior with the stored dataset.',
                       'Sequential requests only; first/repeat observations are not cold-cache measurements or latency percentiles.']}
last={}

def call(name,path='',params=None,body=None,check=None):
    url=API+path+('?' + urllib.parse.urlencode(params,doseq=True) if params else '')
    req=urllib.request.Request(url,data=json.dumps(body).encode() if body is not None else None,
                              headers={'Content-Type':'application/json'} if body is not None else {})
    begin=time.monotonic();status=None;error=None;payload={};nbytes=0
    try:
        try: response=urllib.request.urlopen(req,timeout=40)
        except urllib.error.HTTPError as e:response=e
        with response:
            status=response.status;raw=response.read(9*1024*1024+1);nbytes=len(raw)
        if nbytes>9*1024*1024:raise ValueError('response too large')
        payload=json.loads(raw)
    except (OSError,ValueError) as e:error=type(e).__name__
    elapsed=time.monotonic()-begin
    checks={}
    if status==200:
        if 'items' in payload:
            items=payload['items']
            checks={'count_matches':payload['count']==len(items),'limit_respected':len(items)<=50,
                    'unique_identities':len({ident(i) for i in items})==len(items)}
            if any('dataJson' in i for i in items):
                checks['json_object_or_null']=all(i.get('dataJson') is None or isinstance(i.get('dataJson'),dict) for i in items)
        if check:checks.update(check(payload))
    else:
        code=payload.get('error','') if isinstance(payload,dict) else ''
        if isinstance(code,str) and re.fullmatch('[A-Z_0-9]+',code):error=code
    row={'case':name,'status':status,'seconds':round(elapsed,4),'bytes':nbytes,
         'rows':payload.get('count') if isinstance(payload,dict) else None,'error':error,
         'checks':checks,'passed':status==200 and all(checks.values())}
    report['requests'].append(row);last[name]=payload
    (OUT/'query-observations.json').write_text(json.dumps(report,indent=2),encoding='utf-8')
    print(json.dumps(row),flush=True)
    return payload

def main():
    report['started_at']=dt.datetime.now(dt.timezone.utc).isoformat()
    report['dataset']=ch("SELECT count() AS rows,countIf(parse_status='INVALID') AS invalid FROM oht.logs FINAL SETTINGS max_execution_time=120")[0]
    sample=ch("SELECT device_id,source,offset,toUnixTimestamp64Milli(event_time) AS event_ms,data_json,hex(SHA256(raw)) AS digest FROM oht.logs FINAL WHERE parse_status='VALID' LIMIT 1")[0]
    start=(int(sample['event_ms'])//60000)*60000
    minute={'from':iso(start),'to':iso(start+60000),'limit':50}
    hour={'from':iso(start),'to':iso(start+3600000),'limit':50}
    device=sample['device_id'];data=json.loads(sample['data_json'])
    leaves=list(strings(data));tokens=[m.group() for s in leaves for m in re.finditer(r'[A-Za-z_][A-Za-z0-9_]{2,31}',s)]
    token=tokens[0] if tokens else None
    PRIVATE.mkdir(parents=True,exist_ok=True)
    (PRIVATE/'query-parameters.json').write_text(json.dumps({'minute':minute,'hour':hour,'sample':sample,'token':token}),encoding='utf-8')
    for label,params in [('list_device_1min',{**minute,'deviceId':device}),('list_all_1min',minute),('list_device_1hour',{**hour,'deviceId':device})]:
        for i in range(2):
            p=call(label+('_first' if i==0 else '_repeat'),params=params)
            if not report['requests'][-1]['passed']:break
    page=call('timeline_all_1hour','/search',hour)
    if page.get('nextCursor'):
        seen={ident(i) for i in page['items']}
        call('timeline_cursor_page2','/search',{**hour,'cursor':page['nextCursor']},
             check=lambda p:{'disjoint_pages':not seen.intersection({ident(i) for i in p.get('items',[])})})
    call('timeline_device_1hour','/search',{**hour,'deviceIds':[device]})
    bounds={k:v for k,v in hour.items() if k!='limit'}
    baseline=ch(f"SELECT count() AS n FROM oht.logs FINAL WHERE event_time>=fromUnixTimestamp64Milli({start}) AND event_time<fromUnixTimestamp64Milli({start+3600000})")[0]
    call('summary_all_1hour','/summary',bounds,check=lambda p:{'count_matches_db':p['total']==int(baseline['n']),
         'status_sum':sum(p['byParseStatus'].values())==p['total'],'noise_sum':sum(p['byNoiseClass'].values())==p['total']})
    call('noise_device_1hour','/noise',{**bounds,'deviceId':device},check=lambda p:{'hidden_within_total':0<=p['hidden']<=p['total']})
    call('context_anchor','/context',{'deviceId':device,'source':sample['source'],'offset':sample['offset'],'before':5,'after':5},
         check=lambda p:{'anchor_raw_matches_db':hashlib.sha256(p['anchor']['raw'].encode()).hexdigest().upper()==sample['digest']})
    if token:
        call('content_tokens_all_1hour','/search',body={**hour,'text':token,'textMode':'tokens'},
             check=lambda p:{'token_matches':all(token in set(re.findall(r'\w+',' '.join(strings(i.get('dataJson',{}))))) for i in p['items'])})
        call('content_contains_device_1hour','/search',body={**hour,'deviceIds':[device],'text':token,'textMode':'contains'},
             check=lambda p:{'contains_matches':all(token in ' '.join(strings(i.get('dataJson',{}))) for i in p['items'])})
    allowed=['seq','core_heat','carrier_id','carrier','port_id','node','code','result','mth','message','err','reason','phase','radio_db']
    field=next((k for k in allowed if isinstance(data.get(k),(str,int,float,bool))),None)
    if field:
        call('json_field_device_1hour','/search',body={**hour,'deviceIds':[device],'dataConditions':[{'path':field,'op':'eq','value':data[field]}]},
             check=lambda p:{'field_matches':all(i.get('dataJson',{}).get(field)==data[field] for i in p['items'])})
    report['finished_at']=dt.datetime.now(dt.timezone.utc).isoformat()
    report['all_observed_api_checks_passed']=all(r['passed'] for r in report['requests'])
    (OUT/'query-observations.json').write_text(json.dumps(report,indent=2),encoding='utf-8')
    print(json.dumps({'query_observation_finished':True,'requests':len(report['requests']),
                      'api_checks_passed':report['all_observed_api_checks_passed'],'dataset_integrity_passed':False}),flush=True)

if __name__=='__main__':main()
