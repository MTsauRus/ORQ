"""Read-only content-search benchmark; private search terms stay under data/.

Uses the running local API contract. No service configuration, data or cache is changed.
"""
from __future__ import annotations
import argparse
import base64
import collections
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import random
import re
import statistics
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parents[2]
ALLOWED = {'seq','core_heat','carrier_id','carrier','port_id','node','code','result','mth','message','err','reason','phase','radio_db'}
API = 'http://127.0.0.1:19080'
CH = 'http://127.0.0.1:19423'


def http(url, data=None, headers=None, timeout=120):
    req = urllib.request.Request(url, data=data, headers=headers or {})
    try:
        response = urllib.request.urlopen(req, timeout=timeout)
    except urllib.error.HTTPError as exc:
        response = exc
    with response:
        body = response.read(16 * 1024 * 1024 + 1)
        if len(body) > 16 * 1024 * 1024:
            raise ValueError('response exceeds benchmark limit')
        return response.status, body


def ch(sql, params=None):
    query = {'query_id':'searchbench-diag-' + uuid.uuid4().hex, **(params or {})}
    auth = base64.b64encode((os.getenv('OHT_BENCH_CH_USER','oht') + ':' + os.getenv('OHT_BENCH_CH_PASSWORD','oht_local_dev')).encode()).decode()
    status, body = http(CH + '?' + urllib.parse.urlencode(query), (sql+' FORMAT JSONEachRow').encode(), {'Authorization':'Basic '+auth})
    if status != 200:
        match = re.search(rb'Code:\s*(\d+)',body)
        raise RuntimeError('ClickHouse HTTP %s code %s' % (status,match.group(1).decode() if match else 'unknown'))
    return [json.loads(line) for line in body.splitlines() if line.strip()]


def iso(ms):
    return dt.datetime.fromtimestamp(ms/1000,dt.timezone.utc).isoformat(timespec='milliseconds').replace('+00:00','Z')


def millis(s):
    return int(dt.datetime.fromisoformat(s.replace('Z','+00:00')).timestamp()*1000)


def strings(value):
    if isinstance(value,str):
        yield value
    elif isinstance(value,dict):
        for v in value.values():
            yield from strings(v)
    elif isinstance(value,list):
        for v in value:
            yield from strings(v)


def tokens(text):
    return set(re.findall(r'\w+',text))


def identity(item):
    return item['deviceId'],item['source'],item['offset']


def write(path,data):
    path.write_text(json.dumps(data,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')


def discover(private):
    stats = ch("""SELECT count() AS rows,countIf(parse_status='INVALID') AS invalid,
      uniqExact(device_id) AS devices,uniqExact(source) AS files,
      minIf(toUnixTimestamp64Milli(event_time),parse_status='VALID') AS min_ms,
      maxIf(toUnixTimestamp64Milli(event_time),parse_status='VALID') AS max_ms
      FROM oht.logs FINAL SETTINGS max_threads=4,max_memory_usage=1073741824,max_execution_time=120""")[0]
    devices = ch("SELECT device_id,count() AS rows FROM oht.logs FINAL GROUP BY device_id ORDER BY rows DESC SETTINGS max_threads=4,max_memory_usage=1073741824,max_execution_time=120")
    samples=[]
    for device in devices[:4]:
        rows=ch("""SELECT device_id,log_type,level,toUnixTimestamp64Milli(event_time) AS event_ms,data_json
          FROM oht.logs FINAL WHERE device_id={device:String} AND parse_status='VALID'
          LIMIT 150 BY log_type SETTINGS max_threads=2,max_execution_time=30""",{'param_device':device['device_id']})
        for row in rows:
            try: row['data']=json.loads(row.pop('data_json'))
            except ValueError: continue
            row['values']=list(strings(row['data']))
            row['tokens']=sorted(set(t for v in row['values'] for t in tokens(v) if 3<=len(t)<=32 and re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*',t)))
            if row['tokens']: samples.append(row)
    if not samples: raise RuntimeError('No representative string values found')
    freq=collections.Counter(t for row in samples for t in row['tokens'])
    common=freq.most_common(1)[0][0]
    anchor=next(row for row in samples if common in row['tokens'])
    rare=min(freq,key=lambda t:(freq[t],-len(t)))
    rare_row=next(row for row in samples if rare in row['tokens'])
    multi=next((row for row in samples if len(row['tokens'])>=2),anchor)
    private_data={'dataset':stats,'devices':devices,'samples':samples,'common':common,'rare':rare,'anchor':anchor,'rare_anchor':rare_row,'multi_anchor':multi}
    write(private/'selection.json',private_data)
    return private_data


def cases_for(selection):
    anchor=selection['anchor']; device=anchor['device_id']; common=selection['common']
    devices=[device]+[r['device_id'] for r in selection['devices'] if r['device_id']!=device][:3]
    missing='BENCH_NO_MATCH_'+uuid.uuid4().hex.upper()
    cases=[]
    def make(name,group,body,hit=True,expected_status=200,zero=False,scope=None,period=None,cursor_parent=None):
        cases.append({'name':name,'group':group,'body':body,'expect_hit':hit,'expected_status':expected_status,'expect_zero':zero,
                      'scope':scope or ('all' if not body.get('deviceIds') else 'device_'+str(len(body['deviceIds']))),
                      'window_seconds':period or (millis(body['to'])-millis(body['from']))//1000,'cursor_parent':cursor_parent})
    def body(row,seconds,scope='all',**extra):
        start=int(row['event_ms'])//60000*60000
        if seconds>=86400:
            start=int(selection['dataset']['min_ms'])//60000*60000
        out={'from':iso(start),'to':iso(start+seconds*1000),'limit':50}
        if scope=='device': out['deviceIds']=[row['device_id']]
        if scope=='multi': out['deviceIds']=devices
        out.update(extra)
        return out
    for scope in ['all','device']:
        for label,secs in [('1min',60),('10min',600),('1hour',3600),('24hour',86400),('7day',604800)]:
            make(f'tokens_common_{scope}_{label}','tokens',body(anchor,secs,scope,text=common,textMode='tokens'))
    for label,secs in [('1min',60),('1hour',3600),('24hour',86400)]:
        make(f'tokens_common_multi_{label}','tokens',body(anchor,secs,'multi',text=common,textMode='tokens'))
    for scope in ['all','device']:
        make(f'tokens_rare_{scope}_1hour','tokens',body(selection['rare_anchor'],3600,scope,text=selection['rare'],textMode='tokens'))
        make(f'tokens_multiword_{scope}_1hour','tokens',body(selection['multi_anchor'],3600,scope,text=' '.join(selection['multi_anchor']['tokens'][:2]),textMode='tokens'))
        make(f'tokens_missing_{scope}_1hour','tokens',body(anchor,3600,scope,text=missing,textMode='tokens'),False,zero=True)
    for label,secs in [('1min',60),('10min',600),('1hour',3600),('24hour',86400)]:
        make(f'contains_common_device_{label}','contains',body(anchor,secs,'device',text=common,textMode='contains'))
    make('contains_common_multi_1hour','contains',body(anchor,3600,'multi',text=common,textMode='contains'))
    make('contains_substring_device_1hour','contains',body(anchor,3600,'device',text=common[1:-1] or common[:2],textMode='contains'))
    make('contains_missing_device_1hour','contains',body(anchor,3600,'device',text=missing,textMode='contains'),False,zero=True)
    phrase_row=next((r for r in selection['samples'] if any(' ' in v and 4<len(v)<=256 for v in r['values'])),None)
    if phrase_row:
        phrase=next(v for v in phrase_row['values'] if ' ' in v and 4<len(v)<=256)
        make('contains_phrase_device_1hour','contains',body(phrase_row,3600,'device',text=phrase,textMode='contains'))
    for scope in ['all','device']:
        make(f'tokens_logtype_{scope}_1hour','filters',body(anchor,3600,scope,text=common,logTypes=[anchor['log_type']]))
        make(f'tokens_level_{scope}_1hour','filters',body(anchor,3600,scope,text=common,levels=[anchor['level']]))
    error_row=next((r for r in selection['samples'] if r['level'] in ['ERROR','FATAL'] or r['data'].get('result')=='fail'),anchor)
    for scope in ['all','device']:
        make(f'tokens_errors_{scope}_1hour','filters',body(error_row,3600,scope,text=error_row['tokens'][0],onlyErrors=True),error_row is not anchor or anchor['level'] in ['ERROR','FATAL'] or anchor['data'].get('result')=='fail')
    field_cases=[]
    for label,kind in [('string',str),('number',(int,float)),('boolean',bool)]:
        found=next(((r,k,v) for r in selection['samples'] for k,v in r['data'].items()
                    if k in ALLOWED and isinstance(v,kind) and not (label=='number' and isinstance(v,bool)) and (not isinstance(v,str) or len(v)<=256)),None)
        if found:
            row,key,value=found
            for scope in ['all','device']:
                cond=[{'path':key,'op':'eq','value':value}]
                make(f'field_{label}_eq_{scope}_1hour','json_fields',body(row,3600,scope,dataConditions=cond))
                if label=='string': make(f'text_and_field_{scope}_1hour','filters',body(row,3600,scope,text=row['tokens'][0],dataConditions=cond))
            if label=='number':
                make('field_number_range_device_1hour','json_fields',body(row,3600,'device',dataConditions=[{'path':key,'op':'gte','value':value},{'path':key,'op':'lte','value':value+10}]))
            field_cases.append(label)
    for limit in [1,100,500]:
        make(f'tokens_limit_{limit}_device_1hour','page_size',body(anchor,3600,'device',text=common,limit=limit))
    parent='tokens_common_device_1hour'
    for page in [2,3]:
        name=f'tokens_cursor_page{page}_device_1hour'
        make(name,'cursor',body(anchor,3600,'device',text=common,textMode='tokens'),cursor_parent=parent)
        parent=name
    for scope in ['all','device']:
        for label,secs in [('1min',60),('1hour',3600)]:
            make(f'without_content_{scope}_{label}','baseline',body(anchor,secs,scope))
    make('contains_all_rejected','contract',body(anchor,3600,'all',text=common,textMode='contains'),False,400)
    make('contains_over_24hour_rejected','contract',body(anchor,86460,'device',text=common,textMode='contains'),False,400)
    make('over_7day_rejected','contract',body(anchor,604860,'device',text=common),False,400)
    return cases,field_cases


def check_response(case,body,payload,previous):
    items=payload.get('items',[]); checks={}
    checks['count_and_limit']=payload.get('count')==len(items) and len(items)<=body['limit']
    checks['unique_identity']=len({identity(i) for i in items})==len(items)
    checks['nonempty_expected']=not case['expect_hit'] or bool(items)
    checks['empty_expected']=not case['expect_zero'] or not items
    checks['within_time']=all(millis(body['from'])<=millis(i['eventTime'])<millis(body['to']) for i in items)
    checks['devices']=all(not body.get('deviceIds') or i['deviceId'] in body['deviceIds'] for i in items)
    checks['logtypes']=all(not body.get('logTypes') or i['logType'] in body['logTypes'] for i in items)
    checks['levels']=all(not body.get('levels') or i['level'] in body['levels'] for i in items)
    checks['only_errors']=all(not body.get('onlyErrors') or i['level'] in ['ERROR','FATAL'] or (i.get('dataJson') or {}).get('result')=='fail' for i in items)
    keys=[(millis(i['eventTime']),i['deviceId'],i['source'],i['offset']) for i in items]
    checks['descending_order']=keys==sorted(keys,reverse=True)
    checks['json_objects']=all(i.get('dataJson') is None or isinstance(i['dataJson'],dict) for i in items)
    if body.get('text'):
        content=[' '.join(strings(i.get('dataJson'))) for i in items]
        if body.get('textMode','tokens')=='contains': checks['content_matches']=all(body['text'] in v for v in content)
        else: checks['content_matches']=all(tokens(body['text'])<=tokens(v) for v in content)
    for n,c in enumerate(body.get('dataConditions',[])):
        def match(item):
            actual=(item.get('dataJson') or {}).get(c['path']); expected=c['value']
            if actual is None: return False
            if isinstance(expected,bool): return type(actual) is bool and actual==expected
            if isinstance(expected,str): return isinstance(actual,str) and actual==expected
            if isinstance(actual,bool) or not isinstance(actual,(int,float)): return False
            return {'eq':lambda:actual==expected,'gte':lambda:actual>=expected,'lte':lambda:actual<=expected}[c['op']]()
        checks['field_'+str(n)]=all(match(i) for i in items)
    if previous:
        checks['page_disjoint']=not ({identity(i) for i in items}&previous['identities'])
        checks['cursor_descends']=not items or not previous['last_key'] or keys[0]<previous['last_key']
    return checks


def run_case(case,round_no,previous,private):
    body=dict(case['body'])
    if case['cursor_parent']:
        if not previous or not previous.get('cursor'):
            return {'case':case['name'],'round':round_no,'skipped':'parent had no usable cursor'},None
        body['cursor']=previous['cursor']
    start=time.time(); timer=time.perf_counter(); status=None; payload={}; error=None; raw=b''
    try:
        status,raw=http(API+'/api/v1/logs/search',json.dumps(body,ensure_ascii=False).encode(),{'Content-Type':'application/json'},timeout=75)
        payload=json.loads(raw)
    except (OSError,ValueError) as exc:
        error=type(exc).__name__
    end=time.time(); elapsed=time.perf_counter()-timer
    checks={}
    if status==200:
        try: checks=check_response(case,body,payload,previous)
        except (KeyError,TypeError,ValueError) as exc: checks={'response_validation':False};error=type(exc).__name__
    elif isinstance(payload.get('error'),str) and re.fullmatch('[A-Z_0-9]+',payload['error']): error=payload['error']
    passed=status==case['expected_status'] and all(checks.values())
    items=payload.get('items',[])
    ids=[identity(i) for i in items] if status==200 else []
    result={'case':case['name'],'round':round_no,'group':case['group'],'scope':case['scope'],'window_seconds':case['window_seconds'],
            'limit':body['limit'],'expected_status':case['expected_status'],'status':status,'seconds':round(elapsed,6),'rows':payload.get('count'),
            'bytes':len(raw),'has_next':bool(payload.get('nextCursor')),'error':error,'checks':checks,'passed':passed,
            'started_unix':start,'finished_unix':end,'identity_digest':hashlib.sha256(json.dumps(ids).encode()).hexdigest() if ids else None}
    # Request/response bodies may contain real log contents and remain in data/ only.
    write(private/(case['name']+'-'+str(round_no)+'.json'),{'request':body,'status':status,'response':payload})
    state={'cursor':payload.get('nextCursor'),'identities':set(ids),
           'last_key':(millis(items[-1]['eventTime']),*identity(items[-1])) if items else None}
    return result,state


def attach_db_stats(report):
    start=report['started_unix']-2;end=max((r.get('finished_unix',start) for r in report['requests']),default=start)+2
    logs=ch("""SELECT query_id,toUnixTimestamp64Micro(query_start_time_microseconds)/1000000.0 AS start,
      toUnixTimestamp64Micro(event_time_microseconds)/1000000.0 AS end,type,exception_code,
      query_duration_ms,read_rows,read_bytes,result_rows,result_bytes,memory_usage,
      ProfileEvents['OSCPUVirtualTimeMicroseconds'] AS cpu_us,
      ProfileEvents['OSReadBytes'] AS os_read_bytes,
      Settings['max_memory_usage'] AS memory_limit,Settings['max_threads'] AS threads,
      Settings['max_execution_time'] AS timeout
      FROM system.query_log WHERE query_start_time_microseconds >= fromUnixTimestamp64Micro({start:Int64})
       AND query_start_time_microseconds <= fromUnixTimestamp64Micro({end:Int64})
       AND type IN ('QueryFinish','ExceptionBeforeStart','ExceptionWhileProcessing')
       AND has(tables,'oht.logs') AND query_kind='Select'
       AND NOT startsWith(query_id,'searchbench-diag-')
       AND Settings['max_execution_time'] != ''
      ORDER BY query_start_time_microseconds""",{'param_start':str(int(start*1e6)),'param_end':str(int(end*1e6))})
    used=set()
    for row in report['requests']:
        if 'started_unix' not in row:continue
        matched=[q for q in logs if row['started_unix']-0.01<=q['start']<=row['finished_unix'] and q['end']<=row['finished_unix']+0.01 and q['query_id'] not in used]
        used.update(q['query_id'] for q in matched)
        row['db']={'attempts':len(matched),'error_codes':sorted(set(q['exception_code'] for q in matched if q['exception_code'])),
                   'seconds_sum':round(sum(q['query_duration_ms'] for q in matched)/1000,4),
                   'read_rows_sum':sum(q['read_rows'] for q in matched),'read_bytes_sum':sum(q['read_bytes'] for q in matched),
                   'peak_query_memory_bytes':max((q['memory_usage'] for q in matched),default=0),
                   'cpu_seconds_sum':round(sum(q['cpu_us'] for q in matched)/1e6,4),
                   'attempt_read_rows':[q['read_rows'] for q in matched],
                   'configured_memory_limits':sorted(set(q['memory_limit'] for q in matched)),
                   'configured_threads':sorted(set(q['threads'] for q in matched)),
                   'configured_timeouts':sorted(set(q['timeout'] for q in matched))}
    report['db_telemetry']={'query_log_records':len(logs),'matched_records':len(used),'correlation':'sequential API request start/end windows with 10ms boundary tolerance; health-count and diagnostic queries excluded; no SQL text exported'}


def summarize(report):
    grouped=collections.defaultdict(list)
    for row in report['requests']:grouped[row['case']].append(row)
    summary=[]
    for name,rows in grouped.items():
        valid=[r for r in rows if 'seconds' in r]
        normal=[r for r in valid if r['status']==200 and r['passed']]
        failed=[r for r in valid if r['status']!=r['expected_status'] or not r['passed']]
        first=rows[0]
        summary.append({'case':name,'group':first.get('group'),'scope':first.get('scope'),'window_seconds':first.get('window_seconds'),
             'executed':len(valid),'successful_200':len(normal),'failed':len(failed),'skipped':len(rows)-len(valid),
             'statuses':[r['status'] for r in valid],'rows':[r['rows'] for r in valid],
             'times_seconds':[r['seconds'] for r in valid],
             'success_median_seconds':round(statistics.median(r['seconds'] for r in normal),4) if normal else None,
             'success_min_seconds':min((r['seconds'] for r in normal),default=None),'success_max_seconds':max((r['seconds'] for r in normal),default=None),
             'failure_median_seconds':round(statistics.median(r['seconds'] for r in failed),4) if failed else None,
             'db_error_codes':sorted(set(c for r in rows for c in r.get('db',{}).get('error_codes',[]))),
             'peak_query_memory_bytes':max((r.get('db',{}).get('peak_query_memory_bytes',0) for r in rows),default=0),
             'read_rows_per_request':[r.get('db',{}).get('read_rows_sum') for r in valid]})
    report['summary']=summary


def main():
    parser=argparse.ArgumentParser();parser.add_argument('--repeats',type=int,default=3);parser.add_argument('--prepare-only',action='store_true');parser.add_argument('--selection',type=Path)
    args=parser.parse_args()
    tag=dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    private=ROOT/'data/scratch/BUF-307/search'/tag;private.mkdir(parents=True)
    out=ROOT/'bench/sim/results'/('buf307-content-search-'+tag+'.json');out.parent.mkdir(parents=True,exist_ok=True)
    selection=json.loads(args.selection.read_text(encoding='utf-8')) if args.selection else discover(private)
    if args.selection: write(private/'selection.json',selection)
    cases,field_types=cases_for(selection)
    write(private/'cases.json',cases)
    stats=selection['dataset']
    report={'run':tag,'target':'local Spring POST /api/v1/logs/search on existing 200M dataset','started_unix':time.time(),
            'dataset':{'rows':stats['rows'],'invalid':stats['invalid'],'devices':stats['devices'],'files':stats['files'],'event_span_seconds':(stats['max_ms']-stats['min_ms'])/1000},
            'integrity_passed':False,'repeats':args.repeats,'case_count':len(cases),'sample_rows':len(selection['samples']),'sampled_field_types':field_types,
            'requests':[],'limitations':['Known raw/offset integrity failure is preserved; checks compare API results to stored content.',
              'Sequential requests; no cache flush, no latency percentiles or concurrency-capacity claim.',
              'Common and rare mean frequency within a limited stored sample, not whole-dataset selectivity.',
              'Repeated source data; broad windows may contain the same rows. Successful page latency is not full export time.',
              'No server configuration or code changes. Corporate request/response contents retained under data/ only.']}
    write(out,report)
    print(json.dumps({'prepared':True,'report':str(out.relative_to(ROOT)),'private_selection':str((private/'selection.json').relative_to(ROOT)),'cases':len(cases),'dataset':report['dataset'],'sample_rows':len(selection['samples']),'field_types':field_types}),flush=True)
    if args.prepare_only:return
    for round_no in range(1,args.repeats+1):
        # Rotate independent groups across rounds while keeping each cursor chain ordered.
        normal=[c for c in cases if not c['cursor_parent']]
        random.Random(307+round_no).shuffle(normal)
        state={}
        for case in normal:
            result,st=run_case(case,round_no,None,private);report['requests'].append(result);state[case['name']]=st
            write(out,report)
            print(json.dumps({k:result.get(k) for k in ['case','round','status','seconds','rows','passed','error']}),flush=True)
            if result['status'] is None:raise RuntimeError('Transport error; stop to avoid overlapping unknown in-flight requests')
        for case in [c for c in cases if c['cursor_parent']]:
            result,st=run_case(case,round_no,state.get(case['cursor_parent']),private);report['requests'].append(result);state[case['name']]=st
            write(out,report)
            print(json.dumps({k:result.get(k) for k in ['case','round','status','seconds','rows','passed','skipped']}),flush=True)
    # Query-log flush is asynchronous; wait briefly instead of changing server state.
    time.sleep(10)
    attach_db_stats(report);summarize(report)
    report['finished_unix']=time.time();report['finished_at']=dt.datetime.now(dt.timezone.utc).isoformat()
    report['all_expected_outcomes_passed']=all(r.get('passed',False) for r in report['requests'])
    write(out,report)
    print(json.dumps({'finished':True,'report':str(out.relative_to(ROOT)),'requests':len(report['requests']),
                      'passed':sum(r.get('passed',False) for r in report['requests']),'db':report['db_telemetry']}),flush=True)


if __name__=='__main__':main()
