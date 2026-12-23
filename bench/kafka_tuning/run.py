"""Isolated, resumable Kafka/store 7x6 matrix using unique synthetic input."""
from pathlib import Path
import http.client as httpclient
import argparse,base64,concurrent.futures,datetime,gzip,http.client,json,math,os,random,re,statistics,subprocess,sys,threading,time,urllib.request,urllib.error
from paths import ROOT, OUT
OUT.mkdir(parents=True, exist_ok=True)
from helpers import build_payload, parse, select, percentile
PROJECT='oht-kafka-tune-1102'; API='http://127.0.0.1:18981'; INGEST='http://127.0.0.1:18980'; CH='http://127.0.0.1:18923'
AUTH='Basic '+base64.b64encode(b'oht:oht_local_dev').decode()
ROWS=1_200_000; DEVICES=1000; LINES=1200
def save(p,x):p.write_text(json.dumps(x,ensure_ascii=False,indent=2),encoding='utf-8')
def cmd(a,timeout=180):
 p=subprocess.run(a,cwd=ROOT,capture_output=True,text=True,encoding='utf-8',errors='replace',timeout=timeout)
 if p.returncode:raise RuntimeError(' '.join(a[:6])+'\n'+p.stdout[-2000:]+'\n'+p.stderr[-3000:])
 return p.stdout.strip()
def docker(*a,timeout=180):return cmd(['docker',*a],timeout)
def compose(*a,timeout=180):return docker('compose','-p',PROJECT,'-f',str(OUT/'compose.json'),*a,timeout=timeout)
def http(url,body=None,headers=None,timeout=30):
 req=urllib.request.Request(url,data=body,headers=headers or {})
 try:
  with urllib.request.urlopen(req,timeout=timeout) as r:return r.read()
 except urllib.error.HTTPError as e:
  if '/actuator/health' in url:return e.read()
  raise RuntimeError(str(e)+' '+e.read().decode(errors='replace')[:1500]) from None
def health():return json.loads(http(API+'/actuator/health'))
def prom():return http(API+'/actuator/prometheus').decode()
def sql(q):
 raw=http(CH+'/?default_format=JSONEachRow&output_format_json_quote_64bit_integers=0',q.encode(),{'Authorization':AUTH},timeout=90)
 return [json.loads(l) for l in raw.splitlines() if l.strip()]
def wait(f,timeout=150):
 end=time.monotonic()+timeout;err=None
 while time.monotonic()<end:
  try:
   v=f()
   if v:return v
  except Exception as e:err=e
  time.sleep(.5)
 raise TimeoutError('wait expired '+str(err))
def mount(src,target):return {'type':'bind','source':str(src),'target':target,'read_only':True}
def configuration():
 base=json.loads((OUT/'compose.json').read_text()) if (OUT/'compose.json').exists() else None
 if base:return base
 (OUT/'ch-log').mkdir(exist_ok=True)
 (OUT/'ch-config.xml').write_text('<clickhouse><max_server_memory_usage>5368709120</max_server_memory_usage><merges_mutations_memory_usage_soft_limit>1073741824</merges_mutations_memory_usage_soft_limit><query_log><flush_interval_milliseconds>1000</flush_interval_milliseconds></query_log></clickhouse>')
 kafka={'image':'apache/kafka:4.3.1','mem_limit':'1536m','volumes':['kafka-data:/var/lib/kafka/data'],'environment':{
 'CLUSTER_ID':'a2Fma2EtdHVuZS0xMTAy','KAFKA_NODE_ID':'1','KAFKA_PROCESS_ROLES':'broker,controller','KAFKA_CONTROLLER_QUORUM_VOTERS':'1@kafka:9093',
 'KAFKA_CONTROLLER_LISTENER_NAMES':'CONTROLLER','KAFKA_LISTENERS':'INTERNAL://:9092,CONTROLLER://:9093','KAFKA_ADVERTISED_LISTENERS':'INTERNAL://kafka:9092',
 'KAFKA_LISTENER_SECURITY_PROTOCOL_MAP':'INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT','KAFKA_INTER_BROKER_LISTENER_NAME':'INTERNAL',
 'KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR':'1','KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR':'1','KAFKA_TRANSACTION_STATE_LOG_MIN_ISR':'1',
 'KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS':'0','KAFKA_AUTO_CREATE_TOPICS_ENABLE':'false','KAFKA_LOG_DIRS':'/var/lib/kafka/data','KAFKA_HEAP_OPTS':'-Xms512m -Xmx1g',
 'JMX_PORT':'9999','JMX_HOSTNAME':'kafka','KAFKA_JMX_OPTS':'-Dcom.sun.management.jmxremote=true -Dcom.sun.management.jmxremote.authenticate=false -Dcom.sun.management.jmxremote.ssl=false -Djava.rmi.server.hostname=kafka'},
 'healthcheck':{'test':['CMD-SHELL','JMX_PORT= KAFKA_JMX_OPTS= /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 >/dev/null 2>&1'],'interval':'5s','timeout':'10s','retries':30}}
 ch={'image':'clickhouse/clickhouse-server:26.10.3.7','mem_limit':'6g','environment':{'CLICKHOUSE_USER':'oht','CLICKHOUSE_PASSWORD':'oht_local_dev','CLICKHOUSE_DB':'oht'},
 'ports':['127.0.0.1:18923:8123'],'volumes':['clickhouse-data:/var/lib/clickhouse',mount(ROOT/'infra/clickhouse/init','/docker-entrypoint-initdb.d'),
 mount(ROOT/'infra/clickhouse/config.d/logging.xml','/etc/clickhouse-server/config.d/zz-log.xml'),
 mount(ROOT/'infra/dist/clickhouse/users.d/zz-oht-dist-network-compression.xml','/etc/clickhouse-server/users.d/zz-network.xml'),mount(OUT/'ch-config.xml','/etc/clickhouse-server/config.d/zz-bench.xml'),
 {'type':'bind','source':str(OUT/'ch-log'),'target':'/var/log/clickhouse-server'}],
 'healthcheck':{'test':['CMD-SHELL','wget -q -O - http://localhost:8123/ping | grep -q Ok'],'interval':'3s','timeout':'5s','retries':40}}
 env={'SPRING_KAFKA_BOOTSTRAP_SERVERS':'kafka:9092','OHT_INGEST_SOURCE_ROOT':'/logs',
 'JAVA_TOOL_OPTIONS':'-Xms768m -Xmx768m -XX:+UseG1GC','OHT_PIPELINE_TOPIC':'oht.tune.matrix.v1','OHT_PIPELINE_PARTITIONS':'24',
 'SPRING_PROFILES_ACTIVE':'ingest','OHT_INGEST_MAX_CONCURRENT_REQUESTS':'64','OHT_INGEST_MAX_IN_FLIGHT_BYTES':'67108864'}
 ingest={'image':'oht-kafka-tune-1102:local','environment':env,'mem_limit':'1280m','ports':['127.0.0.1:18980:8080']}
 store={'image':'oht-kafka-tune-1102:local','mem_limit':'2g','ports':['127.0.0.1:18981:8080'],'environment':{**env,'SPRING_PROFILES_ACTIVE':'store',
 'JAVA_TOOL_OPTIONS':'-Xms1536m -Xmx1536m -XX:+UseG1GC','OHT_PIPELINE_AUTO_STARTUP':'false','OHT_PIPELINE_MONITOR_INTERVAL':'1s',
 'OHT_STORE_CLICKHOUSE_URL':'http://clickhouse:8123','OHT_STORE_CLICKHOUSE_USER':'oht','OHT_STORE_CLICKHOUSE_PASSWORD':'oht_local_dev',
 'OHT_PIPELINE_CONCURRENCY':'1','SPRING_KAFKA_CONSUMER_MAX_POLL_RECORDS':'500'}}
 base={'name':PROJECT,'services':{'kafka':kafka,'clickhouse':ch,'ingest':ingest,'store':store},'volumes':{'kafka-data':{},'clickhouse-data':{}}}
 save(OUT/'compose.json',base);return base
def offset_counts():
 t=docker('exec','-e','JMX_PORT=','-e','KAFKA_JMX_OPTS=',PROJECT+'-kafka-1','/opt/kafka/bin/kafka-get-offsets.sh','--bootstrap-server','localhost:9092','--topic','oht.tune.matrix.v1')
 return {l.split(':')[1]:int(l.rsplit(':',1)[1]) for l in t.splitlines() if l.startswith('oht.tune.matrix.v1:')}
def seed():
 configuration();compose('up','-d','--wait','kafka','clickhouse',timeout=180)
 if (OUT/'seed.json').exists():
  assert sum(offset_counts().values())==ROWS;print('SEED_REUSED',flush=True);return
 compose('up','-d','ingest');wait(lambda:json.loads(http(INGEST+'/actuator/health/readiness'))['status']=='UP')
 if sum(offset_counts().values())!=0:raise RuntimeError('non-empty seed topic requires explicit resume, refusing duplicate seed')
 def send(w):
  raw,body=build_payload('matrix-unique',w,LINES,110,24)
  rows=[json.loads(l) for l in raw.splitlines()]
  conn=httpclient.HTTPConnection('127.0.0.1',18980,timeout=60)
  conn.request('POST','/api/v1/logs',body,{'Content-Type':'application/x-ndjson','Content-Encoding':'gzip'})
  r=conn.getresponse();data=r.read();conn.close()
  if r.status!=200 or json.loads(data).get('accepted')!=LINES:raise RuntimeError('seed HTTP failure '+str(r.status)+' '+data.decode()[:1000])
  return {'rows':LINES,'raw_bytes':sum(len(x['raw'].encode()) for x in rows),'offset_sum':sum(x['offset'] for x in rows)}
 total={'rows':0,'raw_bytes':0,'offset_sum':0,'devices':DEVICES,'lines_per_device':LINES,'synthetic':True}
 t=time.monotonic()
 with concurrent.futures.ThreadPoolExecutor(max_workers=16) as ex:
  for i,r in enumerate(ex.map(send,range(DEVICES))):
   for k,v in r.items():total[k]+=v
   if i%100==99:print('SEED',i+1,flush=True)
 total['seconds']=time.monotonic()-t;total['partition_offsets']=offset_counts()
 if sum(total['partition_offsets'].values())!=ROWS:raise RuntimeError('seed offsets do not match')
 save(OUT/'seed.json',total);compose('stop','ingest');print('SEED_COMPLETE',json.dumps(total),flush=True)
def stats_loop(stop,out):
 while not stop.is_set():
  try:
   values=docker('stats','--no-stream','--format','{{json .}}',timeout=20)
   out.append({'at':time.time(),'containers':[json.loads(l) for l in values.splitlines()]})
  except Exception as e:out.append({'error':str(e)})
  stop.wait(3)
def trim_rate(samples):
 usable=[s for s in samples if ROWS*.1<=s['stored']<=ROWS*.9]
 if len(usable)<3:return None
 return (usable[-1]['stored']-usable[0]['stored'])/(usable[-1]['elapsed']-usable[0]['elapsed'])
def run_case(c,b,label=None,heap=1536,insert_cap=None,topic=None,live=False,java_extra="",image=None,insert_format="JSON_EACH_ROW"):
 label=label or f'c{c:02d}-b{b:04d}';case=OUT/'results'/label;case.mkdir(parents=True,exist_ok=True)
 if (case/'summary.json').exists():return json.loads((case/'summary.json').read_text())
 base=configuration();db='tune_'+re.sub('[^a-z0-9]','_',label)+'_'+str(int(time.time()))[-7:]
 sql('CREATE DATABASE '+db)
 for table in ['logs_v2','log_failures']:sql(f'CREATE TABLE {db}.{table} AS oht.{table}')
 env=base['services']['store']['environment'];env.update(OHT_PIPELINE_CONCURRENCY=str(c),SPRING_KAFKA_CONSUMER_MAX_POLL_RECORDS=str(b),
 SPRING_KAFKA_CONSUMER_GROUP_ID='tune-'+label+'-'+str(int(time.time())),OHT_STORE_CLICKHOUSE_DATABASE=db,
 JAVA_TOOL_OPTIONS=f'-Xms{heap}m -Xmx{heap}m -XX:+UseG1GC'+java_extra,OHT_PIPELINE_TOPIC=topic or 'oht.tune.matrix.v1',OHT_STORE_CLICKHOUSE_INSERT_FORMAT=insert_format)
 env.pop('OHT_STORE_CLICKHOUSE_INSERT_CONCURRENCY',None)
 if insert_cap:env['OHT_STORE_CLICKHOUSE_INSERT_CONCURRENCY']=str(insert_cap)
 base['services']['store']['image']=image or 'oht-kafka-tune-1102:local'
 base['services']['store']['mem_limit']=str(heap+512)+'m';save(OUT/'compose.json',base)
 meta={'label':label,'concurrency':c,'batch':b,'database':db,'heap_mib':heap,'insert_cap':insert_cap,'started_at':datetime.datetime.now(datetime.timezone.utc).isoformat(),'env':env.copy(),'image':base['services']['store']['image'],'expected_rows':ROWS,'live':live}
 save(case/'configuration.json',meta)
 print('CASE_START',label,flush=True)
 stop=threading.Event();stats=[];samples=[];error=None;started=None
 try:
  compose('up','-d','--no-deps','--force-recreate','store')
  wait(lambda:health().get('components',{}).get('pipeline',{}).get('status')=='UP')
  h=health();assert h['components']['pipeline']['details']['concurrency']==c
  before=prom();(case/'before.prom').write_text(before,encoding='utf-8')
  try:save(case/'broker-before.json',json.loads(http(API+'/bench/broker',timeout=15)))
  except Exception as e:save(case/'broker-error.json',{'error':str(e)})
  thread=threading.Thread(target=stats_loop,args=(stop,stats),daemon=True);thread.start()
  started=time.monotonic();http(API+'/bench/start',b'')
  while time.monotonic()-started<600:
   tick=time.monotonic();h=health();p=h['components']['pipeline']['details'];q=h['components'].get('queue',{}).get('details',{})
   text=prom();m=parse(text)
   row={'elapsed':time.monotonic()-started,'stored':p.get('recordsStored',0),'lag':q.get('lag'),'consumers':q.get('consumers'),
    'assigned':len(p.get('assignedPartitions',[])),'failing':p.get('failingPartitions',[]),'quarantined':p.get('recordsQuarantined',0),
    'retention_lost':q.get('retentionLostRecords',0),'batch_count':select(m,'oht_store_batch_rows_count'),
    'batch_rows':select(m,'oht_store_batch_rows_sum'),'insert_seconds':select(m,'oht_store_insert_seconds_sum',result='ok'),
    'insert_failures':select(m,'oht_store_insert_seconds_count',result='failed'),'gc_seconds':select(m,'jvm_gc_pause_seconds_sum'),
    'heap_bytes':select(m,'jvm_memory_used_bytes',area='heap'),'cpu':select(m,'process_cpu_usage'),
    'rebalance_total':select(m,'kafka_consumer_coordinator_rebalance_total'),
    'commit_latency_ms_max':max([v for n,l,v in m if n=='kafka_consumer_coordinator_commit_latency_avg'] or [0]),
    'partition_lag':{str(x['partition']):x['lag'] for x in q.get('partitionStates',[])}}
   if len(samples)%5==0:
    row['db']=sql(f"SELECT (SELECT count() FROM system.parts WHERE active AND database='{db}' AND table='logs_v2') AS parts,(SELECT count() FROM system.merges WHERE database='{db}') AS merges,(SELECT value FROM system.asynchronous_metrics WHERE metric='MemoryResident') AS memory")
   samples.append(row)
   with (case/'samples.jsonl').open('a',encoding='utf-8') as f:f.write(json.dumps(row)+'\n')
   if row['quarantined'] or row['retention_lost']:raise RuntimeError('data integrity invariant failed')
   if len(samples)%10==0:print('PROGRESS',label,row['stored'],row['lag'],round(row['elapsed'],1),flush=True)
   if not live and row['stored']>=ROWS and q.get('lag')==0 and len(q.get('consumers',[]))==c and row['assigned']==24:
    elapsed=time.monotonic()-started;break
   time.sleep(max(0,.75-(time.monotonic()-tick)))
  else:raise TimeoutError('drain did not complete within 600 seconds')
  (case/'after.prom').write_text(prom(),encoding='utf-8')
  try:save(case/'broker-after.json',json.loads(http(API+'/bench/broker',timeout=15)))
  except Exception:pass
  http(API+'/bench/stop',b'')
  verify=sql(f'SELECT count() AS rows,uniqExact(tuple(device_id,source,offset)) AS identities,sum(raw_bytes) AS raw_bytes,sum(offset) AS offset_sum FROM {db}.logs_v2 FINAL')[0]
  verify['failure_rows']=sql(f'SELECT count() AS n FROM {db}.log_failures FINAL')[0]['n']
  verify['device_counts']=sql(f'SELECT min(n) AS min_rows,max(n) AS max_rows,count() AS devices FROM (SELECT device_id,count() AS n FROM {db}.logs_v2 FINAL GROUP BY device_id)')[0]
  seed_meta=json.loads((OUT/'seed.json').read_text());passed=all(verify[k]==seed_meta[k] for k in ['rows','raw_bytes','offset_sum']) and verify['identities']==ROWS and verify['failure_rows']==0 and verify['device_counts']=={'min_rows':LINES,'max_rows':LINES,'devices':DEVICES}
  if not passed:raise RuntimeError('DB identity/raw-length/offset verification failed '+str(verify))
  save(case/'verification.json',verify)
  sql('SYSTEM FLUSH LOGS')
  qstats=sql(f"SELECT count() AS queries,sum(written_rows) AS written_rows,avg(query_duration_ms) AS mean_ms,quantileExact(.95)(query_duration_ms) AS p95_ms,max(query_duration_ms) AS max_ms,max(memory_usage) AS max_memory FROM system.query_log WHERE type='QueryFinish' AND query_kind='Insert' AND has(databases,'{db}') AND startsWith(query_id,'oht-store-')")
  save(case/'query-stats.json',qstats)
  last=samples[-1];summary={**{k:meta[k] for k in ['label','concurrency','batch','heap_mib','insert_cap','database']},'passed':True,'drain_seconds':elapsed,'records_per_s':ROWS/elapsed,'central_records_per_s':trim_rate(samples),
  'insert_mean_ms':last['insert_seconds']/last['batch_count']*1000,'mean_batch_rows':last['batch_rows']/last['batch_count'],
  'insert_failures':last['insert_failures'],'gc_seconds':last['gc_seconds'],'heap_peak_bytes':max(x['heap_bytes'] for x in samples),
  'cpu_peak':max(x['cpu'] for x in samples),'rebalance_total':last['rebalance_total'],'db_query_stats':qstats,'sample_count':len(samples),'verified':verify}
  save(case/'summary.json',summary);print('CASE_DONE',json.dumps({k:v for k,v in summary.items() if k not in ['verified','db_query_stats']}),flush=True)
  wait(lambda:sql(f"SELECT count() AS n FROM system.merges WHERE database='{db}'")[0]['n']==0,timeout=90)
  return summary
 except Exception as e:
  save(case/'error.json',{'type':type(e).__name__,'error':str(e),'elapsed':time.monotonic()-started if started else None});print('CASE_ERROR',label,str(e),flush=True)
  return {'label':label,'concurrency':c,'batch':b,'passed':False,'error':str(e)}
 finally:
  stop.set()
  if 'thread' in locals():thread.join(timeout=25)
  save(case/'container-stats.json',stats)
  try:(case/'service.log').write_text(docker('logs',PROJECT+'-store-1'),encoding='utf-8')
  except Exception:pass
  compose('stop','store')
def matrix():
 configuration();compose('up','-d','--wait','kafka','clickhouse');compose('stop','ingest')
 cases=[(c,b) for c in [1,2,4,6,8,12,24] for b in [500,100,2000,3000,4000,5000]]
 cases.remove((1,500));random.Random(1102).shuffle(cases);cases=[(1,500)]+cases
 save(OUT/'order.json',cases);results=[]
 try:
  for c,b in cases:
   results.append(run_case(c,b));save(OUT/'matrix.json',results)
 finally:compose('stop')
def main():
 ap=argparse.ArgumentParser();ap.add_argument('action',choices=['seed','matrix','case']);ap.add_argument('--concurrency',type=int,default=1);ap.add_argument('--batch',type=int,default=500);ap.add_argument('--label');ap.add_argument('--heap',type=int,default=1536);ap.add_argument('--insert-cap',type=int);args=ap.parse_args()
 if args.action=='seed':seed()
 elif args.action=='matrix':matrix()
 else:
  configuration();compose('up','-d','--wait','kafka','clickhouse');run_case(args.concurrency,args.batch,args.label,args.heap,args.insert_cap)
if __name__=='__main__':main()
