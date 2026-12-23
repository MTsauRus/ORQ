"""Unique synthetic steady input; preload gzip on disk before timed execution."""
from pathlib import Path
import sys,json,time,threading,concurrent.futures,gzip,hashlib,http.client,statistics
sys.path.insert(0,str(Path(__file__).parent))
import run
OUT=run.OUT; CLIENTS=64; LINES=1024; ROUNDS=64; TOTAL=CLIENTS*LINES*ROUNDS
def prepare():
 cache=OUT/'live-payloads';cache.mkdir(exist_ok=True)
 if (cache/'manifest.json').exists():return json.loads((cache/'manifest.json').read_text())
 bodies=[];raw_bytes=0;offset_sum=0
 for w in range(CLIENTS):
  raw,_=run.build_payload('live-unique',w,LINES,110,24);bodies.append(raw)
  rows=[json.loads(l) for l in raw.splitlines()];raw_bytes+=sum(len(x['raw'].encode()) for x in rows);offset_sum+=sum(x['offset'] for x in rows)
 old=hashlib.sha256(b'live-unique').hexdigest()[:24].encode()
 def one(i):
  p=cache/f'{i:04d}.gz'
  if not p.exists():p.write_bytes(gzip.compress(bodies[i%CLIENTS].replace(old,f'{i:024x}'.encode()),compresslevel=1,mtime=0))
 with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:list(ex.map(one,range(CLIENTS*ROUNDS)))
 manifest={'rows':TOTAL,'raw_bytes':raw_bytes*ROUNDS,'offset_sum':offset_sum*ROUNDS,'devices':CLIENTS,'rows_per_device':LINES*ROUNDS,
 'requests':CLIENTS*ROUNDS,'lines_per_request':LINES,'unique_source_per_request':True,'synthetic':True}
 run.save(cache/'manifest.json',manifest);print('LIVE_PAYLOADS_READY',json.dumps(manifest),flush=True);return manifest
def trial(c,b,rate,label):
 manifest=prepare();case=OUT/'live-unique'/label;case.mkdir(parents=True,exist_ok=True)
 if (case/'result.json').exists():return json.loads((case/'result.json').read_text())
 cfg=run.configuration();topic='oht.tune.unique.'+str(int(time.time()));db='live_unique_'+str(int(time.time()));group='tune-'+label+'-'+str(int(time.time()))
 run.sql('CREATE DATABASE '+db)
 for t in ['logs_v2','log_failures']:run.sql(f'CREATE TABLE {db}.{t} AS oht.{t}')
 cfg['services']['ingest']['environment']['OHT_PIPELINE_TOPIC']=topic
 env=cfg['services']['store']['environment'];env.update(OHT_PIPELINE_TOPIC=topic,SPRING_KAFKA_CONSUMER_GROUP_ID=group,
 OHT_STORE_CLICKHOUSE_DATABASE=db,OHT_PIPELINE_CONCURRENCY=str(c),SPRING_KAFKA_CONSUMER_MAX_POLL_RECORDS=str(b),
 JAVA_TOOL_OPTIONS='-Xms1536m -Xmx1536m -XX:+UseG1GC',OHT_STORE_CLICKHOUSE_INSERT_FORMAT='JSON_EACH_ROW')
 env.pop('OHT_STORE_CLICKHOUSE_INSERT_CONCURRENCY',None)
 cfg['services']['store']['image']='oht-kafka-tune-1102:local';cfg['services']['store']['mem_limit']='2g';run.save(OUT/'compose.json',cfg)
 run.save(case/'configuration.json',{'concurrency':c,'batch':b,'target_rate':rate,'topic':topic,'database':db,'configuration':cfg,'input':manifest})
 print('UNIQUE_LIVE_START',label,flush=True);samples=[];stats=[];stop=threading.Event();responses=[];state={}
 try:
  run.compose('up','-d','--no-deps','--force-recreate','ingest','store')
  run.wait(lambda:json.loads(run.http(run.INGEST+'/actuator/health/readiness'))['status']=='UP')
  run.wait(lambda:run.health().get('components',{}).get('pipeline',{}).get('status')=='UP')
  run.http(run.API+'/bench/start',b'');run.wait(lambda:len(run.health()['components']['pipeline']['details']['assignedPartitions'])==24)
  run.save(case/'broker-before.json',json.loads(run.http(run.API+'/bench/broker')))
  thread=threading.Thread(target=run.stats_loop,args=(stop,stats),daemon=True);thread.start()
  began=time.monotonic()
  def send(i):
   payload=(OUT/'live-payloads'/f'{i:04d}.gz').read_bytes();due=began+i*LINES/rate;time.sleep(max(0,due-time.monotonic()));started=time.monotonic()
   conn=http.client.HTTPConnection('127.0.0.1',18980,timeout=90)
   try:
    conn.request('POST','/api/v1/logs',payload,{'Content-Type':'application/x-ndjson','Content-Encoding':'gzip'})
    r=conn.getresponse();data=r.read();accepted=json.loads(data).get('accepted',0)
    return {'request':i,'sent':started-began,'finished':time.monotonic()-began,'status':r.status,'accepted':accepted,'ms':(time.monotonic()-started)*1000,'schedule_delay_ms':max(0,started-due)*1000}
   finally:conn.close()
  def produce():
   try:
    with concurrent.futures.ThreadPoolExecutor(max_workers=CLIENTS) as ex:
     for r in ex.map(send,range(CLIENTS*ROUNDS)):responses.append(r)
   except Exception as e:state['error']=str(e)
   finally:state['done']=True;state['load_done']=time.monotonic()-began
  producer=threading.Thread(target=produce,daemon=True);producer.start()
  while time.monotonic()-began<900:
   h=run.health();p=h['components']['pipeline']['details'];q=h['components']['queue'].get('details',{})
   sp=run.parse(run.prom());ip=run.parse(run.http(run.INGEST+'/actuator/prometheus').decode())
   s={'elapsed':time.monotonic()-began,'stored':p.get('recordsStored',0),'lag':q.get('lag'),'failing':p.get('failingPartitions',[]),
   'insert_failures':run.select(sp,'oht_store_insert_seconds_count',result='failed'),'gc_store':run.select(sp,'jvm_gc_pause_seconds_sum'),
   'gc_ingest':run.select(ip,'jvm_gc_pause_seconds_sum'),'ingest_accepted':run.select(ip,'oht_ingest_records_total'),
   'producer_queue_ms':run.select(ip,'kafka_producer_record_queue_time_avg'),'producer_request_ms':run.select(ip,'kafka_producer_request_latency_avg'),
   'producer_buffer_wait':run.select(ip,'kafka_producer_bufferpool_wait_ratio'),'producer_errors':run.select(ip,'kafka_producer_record_error_total'),
   'producer_retries':run.select(ip,'kafka_producer_record_retry_total'),'quarantined':p.get('recordsQuarantined',0),'retention_lost':q.get('retentionLostRecords',0)}
   samples.append(s)
   with (case/'pipeline.jsonl').open('a',encoding='utf-8') as f:f.write(json.dumps(s)+'\n')
   if len(samples)%10==0:print('UNIQUE_LIVE_PROGRESS',label,round(s['elapsed']),s['stored'],s['lag'],flush=True)
   if state.get('done'):
    if state.get('error'):raise RuntimeError(state['error'])
    accepted=sum(r['accepted'] for r in responses)
    if s['stored']==accepted and q.get('lag')==0 and not s['failing']:break
   time.sleep(1)
  else:raise TimeoutError('unique live case did not drain')
  drained=time.monotonic()-began;producer.join();run.save(case/'requests.json',responses)
  run.save(case/'broker-after.json',json.loads(run.http(run.API+'/bench/broker')))
  (case/'store-after.prom').write_text(run.prom(),encoding='utf-8');(case/'ingest-after.prom').write_text(run.http(run.INGEST+'/actuator/prometheus').decode(),encoding='utf-8')
  run.http(run.API+'/bench/stop',b'')
  offsets=run.docker('exec','-e','JMX_PORT=','-e','KAFKA_JMX_OPTS=',run.PROJECT+'-kafka-1','/opt/kafka/bin/kafka-get-offsets.sh','--bootstrap-server','localhost:9092','--topic',topic)
  total=sum(int(l.rsplit(':',1)[1]) for l in offsets.splitlines() if l.startswith(topic+':'))
  verify=run.sql(f'SELECT count() AS rows,uniqExact(tuple(device_id,source,offset)) AS identities,sum(raw_bytes) AS raw_bytes,sum(offset) AS offset_sum FROM {db}.logs_v2 FINAL')[0]
  verify['failure_rows']=run.sql(f'SELECT count() AS n FROM {db}.log_failures FINAL')[0]['n']
  passed=total==accepted==samples[-1]['stored']==samples[-1]['ingest_accepted']==TOTAL and all(verify[k]==manifest[k] for k in ['rows','raw_bytes','offset_sum']) and verify['identities']==TOTAL and verify['failure_rows']==0 and all(r['status']==200 and r['accepted']==LINES for r in responses)
  if not passed:raise RuntimeError('physical or logical verification failed '+str(verify))
  window=[s for s in samples if 10<=s['elapsed']<=state['load_done']-5]
  growth=(window[-1]['lag']-window[0]['lag'])/(window[-1]['elapsed']-window[0]['elapsed']) if len(window)>2 else None
  result={'label':label,'concurrency':c,'batch':b,'target_rate':rate,'passed':passed,'accepted_full':accepted,'kafka_offsets':total,'stored_full':samples[-1]['stored'],
   'verified':verify,'load_complete_seconds':state['load_done'],'drained_seconds':drained,'post_load_drain_seconds':drained-state['load_done'],
   'peak_lag':max(s['lag'] or 0 for s in samples),'steady_lag_slope':growth,'insert_failures':samples[-1]['insert_failures'],
   'ingest_records_per_s':TOTAL/max(r['finished'] for r in responses),'http_p95_ms':run.percentile([r['ms'] for r in responses],.95),
   'schedule_delay_p95_ms':run.percentile([r['schedule_delay_ms'] for r in responses],.95),'schedule_delay_max_ms':max(r['schedule_delay_ms'] for r in responses),
   'http_non_200':sum(r['status']!=200 for r in responses),'gc_store_seconds':samples[-1]['gc_store'],'gc_ingest_seconds':samples[-1]['gc_ingest'],
   'producer_queue_ms_peak':max(s['producer_queue_ms'] for s in samples),'producer_request_ms_peak':max(s['producer_request_ms'] for s in samples),
   'producer_errors':samples[-1]['producer_errors'],'producer_retries':samples[-1]['producer_retries'],'quarantined':samples[-1]['quarantined'],'retention_lost':samples[-1]['retention_lost'],
   'limitation':'Unique synthetic logs, all components colocated on one Docker host; bounded steady input, not original distributed vehicle workload.'}
  run.save(case/'result.json',result);print('UNIQUE_LIVE_DONE',json.dumps(result),flush=True);return result
 except Exception as e:
  run.save(case/'error.json',{'type':type(e).__name__,'error':str(e)});raise
 finally:
  stop.set()
  if 'thread' in locals():thread.join(timeout=25)
  run.save(case/'container-stats.json',stats);run.compose('stop','ingest','store')
def main():
 import argparse
 a=argparse.ArgumentParser();a.add_argument('action',choices=['prepare','trial']);a.add_argument('--concurrency',type=int,default=1);a.add_argument('--batch',type=int,default=500);a.add_argument('--rate',type=int,default=50000);a.add_argument('--label',default='baseline50k');x=a.parse_args()
 if x.action=='prepare':prepare()
 else:
  run.configuration();run.compose('up','-d','--wait','kafka','clickhouse');trial(x.concurrency,x.batch,x.rate,x.label)
if __name__=='__main__':main()
