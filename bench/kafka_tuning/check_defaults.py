from pathlib import Path
import sys,json,time,copy
ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'bench/kafka_tuning'))
import run
OUT=run.OUT
cfg=json.loads((OUT/'compose.json').read_text());stamp=str(int(time.time()));topic='oht.tune.defaults.'+stamp;db='defaults_'+stamp
file=OUT/'defaults-smoke-compose.json'
def compose(*args):return run.docker('compose','-p',run.PROJECT,'-f',str(file),*args)
for role in ['store','ingest']:cfg['services'][role]['image']='oht-kafka-defaults-1102:local';cfg['services'][role]['environment']['OHT_PIPELINE_TOPIC']=topic
env=cfg['services']['store']['environment']
for key in ['OHT_PIPELINE_CONCURRENCY','SPRING_KAFKA_CONSUMER_MAX_POLL_RECORDS','OHT_STORE_CLICKHOUSE_INSERT_CONCURRENCY']:env.pop(key,None)
env.update(SPRING_KAFKA_CONSUMER_GROUP_ID='tune-defaults-'+stamp,OHT_STORE_CLICKHOUSE_DATABASE=db,OHT_PIPELINE_AUTO_STARTUP='true',JAVA_TOOL_OPTIONS='-Xms128m -Xmx512m')
cfg['services']['store']['mem_limit']='768m';run.save(file,cfg)
try:
 compose('up','-d','--wait','kafka','clickhouse');run.sql('CREATE DATABASE '+db)
 for table in ['logs_v2','log_failures']:run.sql(f'CREATE TABLE {db}.{table} AS oht.{table}')
 compose('up','-d','--no-deps','--force-recreate','store','ingest')
 run.wait(lambda:json.loads(run.http(run.INGEST+'/actuator/health/readiness'))['status']=='UP')
 run.wait(lambda:len(run.health()['components']['pipeline']['details']['assignedPartitions'])==24)
 body,gz=run.build_payload('defaults-smoke',996,128,110,24)
 result=json.loads(run.http(run.INGEST+'/api/v1/logs',gz,{'Content-Type':'application/x-ndjson','Content-Encoding':'gzip'}));assert result['accepted']==128
 run.wait(lambda:run.health()['components']['pipeline']['details']['recordsStored']==128 and run.health()['components']['queue']['details']['lag']==0)
 h=run.health();p=h['components']['pipeline']['details'];q=h['components']['queue']['details'];assert p['concurrency']==len(q['consumers'])==12
 log=run.docker('logs',run.PROJECT+'-store-1');assert 'max.poll.records = 3000' in log and 'max.poll.records = 500\n' not in log
 verify=run.sql(f'SELECT count() AS rows,uniqExact(tuple(device_id,source,offset)) AS identities FROM {db}.logs_v2 FINAL')[0];assert verify=={'rows':128,'identities':128}
 summary={'passed':True,'concurrency':p['concurrency'],'consumer_members':len(q['consumers']),'assigned_partitions':len(p['assignedPartitions']),'max_poll_records':3000,'concurrency_environment_override':False,'poll_environment_override':False,'accepted':128,'stored':p['recordsStored'],'lag':q['lag'],'verified':verify,'store_heap_mib':512,'store_container_mib':768}
 run.save(OUT/'defaults-smoke-summary.json',summary);print(json.dumps(summary),flush=True)
finally:compose('stop')
