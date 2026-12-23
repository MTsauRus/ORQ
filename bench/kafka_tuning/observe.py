"""Read-only independent DB and cgroup telemetry; no confidential input."""
from pathlib import Path
import sys,time,json,threading,concurrent.futures
sys.path.insert(0,str(Path(__file__).parent))
import run
OUT=run.OUT
def cgroup(name):
 try:
  raw=run.docker('exec',name,'sh','-c','for f in cpu.stat memory.events memory.current memory.peak io.stat; do echo "$f"; cat "/sys/fs/cgroup/$f"; done',timeout=12)
  return {'container':name,'raw':raw}
 except Exception as e:return {'container':name,'error':str(e)}
def main():
 last=None
 while not (OUT/'stop-observer').exists():
  try:
   conf=run.configuration();env=conf['services']['store']['environment'];label=env.get('SPRING_KAFKA_CONSUMER_GROUP_ID','preparing')
   db=env.get('OHT_STORE_CLICKHOUSE_DATABASE','oht');row={'at':time.time(),'group':label,'database':db}
   row['events']=run.sql("SELECT event,value FROM system.events WHERE event IN ('DelayedInserts','RejectedInserts','FailedInsertQuery','InsertedRows','InsertedBytes','DiskReadElapsedMicroseconds','DiskWriteElapsedMicroseconds','OSIOWaitMicroseconds','OSCPUVirtualTimeMicroseconds','OSCPUWaitMicroseconds')")
   row['async']=run.sql("SELECT metric,value FROM system.asynchronous_metrics WHERE metric IN ('MemoryResident','OSMemoryAvailable','LoadAverage1','OSUserTimeNormalized','OSSystemTimeNormalized','OSIOWaitTimeNormalized')")
   row['merges']=run.sql("SELECT count() AS tasks,sum(memory_usage) AS memory FROM system.merges")
   row['parts']=run.sql(f"SELECT count() AS n,sum(rows) AS rows FROM system.parts WHERE active AND database='{db}' AND table='logs_v2'")
   if label!=last or int(time.time())%15<4:
    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as ex:row['cgroups']=list(ex.map(cgroup,[run.PROJECT+'-'+n+'-1' for n in ['store','clickhouse','kafka']]))
   last=label
   with (OUT/'observer.jsonl').open('a',encoding='utf-8') as f:f.write(json.dumps(row)+'\n')
  except Exception as e:
   with (OUT/'observer-errors.jsonl').open('a',encoding='utf-8') as f:f.write(json.dumps({'at':time.time(),'error':str(e)})+'\n')
  time.sleep(3)
if __name__=='__main__':main()
