"""Test-only pool-size control after matrix; original production sources untouched."""
from pathlib import Path
import sys,json,shutil,difflib
sys.path.insert(0,str(Path(__file__).parent))
import run
OUT=run.OUT
def main():
 B=OUT/'backend-pool'
 for n in ['src','gradle']:shutil.copytree(OUT/'backend'/n,B/n,dirs_exist_ok=True)
 for n in ['gradlew','settings.gradle','build.gradle','Dockerfile']:shutil.copy2(OUT/'backend'/n,B/n)
 p=B/'src/main/java/ssafy/a508/logcollector/store/StoreWriterConfig.java';old=p.read_text(encoding='utf-8');anchor='.setMaxRetries(0)'
 assert old.count(anchor)==1
 new=old.replace(anchor,'.setMaxConnections(Integer.getInteger("bench.pool", 10))\n                '+anchor);p.write_text(new,encoding='utf-8')
 (OUT/'pool-control.diff').write_text(''.join(difflib.unified_diff(old.splitlines(True),new.splitlines(True))),encoding='utf-8')
 p=B/'Dockerfile';p.write_text(p.read_text().replace('bootJar test','bootJar -x test'))
 print('POOL_BUILD_START',flush=True);run.docker('build','-t','oht-kafka-tune-pool-1102:local',str(B),timeout=300)
 run.configuration();run.compose('up','-d','--wait','kafka','clickhouse')
 matrix=json.loads((OUT/'matrix.json').read_text());r=max([r for r in matrix if r['concurrency']==24],key=lambda x:x['records_per_s']);results=[]
 try:
  for pool in [10,24,10,24]:
   i=sum(x['pool']==pool for x in results)+1
   result=run.run_case(24,r['batch'],f'pool{pool}-c24-b{r["batch"]}-r{i}',image='oht-kafka-tune-pool-1102:local',java_extra=f' -Dbench.pool={pool}')
   results.append({'pool':pool,**result});run.save(OUT/'pool-study.json',results)
 finally:run.compose('stop')
if __name__=='__main__':main()
