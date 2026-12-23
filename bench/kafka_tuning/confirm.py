"""Repeat top consumer counts, baseline, and reduced heap after the full matrix."""
from pathlib import Path
import sys,json,statistics
sys.path.insert(0,str(Path(__file__).parent))
import run
OUT=run.OUT
def main():
 rows=json.loads((OUT/'matrix.json').read_text());assert len(rows)==42 and all(x['passed'] for x in rows)
 chosen=[];seen=set()
 for r in sorted(rows,key=lambda x:x['records_per_s'],reverse=True):
  if r['concurrency'] not in seen:chosen.append(r);seen.add(r['concurrency'])
  if len(chosen)==3:break
 run.save(OUT/'confirmation-plan.json',chosen)
 run.configuration();run.compose('up','-d','--wait','kafka','clickhouse');results=[]
 try:
  results.append(run.run_case(1,500,'repeat-baseline'))
  for repeat in [1,2]:
   for r in chosen:
    results.append(run.run_case(r['concurrency'],r['batch'],r['label']+'-repeat'+str(repeat)))
    run.save(OUT/'confirmations.json',results)
  means=[]
  for r in chosen:
   matching=[x for x in results if x['passed'] and x['concurrency']==r['concurrency'] and x['batch']==r['batch']]
   rates=[r['records_per_s']]+[x['records_per_s'] for x in matching]
   means.append({'concurrency':r['concurrency'],'batch':r['batch'],'mean_records_per_s':statistics.mean(rates),'min_records_per_s':min(rates),'max_records_per_s':max(rates),'records_per_s':rates})
  means.sort(key=lambda x:x['mean_records_per_s'],reverse=True);run.save(OUT/'selection.json',means)
  best=min([x for x in means if x['mean_records_per_s']>=means[0]['mean_records_per_s']*.95],key=lambda x:x['concurrency'])
  run.save(OUT/'recommended.json',best)
  results.append(run.run_case(best['concurrency'],best['batch'],'selected-heap512',heap=512))
  run.save(OUT/'confirmations.json',results)
 finally:run.compose('stop')
if __name__=='__main__':main()
