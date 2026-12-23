"""Run already-authorized confirmation and bottleneck checks after the matrix."""
from pathlib import Path
import sys,json,time,traceback
sys.path.insert(0,str(Path(__file__).parent))
import run,confirm,pool_study,live_unique,summarize
OUT=run.OUT
def phase(name):
 run.save(OUT/'phase.json',{'phase':name,'at':time.time()});print('PHASE',name,flush=True)
def main():
 phase('waiting_for_matrix')
 while True:
  try:
   r=json.loads((OUT/'matrix.json').read_text())
   if len(r)==42:
    assert all(x['passed'] for x in r)
    running=run.docker('ps','--filter','label=com.docker.compose.project='+run.PROJECT,'--format','{{.Names}}')
    if not running:break
  except (FileNotFoundError,json.JSONDecodeError):pass
  time.sleep(3)
 try:
  phase('confirming_top_candidates');confirm.main();summarize.write()
  phase('testing_connection_pool');pool_study.main();summarize.write()
  phase('preparing_unique_steady_input');live_unique.prepare()
  run.configuration();run.compose('up','-d','--wait','kafka','clickhouse')
  candidate=json.loads((OUT/'recommended.json').read_text());c,b=candidate['concurrency'],candidate['batch']
  phase('steady_baseline_50k');live_unique.trial(1,500,50000,'baseline50k')
  phase('steady_selected_50k');live_unique.trial(c,b,50000,'selected50k')
  phase('steady_selected_100k');live_unique.trial(c,b,100000,'selected100k')
  summarize.write();phase('complete')
 except Exception as e:
  run.save(OUT/'after-error.json',{'type':type(e).__name__,'error':str(e),'traceback':traceback.format_exc()});phase('error');raise
 finally:run.compose('stop');(OUT/'stop-observer').write_text('done')
if __name__=='__main__':main()
