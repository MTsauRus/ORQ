"""동일 Docker 네트워크 부하 발생기와 자원 관측. 서비스 설정을 변경하지 않는다."""
import argparse, datetime as dt, json, pathlib, subprocess, threading, time
ROOT=pathlib.Path(__file__).resolve().parents[2]
def main():
    ap=argparse.ArgumentParser(); ap.add_argument('--seconds',type=int,default=30); ap.add_argument('--rate',type=int,default=100); a=ap.parse_args()
    stamp=dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ'); out=ROOT/'data/scratch/OPS-804/measurements'/stamp; out.mkdir(parents=True)
    metadata=subprocess.check_output(['docker','info','--format','{{json .}}'],text=True,encoding='utf-8')
    info=json.loads(metadata)
    (out/'environment.json').write_text(json.dumps({k:info.get(k) for k in ['ServerVersion','NCPU','MemTotal','OperatingSystem','OSType','Architecture']},indent=2),encoding='utf-8')
    command=['docker','run','--rm','--name','oht-lb-load-probe','--pull','never','--network','oht-lb_default','--cpus','2','--memory','256m',
             '--mount',f'type=bind,source={ROOT / "bench/lb"},target=/test,readonly',
             '--mount',f'type=bind,source={out},target=/results','python:3.13-alpine','python','-u','/test/measure_overhead.py',
             '--output','/results/results.json','--seconds',str(a.seconds),'--rate',str(a.rate)]
    proc=subprocess.Popen(command,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,encoding='utf-8')
    samples=[]
    def logs():
        with open(out/'console.txt','w',encoding='utf-8') as f:
            for line in proc.stdout: f.write(line); f.flush(); print(line,end='',flush=True)
    t=threading.Thread(target=logs);t.start()
    names=['oht-lb-lb-1','oht-lb-backend-1','oht-lb-kafka-1','oht-lb-clickhouse-1','oht-lb-agent-1','oht-lb-load-probe']
    try:
        while proc.poll() is None:
            start=time.time()
            r=subprocess.run(['docker','stats','--no-stream','--format','{{json .}}',*names],capture_output=True,text=True,encoding='utf-8',timeout=15)
            at=(start+time.time())/2
            for line in r.stdout.splitlines():
                try:samples.append({'epoch':at,**json.loads(line)})
                except ValueError:pass
            time.sleep(1)
    finally:
        if proc.poll() is None:
            subprocess.run(['docker','stop','-t','5','oht-lb-load-probe'],capture_output=True)
        t.join(timeout=10)
        (out/'resources.json').write_text(json.dumps(samples,indent=2),encoding='utf-8')
    print('RESULT_DIRECTORY',out,flush=True)
    raise SystemExit(proc.wait())
if __name__=='__main__':main()
