"""Owned local STO-403 single-node profiling stack; preserves all volumes and restores the main stack.

No collectors are started. Test bodies and detailed errors stay under data/.
"""
from pathlib import Path
import base64
from http.client import HTTPConnection, HTTPSConnection, HTTPException
import json
import os
import re
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request
import urllib.parse

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from bench.sim.batch_stack import compose_config

MAIN = ['buf307-scale-200m-backend-1', 'buf307-scale-200m-clickhouse-1', 'buf307-scale-200m-kafka-1']
AUTH = 'Basic ' + base64.b64encode(b'oht:oht_local_dev').decode()


class Stack:
    def __init__(self, run, direct=False, ssd=False, fetch_min_bytes=None, fetch_max_wait_ms=None, ingest='java', store='java'):
        if direct: raise ValueError("only the existing Java storage path is allowed")
        if not run.startswith('sto403-single-') or any(c not in 'abcdefghijklmnopqrstuvwxyz0123456789-' for c in run):
            raise ValueError('owned run prefix required')
        self.run, self.direct = run, direct
        self.ssd, self.fetch_min_bytes = ssd, fetch_min_bytes
        # SRV-213: 'rust' receives HTTP in the oht-ingest-rs:local gateway; Spring keeps store+api only.
        if ingest not in ('java', 'rust'): raise ValueError('ingest must be java or rust')
        if store not in ('java', 'rust'): raise ValueError('store must be java or rust')
        self.ingest, self.store = ingest, store
        # STO-408: larger consumer batches were approved for comparison (2026-10-30). Wait defaults to the earlier 500ms.
        self.fetch_max_wait_ms = fetch_max_wait_ms or (500 if fetch_min_bytes else None)
        if fetch_min_bytes not in (None, 524288, 4194304): raise ValueError('only the approved fetch minimums are supported')
        if self.fetch_max_wait_ms not in (None, 500, 1000, 2000) or (fetch_max_wait_ms and not fetch_min_bytes):
            raise ValueError('only the approved fetch waits are supported, together with a fetch minimum')
        self.connections = {}
        self.public = ROOT / 'bench/results/STO-403' / run
        self.private = ROOT / 'data/scratch/STO-403' / run
        self.public.mkdir(parents=True, exist_ok=True)
        self.private.mkdir(parents=True, exist_ok=True)
        self.path = self.public / 'compose.json'
        self.state_path = self.public / 'state.json'
        if self.state_path.exists():
            self.state = json.loads(self.state_path.read_text())
            self.direct = self.state['direct']
            self.api, self.ch = self.state.get('api'), self.state.get('ch')
        else:
            self.state = dict(run=run, direct=direct, phase='new', main_running=[])

    def save(self):
        self.state_path.write_text(json.dumps(self.state, indent=2)+'\n', encoding='utf-8')

    def docker(self, *args, body=None, timeout=180):
        p = subprocess.run(['docker', *args], input=body, capture_output=True, timeout=timeout)
        if p.returncode:
            (self.private/'docker-error.bin').write_bytes(p.stdout+p.stderr)
            raise RuntimeError('docker failed; private diagnostics retained')
        return p.stdout.decode().strip()

    def compose(self, *args):
        return self.docker('compose','-p',self.run,'-f',str(self.path),*args)

    def http(self, url, body=None, headers=None):
        address = urllib.parse.urlsplit(url)
        key = (address.scheme, address.netloc)
        if key not in self.connections:
            factory = HTTPSConnection if address.scheme == 'https' else HTTPConnection
            self.connections[key] = factory(address.hostname, address.port, timeout=60)
        connection = self.connections[key]
        try:
            path = address.path or '/'
            if address.query: path += '?' + address.query
            connection.request('POST' if body is not None else 'GET', path, body, headers or {})
            response = connection.getresponse()
            return response.status, response.read()
        except Exception:
            connection.close()
            self.connections.pop(key, None)
            raise # Never automatically retry an INSERT or another mutation.

    def health(self):
        return json.loads(self.http((self.state.get('store_url') or self.api)+'/actuator/health')[1])

    def sql(self, statement):
        status, body = self.http(self.ch+'?default_format=JSONEachRow&output_format_json_quote_64bit_integers=0',
                                 statement.encode(), {'Authorization':AUTH})
        if status != 200:
            (self.private/'sql-error.bin').write_bytes(body)
            raise RuntimeError('SQL_'+str(status))
        return [json.loads(line) for line in body.splitlines() if line.strip()]

    def multi_sql(self, statement):
        return self.docker('exec','-i',self.run+'-clickhouse-1','clickhouse-client','--user','oht',
                           '--password','oht_local_dev','--multiquery',body=statement.encode())

    def wait(self, condition, timeout=120):
        end = time.monotonic()+timeout
        while time.monotonic()<end:
            try:
                if condition(): return
            except (OSError,HTTPException,RuntimeError,KeyError): pass
            time.sleep(.5)
        raise TimeoutError('condition did not converge')

    def refresh_ports(self):
        self.api='http://127.0.0.1:'+self.docker('port',self.run+'-backend-1','8080/tcp').rsplit(':',1)[1]
        self.ch='http://127.0.0.1:'+self.docker('port',self.run+'-clickhouse-1','8123/tcp').rsplit(':',1)[1]
        if self.store=='rust':
            self.state['store_url']='http://127.0.0.1:'+self.docker('port',self.run+'-store-1','8080/tcp').rsplit(':',1)[1]
        if self.ingest=='rust':
            self.state['ingest_url']='http://127.0.0.1:'+self.docker('port',self.run+'-ingest-1','8080/tcp').rsplit(':',1)[1]
        self.state.update(api=self.api,ch=self.ch);self.save()

    def start(self, jar_source=None):
        if self.state['phase'] != 'new': raise ValueError('run already exists; never reset or reload')
        # The 200M main stack may no longer exist on this machine; a missing container simply is not running.
        existing = set(self.docker('ps','-a','--format','{{.Names}}').split())
        self.state['main_running'] = [n for n in MAIN if n in existing
                                      and self.docker('inspect','--format','{{.State.Running}}',n)=='true']
        if len(self.state['main_running']) == len(MAIN):
            status, body = self.http('http://127.0.0.1:19080/actuator/health')
            health = json.loads(body)
            if status != 200 or health['status'] != 'UP': raise RuntimeError('main is not healthy before trial')
            self.state['main_physical_before'] = health['components']['clickhouse']['details']['physicalRows']
        self.state['phase']='preparing'; self.save()
        jar=self.public/'backend.jar'
        shutil.copyfile(jar_source or ROOT/'backend/build/libs/backend-0.0.1-SNAPSHOT.jar',jar)
        # OPS-816: a JDK 25 JAR needs a JDK 25 runtime image. The default stays the earlier Java 21 image.
        cfg=compose_config(ROOT,self.run,25000,os.environ.get('OHT_BENCH_BACKEND_IMAGE','qa910-backend-runtime:local'))
        cfg['services'].pop('agent')
        cfg['volumes']={'clickhouse-data':{},'kafka-data':{}}
        if self.ssd:
            approved=json.loads((ROOT/'bench/results/STO-403/ssd-volume-state.json').read_text(encoding='utf-8-sig'))
            if approved.get('phase')!='mounted': raise ValueError('approved SSD is not mounted')
            def linux(*args):
                p=subprocess.run(['wsl','-d','docker-desktop','--',*args],capture_output=True,timeout=30)
                if p.returncode: raise RuntimeError('SSD mount verification failed')
                return p.stdout.decode().strip()
            mounts=json.loads(linux('findmnt','--json','--output','SOURCE,FSTYPE,TARGET,UUID,MAJ:MIN','-M','/mnt/host/wsl/oht-ch-ssd'))['filesystems']
            if not mounts or any(x['fstype']!='ext4' or x['uuid']!=approved['filesystem_uuid'] for x in mounts):
                raise ValueError('SSD UUID/filesystem mismatch; never fall back to an empty folder')
            self.state['ssd_mount']=mounts[0]
            linux('mkdir','/mnt/host/wsl/oht-ch-ssd/'+self.run) # fails if existing; never reuses test data
            cfg['volumes']['clickhouse-data']={'driver':'local','driver_opts':{
                'type':'none','o':'bind','device':'/run/desktop/mnt/host/wsl/oht-ch-ssd/'+self.run}}
        c=cfg['services']['clickhouse']; c['mem_limit']='6g'; c['ports']=['127.0.0.1::8123']
        memory=self.public/'merge-memory.xml'
        memory.write_text('<clickhouse><merges_mutations_memory_usage_soft_limit>2147483648</merges_mutations_memory_usage_soft_limit></clickhouse>\n')
        c['volumes'].append(dict(type='bind',source=str(memory),target='/etc/clickhouse-server/config.d/zz-memory.xml',read_only=True))
        # SRV-213 C: optional CPU sampling of every ClickHouse thread (INSERT and background merges) into trace_log.
        profile_ns=os.environ.get('OHT_BENCH_CH_CPU_PROFILE_NS')
        if profile_ns:
            profiler=self.public/'cpu-profiler.xml'
            profiler.write_text(f'<clickhouse><global_profiler_cpu_time_period_ns>{int(profile_ns)}</global_profiler_cpu_time_period_ns>'
                                '<global_profiler_real_time_period_ns>0</global_profiler_real_time_period_ns></clickhouse>\n')
            c['volumes'].append(dict(type='bind',source=str(profiler),target='/etc/clickhouse-server/config.d/zz-cpu-profiler.xml',read_only=True))
            self.state['ch_cpu_profile_ns']=int(profile_ns)
        k=cfg['services']['kafka']; k['mem_limit']='1536m'; k['environment']['KAFKA_HEAP_OPTS']='-Xms512m -Xmx1g'
        b=cfg['services']['backend']; b['mem_limit']='5g'; b['ports']=['127.0.0.1::8080']
        b['volumes'][0]['source']=str(jar)
        suffix='.v2' if self.direct else '.v1'
        self.state['topic']=self.run+'.logs'+suffix
        self.state['group']=self.run+'.store'+suffix
        b['environment'].update(JAVA_TOOL_OPTIONS='-Xms1g -Xmx3g',OHT_PIPELINE_CONCURRENCY='12',
            OHT_PIPELINE_TOPIC=self.state['topic'],SPRING_KAFKA_CONSUMER_GROUP_ID=self.state['group'],
            OHT_PIPELINE_DIRECT_ENABLED=str(self.direct).lower(),OHT_PIPELINE_QUARANTINE_ENABLED=str(not self.direct).lower(),
            OHT_STORE_CLICKHOUSE_INSERT_CONCURRENCY='12',OHT_STORE_CLICKHOUSE_INSERT_FORMAT='JSON_EACH_ROW',
            OHT_STORE_CLICKHOUSE_QUERY_MAX_MEMORY_BYTES='3221225472')
        if self.fetch_min_bytes is not None:
            b['environment']['SPRING_KAFKA_CONSUMER_FETCH_MIN_SIZE']=str(self.fetch_min_bytes)+'B'
            b['environment']['SPRING_KAFKA_CONSUMER_FETCH_MAX_WAIT']=str(self.fetch_max_wait_ms)+'ms'
        self.state['fetch_min_bytes']=self.fetch_min_bytes or 1
        self.state['ingest']=self.ingest
        if self.ingest=='rust':
            b['environment']['SPRING_PROFILES_ACTIVE']='store,api'
            cfg['services']['ingest']={'image':'oht-ingest-rs:local','mem_limit':'2g','ports':['127.0.0.1::8080'],
                'environment':{'SPRING_KAFKA_BOOTSTRAP_SERVERS':'kafka:9092','OHT_PIPELINE_TOPIC':self.state['topic'],
                               'OHT_INGEST_SOURCE_ROOT':'/logs'},
                'depends_on':{'backend':{'condition':'service_healthy'}}}
            self.state['ingest_image']=self.docker('image','inspect','--format','{{.Id}}','oht-ingest-rs:local')
        self.state['store']=self.store
        if self.store=='rust':
            # SRV-213: Rust store worker consumes and creates the topics; Spring keeps api (+ Java ingest if used).
            b['environment']['SPRING_PROFILES_ACTIVE']='api' if self.ingest=='rust' else 'ingest,api'
            consumer={k:v for k,v in b['environment'].items() if k.startswith('SPRING_KAFKA_CONSUMER_')}
            cfg['services']['store']={'image':'oht-store-rs:local','mem_limit':'3g','ports':['127.0.0.1::8080'],
                'environment':{'SPRING_KAFKA_BOOTSTRAP_SERVERS':'kafka:9092','OHT_PIPELINE_TOPIC':self.state['topic'],
                               'OHT_PIPELINE_CONCURRENCY':'12','OHT_STORE_CLICKHOUSE_URL':'http://clickhouse:8123',
                               'OHT_STORE_CLICKHOUSE_USER':'oht','OHT_STORE_CLICKHOUSE_PASSWORD':'oht_local_dev',**consumer},
                'depends_on':{'schema':{'condition':'service_completed_successfully'},'kafka':{'condition':'service_healthy'}}}
            # Writer tuning (batch merge into larger INSERTs) is passed through from the caller's environment.
            tuning={k:os.environ[k] for k in ('OHT_STORE_WRITERS','OHT_STORE_INSERT_ROWS','OHT_STORE_INSERT_LINGER_MS') if k in os.environ}
            cfg['services']['store']['environment'].update(tuning)
            self.state['store_tuning']=tuning
            self.state['store_image']=self.docker('image','inspect','--format','{{.Id}}','oht-store-rs:local')
        self.state['fetch_max_wait_ms']=self.fetch_max_wait_ms or 500
        b['healthcheck']['test'][-1]='curl -fsS http://127.0.0.1:8080/actuator/health/liveness >/dev/null'
        profile_dir=self.private/'profiles';profile_dir.mkdir(exist_ok=True)
        b['volumes'].append(dict(type='bind',source=str(profile_dir),target='/profiles'))
        b['environment']['JAVA_TOOL_OPTIONS'] += ' -XX:StartFlightRecording=name=sto403,settings=profile,filename=/profiles/store.jfr,dumponexit=true,maxsize=512m -XX:FlightRecorderOptions=stackdepth=128'
        self.path.write_text(json.dumps(cfg,indent=2)+'\n',encoding='utf-8');self.save()
        if self.state['main_running']: self.docker('stop','--time','45',*self.state['main_running'])
        self.compose('up','-d')
        self.refresh_ports()
        self.state.update(api=self.api,ch=self.ch,phase='starting');self.save()
        self.wait(lambda: json.loads(self.http(self.api+'/actuator/health/liveness')[1])['status']=='UP')
        self.sql('ALTER TABLE oht.logs_v2 MODIFY SETTING max_parts_to_merge_at_once=20')
        def fully_ready():
            h=self.health()
            if h['status']!='UP':return False
            q=h['components']['queue']['details'];p=h['components']['pipeline']['details']
            assigned=p.get('assignedPartitions',[])
            assignment_count=assigned if isinstance(assigned,int) else len(assigned)
            states=q.get('partitionStates',[])
            if (q.get('sampledAt') is None or len(states)!=24 or q.get('lag')!=0
                    or sum(x['end'] for x in states)!=0 or assignment_count!=24
                    or len(q.get('consumers',[]))!=12):return False
            self.state['ready_evidence']={'sampledAt':q['sampledAt'],'assignedPartitions':assignment_count,
                                          'members':len(q['consumers']),'topicEnd':0,'lag':0,'pipeline':h['components']['pipeline']['status']}
            return True
        self.wait(fully_ready)
        startup_logs=self.docker('logs',self.run+('-store-1' if self.store=='rust' else '-backend-1'))
        (self.private/'backend-startup.log').write_text(startup_logs,encoding='utf-8')
        expected_fetch=self.fetch_min_bytes or 1
        observed_fetch=[int(x) for x in re.findall(r'fetch\.min\.bytes\s*=\s*(\d+)',startup_logs)]
        if observed_fetch.count(expected_fetch)<12:
            raise ValueError('consumer startup logs did not confirm the intended fetch minimum')
        self.state['verified_fetch_min_bytes']=expected_fetch
        expected_wait=self.fetch_max_wait_ms or 500
        if [int(x) for x in re.findall(r'fetch\.max\.wait\.ms\s*=\s*(\d+)',startup_logs)].count(expected_wait)<12:
            raise ValueError('consumer startup logs did not confirm the intended fetch wait')
        self.state['verified_fetch_max_wait_ms']=expected_wait
        if self.ingest=='rust':
            self.wait(lambda: self.http(self.state['ingest_url']+'/actuator/health/readiness')[0]==200)
        if self.ssd:
            lines=self.docker('exec',self.run+'-clickhouse-1','cat','/proc/self/mountinfo').splitlines()
            mounts=[line for line in lines if line.split()[4]=='/var/lib/clickhouse']
            if len(mounts)!=1 or mounts[0].split()[2]!=self.state['ssd_mount']['maj:min'] or ' - ext4 ' not in mounts[0]:
                raise ValueError('ClickHouse is not using the approved SSD ext4 device')
            self.state['clickhouse_mountinfo']=mounts[0]
        self.state['phase']='ready';self.save()
        return self.state

    def restore(self):
        for connection in self.connections.values(): connection.close()
        self.connections.clear()
        self.state['main_restored']=False;self.save()
        cleanup_error=None
        try:
            if self.path.exists(): self.compose('down','--timeout','45') # deliberately no -v
        except Exception as e:
            cleanup_error=e
            self.state['cleanup_error_type']=type(e).__name__
        finally:
            if self.state['main_running']:
                self.docker('start',*self.state['main_running'])
                self.wait(lambda:all(self.docker('inspect','--format','{{.State.Health.Status}}',n)=='healthy'
                                    for n in self.state['main_running']),180)
            if 'main_physical_before' in self.state:
                def main_healthy():
                    status,body=self.http('http://127.0.0.1:19080/actuator/health')
                    h=json.loads(body)
                    if status!=200 or h['status']!='UP':return False
                    self.state['main_physical_after']=h['components']['clickhouse']['details']['physicalRows']
                    return self.state['main_physical_after']==self.state['main_physical_before']
                self.wait(main_healthy,180)
            self.state['main_restored']=True
            self.state['phase']='restored' if cleanup_error is None else 'main_restored_cleanup_failed'
            self.save()
        if cleanup_error is not None: raise cleanup_error

    def reopen_for_verification(self):
        if self.state.get('phase') != 'restored' or not self.state.get('main_restored'):
            raise ValueError('only a restored, completed measurement may be reopened')
        self.state['main_running']=[n for n in MAIN if self.docker('inspect','--format','{{.State.Running}}',n)=='true']
        if len(self.state['main_running'])!=len(MAIN):raise RuntimeError('main must be restored before verification')
        self.state['phase']='verification_reopening';self.state['main_restored']=False;self.save()
        self.docker('stop','--time','45',*self.state['main_running'])
        # Existing volumes and offsets only. No schema/init jobs, ALTER, or publishing.
        self.compose('up','-d','--no-deps','clickhouse','kafka','backend')
        self.refresh_ports()
        def ready():
            h=self.health();q=h.get('components',{}).get('queue',{}).get('details',{})
            return h['status']=='UP' and q.get('lag')==0 and sum(p['end'] for p in q.get('partitionStates',[]))==5000000
        self.wait(ready,180)
        if self.sql('SELECT count() AS n FROM oht.logs_v2 FINAL')[0]['n']!=5000000:
            raise ValueError('completed measurement rows changed')
        self.state['phase']='verification_ready';self.save()
