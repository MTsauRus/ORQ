# /// script
# requires-python = ">=3.10"
# dependencies = ["psutil>=7.2,<8"]
# ///
"""Compare INSERT worker limits or JSONEachRow/RowBinary with the same 5M Kafka records.

Owns fresh local containers/volumes. Preserves the main 200M stack and all input.
Main services are stopped during measurement and restored in finally. No volumes
are deleted. Confidential inputs, expanded diagnostics and responses stay in data/.
"""
from __future__ import annotations
import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
import datetime as dt
import hashlib
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import psutil

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from bench.sim.batch_stack import compose_config

MAIN = ['buf307-scale-200m-backend-1', 'buf307-scale-200m-clickhouse-1', 'buf307-scale-200m-kafka-1']
AUTH = 'Basic ' + base64.b64encode(b'oht:oht_local_dev').decode()


def save(path, value):
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False) + '\n', encoding='utf-8')


def now():
    return dt.datetime.now(dt.timezone.utc).isoformat()


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--rows', type=int, default=5_000_000)
    ap.add_argument('--comparison', choices=('writers','format'), default='writers')
    ap.add_argument('--run')
    ap.add_argument('--resume', action='store_true', help='resume post-drain verification, never replay a completed trial')
    args = ap.parse_args()
    node=os.environ.get('OHT_BENCH_NODE') or shutil.which('node')
    if args.comparison=='format':
        if not node: raise ValueError('Node is required for real frontend contract validation')
        subprocess.run([node,'--version'],check=True,capture_output=True,timeout=10)
    prefix='sto403-writers-' if args.comparison=='writers' else 'sto403-formats-'
    args.run=args.run or prefix+uuid.uuid4().hex[:10]
    candidates=([dict(id='12',writers=12,format='JSON_EACH_ROW'),dict(id='4',writers=4,format='JSON_EACH_ROW')]
                if args.comparison=='writers' else
                [dict(id='json-each-row',writers=12,format='JSON_EACH_ROW'),dict(id='row-binary',writers=12,format='ROW_BINARY')])
    if args.rows != 5_000_000 or not args.run.startswith(prefix):
        raise ValueError('this authorized comparison requires 5M rows and an owned run prefix')
    run = args.run
    public = ROOT / 'bench/results/STO-403' / run
    public.mkdir(parents=True, exist_ok=args.resume)
    private = ROOT / 'data/scratch/STO-403' / run
    private.mkdir(parents=True, exist_ok=args.resume)
    report = {'run': run, 'started_at': now(), 'status': 'preparing', 'cases': [],
              'comparison':args.comparison,
              'expected_rows': args.rows, 'main_restored': False,
              'limitations': ['Two fresh 5M trials, not a 200M steady-state or statistically repeated comparison.',
                              'Input preloaded once over HTTP, no Fluent Bit or generator during measured drain.',
                              'Input has 16 device keys with the existing device-key partition skew.',
                              'Container and heap peaks are sampled; OS page cache is not cleared.']}
    def record(): save(public / 'comparison.json', report)
    if args.resume:
        report=json.loads((public/'comparison.json').read_text(encoding='utf-8'))
        if (report['run']!=run or report['expected_rows']!=args.rows or len(report['cases'])!=1
                or report.get('comparison','writers')!=args.comparison
                or report['cases'][0]['writers']!=12 or 'start_to_quiet_confirmed_seconds' not in report['cases'][0]):
            raise ValueError('resume only supports completed first drain before the second trial starts')
        shutil.copyfile(public/'comparison.json',public/('before-resume-'+uuid.uuid4().hex+'.json'))
        report['resumed_at']=now();report['main_restored']=False
        report['status']='resuming_verification';report.pop('error_type',None)
    record()

    def docker(*cmd, check=True, timeout=180):
        p = subprocess.run(['docker', *cmd], capture_output=True, text=True, encoding='utf-8', timeout=timeout)
        if p.returncode and check:
            (private / 'docker-error.txt').write_text(p.stdout + p.stderr, encoding='utf-8')
            raise RuntimeError('Docker operation failed; details retained privately')
        return p.stdout.strip()

    def http(url, body=None, headers=None, timeout=45):
        request = urllib.request.Request(url, data=body, headers=headers or {})
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                return response.read()
        except urllib.error.HTTPError as error:
            (private / ('http-error-' + uuid.uuid4().hex + '.bin')).write_bytes(error.read())
            raise RuntimeError('HTTP_' + str(error.code)) from None

    api, ch_url = None, None
    def health():
        # Stopped listeners make overall health DOWN during preload; liveness stays UP.
        request = urllib.request.Request(api + '/actuator/health')
        try: response = urllib.request.urlopen(request, timeout=10)
        except urllib.error.HTTPError as error: response = error
        with response: return json.load(response)

    def sql(statement, rows=True, timeout=60):
        body = http(ch_url + '?default_format=JSONEachRow&output_format_json_quote_64bit_integers=0',
                    statement.encode(), {'Authorization': AUTH}, timeout)
        return [json.loads(line) for line in body.splitlines() if line.strip()] if rows else body

    def metric(name, tag=None):
        url = api + '/actuator/metrics/' + name
        if tag: url += '?tag=' + urllib.parse.quote(tag, safe=':')
        try: return json.loads(http(url))['measurements']
        except RuntimeError: return []

    def wait(condition, timeout=120):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            try:
                if condition(): return
            except (OSError, RuntimeError, KeyError): pass
            time.sleep(.5)
        raise TimeoutError('phase readiness did not converge')

    jar = public / 'backend.jar'
    if not args.resume: shutil.copyfile(ROOT / 'backend/build/libs/backend-0.0.1-SNAPSHOT.jar', jar)
    elif hashlib.sha256(jar.read_bytes()).hexdigest()!=report['jar_sha256']:
        raise ValueError('frozen trial JAR changed')
    report['jar_sha256'] = hashlib.sha256(jar.read_bytes()).hexdigest()
    report['settings'] = dict(consumers=12, poll_max=25000, ch_gib=6, backend_gib=5, heap_gib=3,
                              kafka_gib=1.5, merge_soft_bytes=2147483648, merge_max_parts=20,
                              insert_timeout_seconds=30, candidates=candidates,
                              request_compression=False,connection_pool_max=10)
    config = compose_config(ROOT, run, 25000, 'qa910-backend-runtime:local')
    config['services'].pop('agent')
    config['volumes'] = {name: {} for name in [*(f"clickhouse-{c['id']}" for c in candidates),'kafka-data']}
    ch = config['services']['clickhouse']; backend = config['services']['backend']
    ch['mem_limit'] = '6g'; ch['ports'] = ['127.0.0.1::8123']; ch['volumes'][0] = f"clickhouse-{candidates[0]['id']}:/var/lib/clickhouse"
    soft = public / 'merge-memory.xml'
    soft.write_text('<clickhouse><merges_mutations_memory_usage_soft_limit>2147483648</merges_mutations_memory_usage_soft_limit></clickhouse>\n', encoding='utf-8')
    ch['volumes'].append({'type':'bind','source':str(soft),'target':'/etc/clickhouse-server/config.d/zz-memory.xml','read_only':True})
    kafka = config['services']['kafka']; kafka['mem_limit']='1536m'
    kafka['environment']['KAFKA_HEAP_OPTS']='-Xms512m -Xmx1g'
    backend['mem_limit']='5g'; backend['ports']=['127.0.0.1::8080']
    backend['volumes'][0]['source']=str(jar)
    env = backend['environment']
    trial_topic=env.get('OHT_PIPELINE_TOPIC','oht.logs.v1')
    env.update(JAVA_TOOL_OPTIONS='-Xms1g -Xmx3g', OHT_PIPELINE_CONCURRENCY='12',
               OHT_PIPELINE_AUTO_STARTUP='false', OHT_STORE_CLICKHOUSE_INSERT_CONCURRENCY='12',
               OHT_STORE_CLICKHOUSE_INSERT_FORMAT=candidates[0]['format'],
               OHT_STORE_CLICKHOUSE_QUERY_MAX_MEMORY_BYTES='3221225472')
    backend['healthcheck']['test'][-1]='curl -fsS http://127.0.0.1:8080/actuator/health/liveness >/dev/null'
    cfg_path=public/'compose.json'
    def compose(*cmd):
        save(cfg_path,config)
        return docker('compose','-p',run,'-f',str(cfg_path),*cmd)
    def ports():
        nonlocal api,ch_url
        api='http://127.0.0.1:'+docker('port',run+'-backend-1','8080/tcp').rsplit(':',1)[1]
        ch_url='http://127.0.0.1:'+docker('port',run+'-clickhouse-1','8123/tcp').rsplit(':',1)[1]

    source_root=ROOT/'data/scratch/BUF-307/scale200m/buf307-scale-200m/runs'
    manifest=json.loads((source_root.parent/'private/manifest.json').read_text(encoding='utf-8-sig'))['files']
    devices=sorted({v['device'] for v in manifest.values()})
    if len(devices)!=16: raise ValueError('expected same 16 device keys')
    selected={device:[] for device in devices}
    for device in devices:
        remaining=args.rows//len(devices)
        for source, meta in sorted(manifest.items()):
            if meta['device']!=device or not remaining: continue
            path=(source_root/source).resolve(strict=True)
            if not path.is_relative_to((ROOT/'data').resolve()): raise ValueError('input escaped data root')
            count=min(meta['rows'],remaining); remaining-=count
            selected[device].append((source,path,count))
        if remaining: raise ValueError('insufficient existing input')

    main_running=[name for name in MAIN if docker('inspect','--format','{{.State.Running}}',name)=='true']
    report['main_initially_running']=main_running
    expected={}
    try:
        if main_running: docker('stop','--time','45',*main_running)
        if args.resume:
            expected=json.loads((private/'input-manifest.json').read_text(encoding='utf-8'))
            compose('up','-d','kafka')
        else:
            compose('up','-d')
            ports()
            wait(lambda: json.loads(http(api+'/actuator/health/liveness'))['status']=='UP')
            wait(lambda: len(health()['components']['queue']['details']['partitionStates'])==24)
            if sql('SELECT count() AS n FROM oht.logs_v2')[0]['n']!=0: raise ValueError('preload DB not empty')
            if health()['components']['pipeline']['details']['listenerRunning']: raise ValueError('preload listener enabled')
            report['status']='preloading';record()
            collected=now()
            def preload(device):
                count=0; source_results={}
                address=urllib.parse.urlsplit(api)
                connection=HTTPConnection(address.hostname,address.port,timeout=120)
                for source,path,take in selected[device]:
                    batch=[]; offset=0; fingerprint=hashlib.sha256(); raw_digest=hashlib.sha256(); endpoints=[]
                    def flush():
                        payload=('\n'.join(batch)+'\n').encode()
                        connection.request('POST','/api/v1/logs',payload,{'Content-Type':'application/x-ndjson'})
                        reply=connection.getresponse();body=reply.read()
                        if reply.status!=200:
                            (private/('preload-error-'+uuid.uuid4().hex+'.bin')).write_bytes(body)
                            raise RuntimeError('preload HTTP_'+str(reply.status))
                        response=json.loads(body)
                        if response.get('accepted')!=len(batch): raise RuntimeError('preload ACK row count mismatch')
                        batch.clear()
                    with path.open('rb') as stream:
                        for i in range(take):
                            line=stream.readline()
                            if not line: raise ValueError('unexpected source EOF')
                            raw=line.rstrip(b'\r\n'); text=raw.decode('utf-8')
                            fingerprint.update(f'{offset}:{len(raw)}\n'.encode());raw_digest.update(raw+b'\n')
                            if i in (0,take-1): endpoints.append({'offset':offset,'sha256':hashlib.sha256(raw).hexdigest()})
                            batch.append(json.dumps(dict(device_id=device,source='/logs/'+source,offset=offset,
                                                         collected_at=collected,raw=text),ensure_ascii=False,separators=(',',':')))
                            offset+=len(line);count+=1
                            if len(batch)==2000: flush()
                    if batch: flush()
                    source_results[source]={'device':device,'rows':take,'fingerprint':fingerprint.hexdigest(),
                                            'raw_sha256':raw_digest.hexdigest(),'endpoints':endpoints}
                print(json.dumps({'phase':'preloaded_device','rows':count}),flush=True)
                connection.close()
                return source_results
            preload_start=time.monotonic()
            with ThreadPoolExecutor(max_workers=4) as pool:
                for part in pool.map(preload,devices): expected.update(part)
            report['preload_seconds']=time.monotonic()-preload_start
            save(private/'input-manifest.json',expected)
            wait(lambda:health()['components']['queue']['details']['lag']==args.rows)
            queue=health()['components']['queue']['details']
            if sum(p['end'] for p in queue['partitionStates'])!=args.rows: raise ValueError('Kafka end offsets differ')
            report['partition_records']={str(p['partition']):p['end'] for p in queue['partitionStates']}
            if sql('SELECT count() AS n FROM oht.logs_v2')[0]['n']!=0: raise ValueError('unexpected preload consumption')
            compose('stop','backend','clickhouse')
        for case_index,candidate in enumerate(candidates):
            writers=candidate['writers'];case_id=candidate['id'];insert_format=candidate['format']
            resumed_trial=args.resume and case_index==0
            result=report['cases'][0] if resumed_trial else {'id':case_id,'format':insert_format,'writers':writers,'status':'starting','samples':[]}
            if not resumed_trial: report['cases'].append(result)
            report['status']='measuring';record()
            ch['volumes'][0]=f'clickhouse-{case_id}:/var/lib/clickhouse'
            env['OHT_PIPELINE_AUTO_STARTUP']='true'
            env['OHT_STORE_CLICKHOUSE_INSERT_CONCURRENCY']=str(writers)
            env['OHT_STORE_CLICKHOUSE_INSERT_FORMAT']=insert_format
            env['OHT_PIPELINE_TOPIC']=trial_topic
            env['SPRING_KAFKA_CONSUMER_GROUP_ID']=run+'-'+case_id
            compose('up','-d','clickhouse','schema')
            # The backend is still stopped, so its published port remains readable here.
            ch_url='http://127.0.0.1:'+docker('port',run+'-clickhouse-1','8123/tcp').rsplit(':',1)[1]
            wait(lambda:len(sql("SELECT name FROM system.tables WHERE database='oht' AND name='logs_v2'"))==1)
            sql('ALTER TABLE oht.logs_v2 MODIFY SETTING max_parts_to_merge_at_once=20',False)
            initial_rows=sql('SELECT count() AS n FROM oht.logs_v2')[0]['n']
            if initial_rows!=(args.rows if resumed_trial else 0): raise ValueError('trial DB row checkpoint mismatch')
            if len(sql("SELECT name FROM system.data_skipping_indices WHERE database='oht' AND table='logs_v2'"))!=10:
                raise ValueError('expected ten indexes before loading')
            if sql("SELECT value FROM system.server_settings WHERE name='merges_mutations_memory_usage_soft_limit'")[0]['value']!='2147483648':
                raise ValueError('merge setting mismatch')
            started=time.monotonic(); compose('up','-d','--no-deps','backend');ports()
            wait(lambda:json.loads(http(api+'/actuator/health/liveness'))['status']=='UP')
            def queue_ready():
                h=health();q=h['components']['queue']['details'];p=h['components']['pipeline']['details']
                return (q['groupId']==env['SPRING_KAFKA_CONSUMER_GROUP_ID'] and len(q['partitionStates'])==24
                        and bool(q['sampledAt']) and p['listenerRunning'] and p['concurrency']==12)
            wait(queue_ready)
            if sum(p['end'] for p in health()['components']['queue']['details']['partitionStates'])!=args.rows:
                raise RuntimeError('measured Kafka input is not exactly 5M records')
            result['actual_capacity']=metric('oht.store.insert.capacity')
            if result['actual_capacity']!=[{'statistic':'VALUE','value':float(writers)}]:
                raise RuntimeError('actual writer capacity mismatch')
            result['actual_rowbinary']=metric('oht.store.insert.rowbinary')
            if result['actual_rowbinary']!=[{'statistic':'VALUE','value':float(insert_format=='ROW_BINARY')}]:
                raise RuntimeError('actual wire format mismatch')
            quiet_since=None;drained=None;last_stats=-10
            while not resumed_trial and time.monotonic()-started<1200:
                tick=time.monotonic();h=health();q=h['components']['queue']['details'];p=h['components']['pipeline']['details']
                merges=sql("SELECT count() AS tasks,sum(memory_usage) AS memory FROM system.merges WHERE database='oht'")[0]
                row={'at':now(),'elapsed_seconds':round(tick-started,3),'lag':q['lag'],
                     'partition_lag':{str(x['partition']):x['lag'] for x in q['partitionStates']},
                     'failing':p.get('failingPartitions',[]),'merges':merges,
                     'parts':sql("SELECT count() AS n,sum(rows) AS rows FROM system.parts WHERE active AND database='oht' AND table='logs_v2'")[0],
                     'heap':metric('jvm.memory.used','area:heap'),
                     'outstanding':metric('oht.store.insert.outstanding'),
                     'admission_wait':metric('oht.store.insert.admission.wait'),
                     'insert_ok':metric('oht.store.insert','result:ok'),
                     'insert_failed':metric('oht.store.insert','result:failed'),
                     'process_cpu_time':metric('process.cpu.time'),
                     'gc_allocated':metric('jvm.gc.memory.allocated'),
                     'gc_pauses':metric('jvm.gc.pause'),
                     'host_available_bytes':psutil.virtual_memory().available}
                if p['concurrency']!=12 or q.get('retentionLostRecords',0) or p.get('recordsQuarantined',0):
                    raise RuntimeError('consumer settings, quarantine or retention invariant failed')
                if tick-last_stats>=5:
                    row['containers']=[json.loads(line) for line in docker('stats','--no-stream','--format','{{json .}}',
                        run+'-clickhouse-1',run+'-backend-1',run+'-kafka-1').splitlines() if line.strip()]
                    row['active_inserts']=sql("SELECT count() AS tasks,sum(memory_usage) AS memory FROM system.processes WHERE query_kind='Insert'")[0]
                    last_stats=tick
                result['samples'].append(row)
                if not q['lag'] and not row['failing'] and drained is None:
                    drained=tick;result['start_to_commit_zero_seconds']=tick-started
                quiet=drained is not None and not merges['tasks'] and not q['lag'] and not row['failing']
                quiet_since=(quiet_since or tick) if quiet else None
                record()
                print(json.dumps({'phase':'draining','case':case_id,'writers':writers,'lag':q['lag'],'parts':row['parts']['n'],
                                  'merge_tasks':merges['tasks'],'elapsed':row['elapsed_seconds']}),flush=True)
                if quiet_since is not None and tick-quiet_since>=30:
                    result['commit_zero_to_quiet_confirmed_seconds']=tick-drained
                    result['start_to_quiet_confirmed_seconds']=tick-started
                    break
                time.sleep(max(0,2-(time.monotonic()-tick)))
            else:
                if not resumed_trial: raise TimeoutError('trial did not drain and reach 30 seconds without merges')
            sql('SYSTEM FLUSH LOGS',False)
            result['all_store_attempts']=sql("SELECT type,exception_code,count() AS attempts FROM system.query_log "
                "WHERE type!='QueryStart' AND startsWith(query_id,'oht-store-') GROUP BY type,exception_code")
            result['insert_summary']=sql("SELECT type,exception_code,count() AS attempts,sum(q.written_rows) AS written_rows, "
                "min(query_start_time_microseconds) AS first_start,max(event_time_microseconds) AS last_finish, "
                "dateDiff('microsecond',min(query_start_time_microseconds),max(event_time_microseconds))/1000000. AS span_seconds, "
                "quantilesExact(0.5,0.95,0.99)(query_duration_ms) AS duration_ms,quantilesExact(0.5,0.95)(q.written_rows) AS rows_per_insert, "
                "max(memory_usage) AS peak_memory_bytes FROM system.query_log AS q WHERE query_kind='Insert' AND type!='QueryStart' "
                "AND has(tables,'oht.logs_v2') AND startsWith(query_id,'oht-store-') GROUP BY type,exception_code")
            result['merge_summary']=sql("SELECT error,count() AS tasks,sum(rows) AS rows,sum(duration_ms) AS duration_ms,"
                "max(peak_memory_usage) AS peak_memory_bytes FROM system.part_log WHERE database='oht' AND table='logs_v2' "
                "AND event_type='MergeParts' GROUP BY error")
            result['delays']=sql("SELECT event,value FROM system.events WHERE event IN ('DelayedInserts','DelayedInsertsMilliseconds','RejectedInserts')")
            result['logical_rows']=sql('SELECT count() AS n FROM oht.logs_v2 FINAL')[0]['n']
            result['failure_rows']=sql('SELECT count() AS n FROM oht.log_failures FINAL')[0]['n']
            result['inventory']={
                'version':sql('SELECT version() AS version'),
                'parts':sql("SELECT count() AS parts,sum(rows) AS rows,sum(bytes_on_disk) AS bytes FROM system.parts WHERE active AND database='oht' AND table='logs_v2'"),
                'indexes':sql("SELECT name,data_compressed_bytes,marks_bytes FROM system.data_skipping_indices WHERE database='oht' AND table='logs_v2'"),
                'server_settings':sql("SELECT name,value FROM system.server_settings WHERE name IN ('max_server_memory_usage','merges_mutations_memory_usage_soft_limit')"),
                'ddl':sql('SHOW CREATE TABLE oht.logs_v2')}
            result['insert_format_counts']=sql("SELECT multiIf(position(query,'FORMAT RowBinary')>0,'RowBinary',position(query,'FORMAT JSONEachRow')>0,'JSONEachRow','unexpected') AS wire_format,count() AS queries FROM system.query_log WHERE type='QueryFinish' AND startsWith(query_id,'oht-store-') GROUP BY wire_format")
            wanted_format='RowBinary' if insert_format=='ROW_BINARY' else 'JSONEachRow'
            successful_attempts=sum(r['attempts'] for r in result['all_store_attempts'] if r['type']=='QueryFinish' and r['exception_code']==0)
            if (len(result['insert_format_counts'])!=1 or result['insert_format_counts'][0]['wire_format']!=wanted_format
                    or result['insert_format_counts'][0]['queries']!=successful_attempts):
                raise RuntimeError('query log wire format differs from requested format')
            result['insert_profile_totals']=sql("SELECT sum(ProfileEvents['UserTimeMicroseconds']) AS user_cpu_us,"
                "sum(ProfileEvents['SystemTimeMicroseconds']) AS system_cpu_us,"
                "sum(ProfileEvents['NetworkReceiveElapsedMicroseconds']) AS network_receive_us,"
                "sum(ProfileEvents['NetworkReceiveBytes']) AS network_receive_bytes "
                "FROM system.query_log WHERE type='QueryFinish' AND startsWith(query_id,'oht-store-')")
            # Validate all identities/offsets/raw lengths after timed drain and merge observation.
            statement='SELECT source,`offset`,raw_bytes FROM oht.logs_v2 FINAL ORDER BY source,`offset` FORMAT JSONEachRow'
            request=urllib.request.Request(ch_url,data=statement.encode(),headers={'Authorization':AUTH})
            fingerprints={};counts={}
            with urllib.request.urlopen(request,timeout=120) as response:
                for line in response:
                    row=json.loads(line);source=row['source']
                    fingerprints.setdefault(source,hashlib.sha256()).update(f"{row['offset']}:{row['raw_bytes']}\n".encode())
                    counts[source]=counts.get(source,0)+1
            result['source_offset_checks']=set(fingerprints)==set(expected) and all(
                fingerprints[source].hexdigest()==meta['fingerprint'] and counts[source]==meta['rows'] for source,meta in expected.items())
            endpoint_checks=[]
            for source,meta in expected.items():
                for endpoint in meta['endpoints']:
                    query=urllib.parse.urlencode(dict(device_id=meta['device'],source=source,offset=endpoint['offset']))
                    detail=json.loads(http(api+'/api/v1/logs/detail?'+query))
                    endpoint_checks.append(hashlib.sha256(detail['raw'].encode()).hexdigest()==endpoint['sha256'])
            result['endpoint_checks']={'checked':len(endpoint_checks),'passed':all(endpoint_checks)}
            # Same Kafka record bytes, compare every stored column except run-specific stored_at.
            columns=[r['name'] for r in sql('DESCRIBE TABLE oht.logs_v2')
                     if r['default_type'] not in ('ALIAS','EPHEMERAL') and r['name']!='stored_at']
            statement='SELECT '+','.join('`'+s+'`' for s in columns)+' FROM oht.logs_v2 FINAL ORDER BY device_id,source,`offset` FORMAT JSONEachRow'
            request=urllib.request.Request(ch_url,data=statement.encode(),headers={'Authorization':AUTH})
            digest=hashlib.sha256()
            with urllib.request.urlopen(request,timeout=180) as response:
                for line in response:
                    digest.update(json.dumps(json.loads(line),sort_keys=True,ensure_ascii=False,separators=(',',':')).encode()+b'\n')
            result['stored_content_sha256']=digest.hexdigest()
            result['passed']=(result['logical_rows']==args.rows and not result['failure_rows']
                              and result['source_offset_checks'] and result['endpoint_checks']['passed'])
            result['status']='verified';record()
            if not result['passed']: raise RuntimeError('trial verification failed')
            if args.comparison=='format':
                # Added synthetic checks run only after all measured/5M content observations above.
                # Switch to a separate topic BEFORE producing fixtures: the next measured group
                # must still see exactly the original 5M records from earliest on trial_topic.
                result['status']='checking_contract';record()
                compose('stop','backend')
                env['OHT_PIPELINE_TOPIC']=run+'-contract-'+case_id
                env['SPRING_KAFKA_CONSUMER_GROUP_ID']=run+'-contract-'+case_id
                compose('up','-d','--no-deps','backend');ports()
                wait(lambda:json.loads(http(api+'/actuator/health/liveness'))['status']=='UP')
                wait(queue_ready)
                result['contract_topic_isolated']=env['OHT_PIPELINE_TOPIC']!=trial_topic
                environment={**os.environ,'OHT_BENCH_API':api,'OHT_BENCH_CH':ch_url,
                             'OHT_BENCH_NODE':node,
                             'OHT_BENCH_OUTPUT':str(public/('pipeline-'+case_id+'.json'))}
                for name,command in (
                        ('pipeline',[sys.executable,str(ROOT/'bench/store/check_native_pipeline.py')]),
                        ('contract',[sys.executable,str(ROOT/'bench/store/check_native_contract.py'),
                                     '--base-url',api,'--output',str(public/('contract-'+case_id+'.json'))])):
                    completed=subprocess.run(command,cwd=ROOT,env=environment,capture_output=True,text=True,
                                             encoding='utf-8',timeout=180)
                    (private/(name+'-'+case_id+'.log')).write_text(completed.stdout+completed.stderr,encoding='utf-8')
                    check_report=json.loads((public/(name+'-'+case_id+'.json')).read_text(encoding='utf-8'))
                    result[name+'_checks']={'exit_code':completed.returncode,'passed':check_report.get('passed',False),
                                           'checks':len(check_report.get('checks',[]))}
                    record()
                    if completed.returncode or not check_report.get('passed'):
                        result['passed']=False;result['status']='failed';record()
                        raise RuntimeError('post-load '+name+' checks failed')
                result['status']='verified';record()
            compose('stop','backend','clickhouse')
        if len({case['stored_content_sha256'] for case in report['cases']})!=1:
            raise RuntimeError('stored contents differ between trials')
        report['status']='complete';report['passed']=True
    except BaseException as error:
        report['status']='failed';report['error_type']=type(error).__name__;report['passed']=False
        (private/'exception.txt').write_text(str(error),encoding='utf-8')
        raise
    finally:
        report['finished_at']=now()
        for service in ('backend','clickhouse','kafka'):
            try:
                name=run+'-'+service+'-1'
                (private/(service+'-final.log')).write_text(docker('logs',name,check=False),encoding='utf-8')
                (private/(service+'-state.json')).write_text(docker('inspect','--format','{{json .State}}',name,check=False),encoding='utf-8')
            except Exception: pass
        try: compose('down','--remove-orphans')
        finally:
            if main_running:
                docker('start',*[x for x in reversed(MAIN) if x in main_running])
                wait(lambda:json.loads(http('http://127.0.0.1:19080/actuator/health'))['status']=='UP')
            report['main_restored']=True;record()
    print(json.dumps({'phase':'complete','report':str(public/'comparison.json')}),flush=True)


if __name__=='__main__': main()
