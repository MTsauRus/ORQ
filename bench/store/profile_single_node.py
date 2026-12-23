# /// script
# requires-python = ">=3.10"
# dependencies = ["psutil>=7.2,<8"]
# ///
"""Profile the existing single-node storage path using 5,000 replay identities.

Original log text, source and offsets remain unchanged. Only the test envelope's
device_id is reassigned. This is a distribution experiment, not 5,000 live simulators.
Prepared HTTP batches remove Python JSON encoding from the measured send interval.
All inputs, JFR recordings and detailed errors remain under data/. No volumes deleted.
"""
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPConnection, HTTPException
from pathlib import Path
import argparse
import datetime as dt
import hashlib
import json
import struct
import threading
import time
import urllib.parse
import urllib.request
import psutil
from single_node_stack import Stack, ROOT, AUTH


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False) + '\n', encoding='utf-8')


def prepare(name, rows):
    if rows < 5000 or rows % 5000 or rows % 16:
        raise ValueError('rows must be a multiple of 5000 and 16')
    if not name or any(c not in 'abcdefghijklmnopqrstuvwxyz0123456789-' for c in name):
        raise ValueError('simple owned name required')
    out = ROOT / 'data/scratch/STO-403/single-node-inputs' / name
    out.mkdir(parents=True, exist_ok=False)
    original = ROOT / 'data/scratch/BUF-307/scale200m/buf307-scale-200m'
    manifest = json.loads((original / 'private/manifest.json').read_text(encoding='utf-8-sig'))['files']
    selected = []
    devices = sorted({m['device'] for m in manifest.values()})
    if len(devices) != 16:
        raise ValueError('unexpected original campaign')
    for device in devices:
        left = rows // 16
        for source, meta in sorted(manifest.items()):
            if meta['device'] != device or not left:
                continue
            count = min(left, meta['rows'])
            selected.append((source, count)); left -= count
        if left:
            raise ValueError('insufficient original rows')
    selected.sort()
    collected = dt.datetime.now(dt.timezone.utc).isoformat()
    start = time.monotonic()
    files, batch, index, request_index = {}, [], 0, 0
    lanes = [(out / f'lane-{i}.bin').open('xb') for i in range(4)]
    lane_hashes = [hashlib.sha256() for _ in lanes]
    def flush():
        nonlocal request_index
        payload = b'\n'.join(batch) + b'\n'
        block = struct.pack('>II', len(payload), len(batch)) + payload
        lane = request_index % len(lanes)
        lanes[lane].write(block); lane_hashes[lane].update(block)
        request_index += 1; batch.clear()
    try:
        for source, count in selected:
            path = (original / 'runs' / source).resolve(strict=True)
            if not path.is_relative_to((original / 'runs').resolve()):
                raise ValueError('source escaped original input')
            digest, raw_digest, endpoints, offset = hashlib.sha256(), hashlib.sha256(), [], 0
            with path.open('rb') as stream:
                for row in range(count):
                    line = stream.readline()
                    if not line:
                        raise ValueError('unexpected EOF')
                    raw = line.rstrip(b'\r\n')
                    device = f'OHT-{index % 5000 + 1:04d}'
                    digest.update(f'{device}:{offset}:{len(raw)}\n'.encode())
                    raw_digest.update(raw + b'\n')
                    if row in (0, count - 1):
                        endpoints.append(dict(device=device, offset=offset, sha256=hashlib.sha256(raw).hexdigest()))
                    batch.append(json.dumps(dict(device_id=device, source='/logs/' + source,
                        offset=offset, collected_at=collected, raw=raw.decode('utf-8')),
                        ensure_ascii=False, separators=(',', ':')).encode('utf-8'))
                    offset += len(line); index += 1
                    if len(batch) == 2000:
                        flush()
            files[source] = dict(rows=count, fingerprint=digest.hexdigest(), raw_sha256=raw_digest.hexdigest(), endpoints=endpoints)
            print(json.dumps(dict(phase='prepare',rows=index,total=rows)), flush=True)
        if batch: flush()
    finally:
        for lane in lanes: lane.close()
    result = dict(version=1, rows=index, devices=5000, requests=request_index,
        collected_at=collected, files=files, lane_sha256=[h.hexdigest() for h in lane_hashes],
        prepare_seconds=time.monotonic()-start, input_mode='unchanged raw with remapped device envelope',
        limitations=['Not fresh generation or Fluent Bit traffic; four HTTP senders and 2000 rows/request.'])
    write_json(out / 'manifest.json', result)
    print(json.dumps(dict(prepared=str(out),rows=index,seconds=result['prepare_seconds'])),flush=True)


def run(name, input_dir, jar, ssd=False, fetch_min_bytes=None, fetch_max_wait_ms=None, senders=4, ingest='java', store='java'):
    data = input_dir.resolve(strict=True)
    if not data.is_relative_to((ROOT / 'data').resolve()): raise ValueError('input must be under data')
    expected = json.loads((data / 'manifest.json').read_text(encoding='utf-8'))
    for i, digest in enumerate(expected['lane_sha256']):
        with (data/f'lane-{i}.bin').open('rb') as stream:
            if hashlib.file_digest(stream, 'sha256').hexdigest() != digest: raise ValueError('input changed')
    s = Stack(name, False, ssd=ssd, fetch_min_bytes=fetch_min_bytes, fetch_max_wait_ms=fetch_max_wait_ms, ingest=ingest, store=store)
    if s.state['phase'] != 'new' or (s.public/'result.json').exists():
        raise ValueError('existing run evidence must not be overwritten; never replay automatically')
    report = dict(run=name,status='starting',rows_expected=expected['rows'],devices_expected=5000,
        input_sha256=hashlib.sha256((data/'manifest.json').read_bytes()).hexdigest(),samples=[],
        limitations=expected['limitations']+['Single run; JFR enabled; no sustained-capacity PASS inferred.'],
        main_restored=False)
    result_path=s.public/'result.json'
    def save(): write_json(result_path,report)
    save()
    stop = threading.Event()
    pool = None
    lane_streams = []
    try:
        s.start(jar)
        report['ready_evidence']=s.state['ready_evidence']
        report['ssd_mount']=s.state.get('ssd_mount')
        report['clickhouse_mountinfo']=s.state.get('clickhouse_mountinfo')
        report['fetch_min_bytes']=s.state['fetch_min_bytes']
        report['fetch_max_wait_ms']=s.state['fetch_max_wait_ms']
        report['http_senders']=senders
        report['ingest']=ingest
        report['ingest_image']=s.state.get('ingest_image')
        report['store']=store
        report['store_image']=s.state.get('store_image')
        report['jar_sha256']=hashlib.sha256((s.public/'backend.jar').read_bytes()).hexdigest()
        report['indexes_before_load']=s.sql("SELECT count() AS n FROM system.data_skipping_indices WHERE database='oht' AND table='logs_v2'")[0]['n']
        if report['indexes_before_load']!=10 or s.sql('SELECT count() AS n FROM oht.logs_v2')[0]['n']!=0:
            raise ValueError('unexpected schema or existing rows')
        report['ddl']=s.sql('SHOW CREATE TABLE oht.logs_v2')
        address=urllib.parse.urlsplit(s.state.get('ingest_url') or s.api)
        started=time.monotonic(); report['started_at']=dt.datetime.now(dt.timezone.utc).isoformat()
        report['status']='sending';save()
        progress=[dict(accepted=0,request_seconds=[],error=None) for _ in range(senders)]
        # STO-408: senders > 4 share the four lane files; a lane lock keeps each frame whole and read once.
        lane_streams[:]=[(data/f'lane-{i}.bin').open('rb') for i in range(4)]
        lane_locks=[threading.Lock() for _ in range(4)]
        def next_frame(lane):
            with lane_locks[lane]:
                header=lane_streams[lane].read(8)
                if not header:return None
                if len(header)!=8:raise ValueError('truncated frame')
                size,count=struct.unpack('>II',header);body=lane_streams[lane].read(size)
                if len(body)!=size:raise ValueError('truncated payload')
                return body,count
        def sender(index):
            lane=index%4
            c=HTTPConnection(address.hostname,address.port,timeout=120)
            try:
                while frame:=next_frame(lane):
                    if stop.is_set(): return
                    body,count=frame
                    tick=time.monotonic()
                    c.request('POST','/api/v1/logs',body,{'Content-Type':'application/x-ndjson'})
                    response=c.getresponse();reply=response.read()
                    if response.status!=200:
                        (s.private/f'http-error-{index}.bin').write_bytes(reply)
                        raise RuntimeError('HTTP_'+str(response.status))
                    if json.loads(reply).get('accepted')!=count:raise ValueError('ACK count mismatch')
                    progress[index]['accepted']+=count
                    progress[index]['request_seconds'].append(time.monotonic()-tick)
                progress[index]['finished_seconds']=time.monotonic()-started
            except Exception:
                stop.set()
                raise
            finally: c.close()
        def metric(name,tag=None):
            url=s.api+'/actuator/metrics/'+name
            if tag:url+='?tag='+urllib.parse.quote(tag,safe=':')
            try:return json.loads(s.http(url)[1]).get('measurements')
            except (OSError,HTTPException,ValueError):return None
        pool = ThreadPoolExecutor(max_workers=senders)
        futures=[pool.submit(sender,i) for i in range(senders)]
        quiet_since=None;last_print=0
        while time.monotonic()-started<1200:
            for future in futures:
                if future.done() and future.exception():raise future.exception()
            tick=time.monotonic();sent=all(f.done() for f in futures)
            if sent and 'http_all_acks_seconds' not in report:
                report['http_all_acks_seconds']=max(x['finished_seconds'] for x in progress)
            try:
                h=s.health();q=h['components']['queue']['details'];p=h['components']['pipeline']
                observed=time.monotonic()
                part=s.sql("SELECT count() AS parts,sum(rows) AS rows,sum(bytes_on_disk) AS bytes FROM system.parts WHERE active AND database='oht' AND table='logs_v2'")[0]
                merges=s.sql("SELECT count() AS tasks,sum(memory_usage) AS memory FROM system.merges WHERE database='oht'")[0]
            except (OSError,HTTPException) as exc:
                report.setdefault('monitor_errors',[]).append(dict(elapsed=tick-started,type=type(exc).__name__))
                quiet_since=None;save();time.sleep(1);continue
            sample=dict(elapsed=tick-started,accepted=sum(x['accepted'] for x in progress),
                health_observed_seconds=observed-started,health_request_seconds=observed-tick,
                lag=q['lag'],partitions=q['partitionStates'],pipeline_status=p['status'],parts=part,merges=merges,
                heap=metric('jvm.memory.used','area:heap'),allocated=metric('jvm.gc.memory.allocated'),
                cpu=metric('process.cpu.time'),gc=metric('jvm.gc.pause'),
                insert_ok=metric('oht.store.insert','result:ok'),insert_failed=metric('oht.store.insert','result:failed'),
                host_available_bytes=psutil.virtual_memory().available,
                containers=[json.loads(line) for line in s.docker('stats','--no-stream','--format','{{json .}}',
                    s.run+'-clickhouse-1',s.run+'-backend-1',s.run+'-kafka-1',
                    # SRV-213: Rust gateway / store worker CPU and memory when they replace a Spring role.
                    *([s.run+'-ingest-1'] if ingest=='rust' else []),*([s.run+'-store-1'] if store=='rust' else [])).splitlines()])
            report['samples'].append(sample)
            end=sum(x['end'] for x in q['partitionStates'])
            drained=sent and end==expected['rows'] and q['lag']==0 and p['status']=='UP'
            if drained and 'http_start_to_commit_zero_seconds' not in report:
                report['http_start_to_commit_zero_seconds']=observed-started
            quiet=drained and merges['tasks']==0
            quiet_since=(quiet_since or tick) if quiet else None
            save()
            if tick-last_print>=10:
                print(json.dumps(dict(phase='running',accepted=sample['accepted'],stored=part['rows'],lag=q['lag'],elapsed=round(tick-started,1))),flush=True);last_print=tick
            if quiet_since and tick-quiet_since>=30:
                report['quiet_confirmed_seconds']=tick-started;break
            time.sleep(1)
        else:raise TimeoutError('measurement watchdog expired')
        report['http_requests']=sum(len(x['request_seconds']) for x in progress)
        durations=sorted(t for x in progress for t in x['request_seconds'])
        report['http_request_seconds']={label:durations[min(len(durations)-1,int(len(durations)*p))] for label,p in [('p50',.5),('p95',.95),('p99',.99)]}
        report['rows']=s.sql('SELECT count() AS n,uniqExact(device_id) AS devices FROM oht.logs_v2 FINAL')[0]
        report['failures']=s.sql('SELECT count() AS n FROM oht.log_failures FINAL')[0]['n']
        report['status']='verifying';save()
        def stream(query):
            return urllib.request.urlopen(urllib.request.Request(s.ch,data=query.encode(),headers={'Authorization':AUTH}),timeout=180)
        hashes,counts={},{}
        with stream('SELECT source,device_id,`offset`,raw_bytes FROM oht.logs_v2 FINAL ORDER BY source,`offset` FORMAT JSONEachRow') as response:
            for line in response:
                row=json.loads(line);key=row['source'];counts[key]=counts.get(key,0)+1
                hashes.setdefault(key,hashlib.sha256()).update(f"{row['device_id']}:{row['offset']}:{row['raw_bytes']}\n".encode())
        report['identity_verified']=set(hashes)==set(expected['files']) and all(counts[k]==v['rows'] and hashes[k].hexdigest()==v['fingerprint'] for k,v in expected['files'].items())
        for c in s.connections.values():c.close()
        s.connections.clear()
        checks=[]
        for source,meta in expected['files'].items():
            for endpoint in meta['endpoints']:
                query=urllib.parse.urlencode(dict(device_id=endpoint['device'],source=source,offset=endpoint['offset']))
                status,body=s.http(s.api+'/api/v1/logs/detail?'+query)
                checks.append(status==200 and hashlib.sha256(json.loads(body)['raw'].encode()).hexdigest()==endpoint['sha256'])
        report['raw_endpoints']=dict(count=len(checks),passed=all(checks))
        columns=[row['name'] for row in s.sql('DESCRIBE TABLE oht.logs_v2') if row['default_type'] not in ('ALIAS','EPHEMERAL') and row['name'] not in ('stored_at','received_at')]
        digest=hashlib.sha256()
        with stream('SELECT hex(SHA256(toJSONString(tuple('+','.join('`'+c+'`' for c in columns)+')))) FROM oht.logs_v2 FINAL ORDER BY device_id,source,`offset` FORMAT TSVRaw') as response:
            while block:=response.read(262144):digest.update(block)
        report['content_sha256']=digest.hexdigest();report['content_columns']=columns
        # Content hashing may exceed an idle HTTP keepalive; reconnect for statistics.
        for connection in s.connections.values(): connection.close()
        s.connections.clear()
        collect_insert_metrics(s, report)
        report['runtime_stable']=not report.get('monitor_errors') and not report['insert_errors'] and all(x['pipeline_status']=='UP' for x in report['samples'])
        report['passed']=report['rows']==dict(n=expected['rows'],devices=5000) and not report['failures'] and report['identity_verified'] and all(checks)
        report['status']='complete' if report['passed'] else 'failed';save()
        if not report['passed']:raise RuntimeError('content verification failed')
    except Exception as exc:
        report['status']='failed';report['error_type']=type(exc).__name__;save();raise
    finally:
        stop.set()
        if pool is not None: pool.shutdown(wait=True,cancel_futures=True)
        for lane_stream in lane_streams: lane_stream.close()
        try:
            s.restore()
        finally:
            report['main_restored']=s.state.get('main_restored',False)
            report['jfr_present']=(s.private/'profiles/store.jfr').is_file();save()
    print(json.dumps(dict(status=report['status'],result=str(result_path))),flush=True)


def collect_insert_metrics(s, report):
    s.sql('SYSTEM FLUSH LOGS')
    report['insert_queries']=s.sql("SELECT count() AS queries,sum(written_rows) AS rows,avg(written_rows) AS mean_batch_rows,min(written_rows) AS min_batch_rows,max(written_rows) AS max_batch_rows,min(query_start_time_microseconds) AS first_start,max(event_time_microseconds) AS last_finish,sum(ProfileEvents['UserTimeMicroseconds']+ProfileEvents['SystemTimeMicroseconds'])/1000000 AS cpu_seconds FROM system.query_log WHERE type='QueryFinish' AND query_kind='Insert' AND has(tables,'oht.logs_v2')")[0]
    report['insert_errors']=s.sql("SELECT exception_code,count() AS n FROM system.query_log WHERE type IN ('ExceptionBeforeStart','ExceptionWhileProcessing') AND query_kind='Insert' GROUP BY exception_code")
    # SRV-213 C: background merge CPU is outside query_log; part_log carries it per merged part.
    try:
        report['part_events']=s.sql("SELECT event_type,count() AS parts,sum(rows) AS rows,sum(duration_ms)/1000 AS seconds,sum(ProfileEvents['UserTimeMicroseconds']+ProfileEvents['SystemTimeMicroseconds'])/1000000 AS cpu_seconds FROM system.part_log WHERE database='oht' AND table='logs_v2' AND event_type IN ('NewPart','MergeParts') GROUP BY event_type ORDER BY event_type")
    except Exception as error:
        report['part_events_error']=type(error).__name__
    if s.state.get('ch_cpu_profile_ns'):
        # Samples from query threads carry a query_id (INSERTs); background merges and others do not.
        # "self" counts the leaf frame, "inclusive" counts each distinct function once per sample.
        base=("FROM (SELECT if(query_id='','background','query') AS side,"
              "arrayDistinct(arrayMap(x->demangle(addressToSymbol(x)),trace)) AS frames,"
              "demangle(addressToSymbol(trace[1])) AS leaf FROM system.trace_log WHERE trace_type='CPU')")
        settings=' SETTINGS allow_introspection_functions=1'
        try:
            report['cpu_profile']=dict(
                period_ns=s.state['ch_cpu_profile_ns'],
                samples=s.sql('SELECT side,count() AS n '+base+' GROUP BY side'+settings),
                self=s.sql('SELECT side,leaf AS function,count() AS n '+base+' GROUP BY side,function ORDER BY n DESC LIMIT 40 BY side'+settings),
                inclusive=s.sql('SELECT side,arrayJoin(frames) AS function,count() AS n '+base+' GROUP BY side,function ORDER BY n DESC LIMIT 60 BY side'+settings))
        except Exception as error:
            report['cpu_profile_error']=type(error).__name__


def finish_metrics(name):
    # For a completed, verified load whose final statistics connection failed.
    # Only ClickHouse is reopened. No backend, Kafka, publishing or schema jobs.
    s=Stack(name); result=s.public/'result.json'
    report=json.loads(result.read_text(encoding='utf-8'))
    if not (s.state['phase']=='restored' and s.state.get('main_restored')
            and report.get('identity_verified') and report.get('raw_endpoints',{}).get('passed')
            and report.get('content_sha256') and report.get('http_start_to_commit_zero_seconds')):
        raise ValueError('load and content verification must already have finished')
    backup=s.public/'result-before-metrics-recovery.json'
    with backup.open('x',encoding='utf-8') as stream: json.dump(report,stream,indent=2)
    report['main_restored']=False;write_json(result,report)
    try:
        s.docker('stop','--time','45',*s.state['main_running'])
        s.state['phase']='metrics_reopening';s.save()
        s.compose('up','-d','--no-deps','clickhouse')
        s.ch='http://127.0.0.1:'+s.docker('port',s.run+'-clickhouse-1','8123/tcp').rsplit(':',1)[1]
        s.wait(lambda:s.sql('SELECT 1 AS n')[0]['n']==1)
        if s.sql('SELECT count() AS n FROM oht.logs_v2 FINAL')[0]['n']!=report['rows_expected']:
            raise ValueError('preserved rows changed')
        collect_insert_metrics(s,report)
        report['runtime_stable']=not report.get('monitor_errors') and not report['insert_errors'] and all(x['pipeline_status']=='UP' for x in report['samples'])
        report['passed']=report['rows']==dict(n=report['rows_expected'],devices=5000) and not report['failures']
        report['status']='complete' if report['passed'] else 'failed'
        report['metrics_recovered_without_replay']=True
        report['prior_tool_error']=report.pop('error_type',None)
    finally:
        try: s.restore()
        finally:
            report['main_restored']=s.state.get('main_restored',False)
            write_json(result,report)
    print(json.dumps(dict(status=report['status'],main_restored=report['main_restored'])),flush=True)


if __name__=='__main__':
    ap=argparse.ArgumentParser(description=__doc__)
    sub=ap.add_subparsers(dest='action',required=True)
    prep=sub.add_parser('prepare');prep.add_argument('--name',required=True);prep.add_argument('--rows',type=int,default=5_000_000)
    trial=sub.add_parser('run');trial.add_argument('--run',required=True);trial.add_argument('--input-dir',type=Path,required=True);trial.add_argument('--jar',type=Path,required=True)
    trial.add_argument('--ssd',action='store_true');trial.add_argument('--fetch-min-bytes',type=int,choices=[524288,4194304])
    trial.add_argument('--fetch-max-wait-ms',type=int,choices=[500,1000,2000])
    trial.add_argument('--senders',type=int,choices=[4,8,16],default=4)
    trial.add_argument('--ingest',choices=['java','rust'],default='java')
    trial.add_argument('--store',choices=['java','rust'],default='java')
    recovery=sub.add_parser('finish-metrics');recovery.add_argument('--run',required=True)
    args=ap.parse_args()
    if args.action=='prepare':prepare(args.name,args.rows)
    elif args.action=='run':run(args.run,args.input_dir,args.jar,args.ssd,args.fetch_min_bytes,args.fetch_max_wait_ms,args.senders,args.ingest,args.store)
    else:finish_metrics(args.run)
