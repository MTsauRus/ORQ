"""Seed synthetic logs directly into ClickHouse, then check real SQL and Spring reads.

No Kafka/ingest writes or service lifecycle changes. Keeps all existing data.
Defaults: 1M rows, 100 devices, a fixed UTC day, 512-byte raw, five sequential reads/case.
This measures this synthetic workload, not production capacity or the ingest pipeline.
"""
from __future__ import annotations

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import datetime as dt
import json
import os
from pathlib import Path
import statistics
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parents[2]
BASE = dt.datetime(2030, 1, 1, tzinfo=dt.timezone.utc)
BASE_MS = int(BASE.timestamp() * 1000)
DAY_MS = 86400000


def request(url, body=None, headers=None):
    started = time.perf_counter()
    req = urllib.request.Request(url, data=body, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=90) as reply:
            content = reply.read()
            return content, (time.perf_counter() - started) * 1000, dict(reply.headers)
    except urllib.error.HTTPError as exc:
        # Do not include response bodies in results: another run may use private data.
        raise RuntimeError(f'HTTP {exc.code} on {urllib.parse.urlsplit(url).path}') from None


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--rows', type=int, default=1_000_000)
    ap.add_argument('--devices', type=int, default=100)
    ap.add_argument('--batch', type=int, default=100_000)
    ap.add_argument('--repeats', type=int, default=5)
    ap.add_argument('--api', default='http://127.0.0.1:18080')
    ap.add_argument('--clickhouse', default='http://127.0.0.1:18123')
    ap.add_argument('--run', default='BULK-' + uuid.uuid4().hex[:10])
    ap.add_argument('--query-only', action='store_true')
    ap.add_argument('--output', default='bench/results/STO-401/bulk-query.json')
    a = ap.parse_args()
    if not (1 <= a.devices <= 1000 and a.rows >= a.devices and 1 <= a.batch <= 100_000 and a.repeats >= 1):
        ap.error('Require rows >= devices, devices 1..1000, batch 1..100000, repeats >= 1')
    if not a.run.isascii() or not all(c.isalnum() or c in '-_' for c in a.run) or not 1 <= len(a.run) <= 48:
        ap.error('--run must contain 1..48 ASCII letters, digits, hyphens or underscores')
    if a.rows > 2**53 // DAY_MS:
        ap.error('Row count exceeds this fixture generator limit')
    common = {'run':a.run, 'rows':a.rows, 'devices':a.devices, 'base_ms':BASE_MS}
    headers = {'X-ClickHouse-User':os.environ.get('OHT_CLICKHOUSE_USER','oht'),
               'X-ClickHouse-Key':os.environ.get('OHT_CLICKHOUSE_PASSWORD','oht_local_dev')}
    report = {'at':dt.datetime.now(dt.timezone.utc).isoformat(), 'run':a.run,
              'scope':'Direct synthetic ClickHouse INSERT SELECT and real Spring GET; no ingest/Kafka load',
              'fixture':{'rows':a.rows,'devices':a.devices,'day':'2030-01-01 UTC','raw_bytes':512,
                         'types':9,'batch':a.batch,'highly_regular_synthetic_data':True},
              'checks':[], 'queries':[], 'passed':False}
    predicate = 'startsWith(device_id, concat({run:String}, \'-\'))'

    def sql(statement, **params):
        args = {'default_format':'JSONEachRow','max_threads':2,'max_memory_usage':805306368,
                'max_execution_time':60,'use_query_cache':0}
        args.update({'param_'+k:str(v) for k,v in (common | params).items()})
        body, elapsed, response_headers = request(a.clickhouse + '/?' + urllib.parse.urlencode(args),
                                                statement.encode(), headers)
        rows = [json.loads(line) for line in body.decode().splitlines() if line.strip()]
        summary = json.loads(response_headers.get('X-ClickHouse-Summary','{}'))
        return rows, elapsed, summary

    def check(name, ok):
        report['checks'].append({'name':name,'pass':bool(ok)})
        if not ok:
            raise AssertionError(name)
        print('PASS '+name, flush=True)

    def measure(name, fn, validate):
        samples=[]; summaries=[]
        for _ in range(a.repeats):
            value, ms, summary = fn()
            if not validate(value):
                raise AssertionError('Unexpected query result: '+name)
            samples.append(round(ms,3)); summaries.append(summary)
        result={'name':name,'requests':len(samples),'errors':0,'first_ms':samples[0],
                'median_ms':round(statistics.median(samples),3),'max_ms':max(samples),
                'samples_ms':samples}
        if any(summaries): result['response_metadata']=summaries
        report['queries'].append(result)
        print(f'QUERY {name}: median={result["median_ms"]}ms max={result["max_ms"]}ms',flush=True)
        return result

    def api(path, device, start=0, end=DAY_MS, limit=100):
        stamp=lambda ms:(BASE+dt.timedelta(milliseconds=ms)).isoformat().replace('+00:00','Z')
        url=a.api.rstrip('/')+path+'?'+urllib.parse.urlencode({
            'deviceId':f'{a.run}-{device:04d}','from':stamp(start),'to':stamp(end),'limit':limit})
        body, elapsed, _=request(url)
        return json.loads(body),elapsed,{'response_bytes':len(body)}

    def expected_indices(device, start=0, end=DAY_MS):
        return [n for n in range(device,a.rows,a.devices) if start <= n*DAY_MS//a.rows < end]

    def valid_page(page, indices, limit):
        items=page['items']; selected=indices[:limit]
        if page['count']!=len(selected) or len(items)!=len(selected): return False
        for item,n in zip(items,selected):
            raw=json.loads(item['raw']); data=item['dataJson']
            if isinstance(data, str): data=json.loads(data)
            if (not isinstance(data,dict) or data['seq']!=n or raw['data']!=data or len(item['raw'].encode())!=512
                    or dt.datetime.fromisoformat(raw['time'])!=dt.datetime.fromisoformat(item['eventTime'])
                    or raw['lvl']!=item['level']
                    or item['offset']!=(n//a.devices//9)*513): return False
        return True

    try:
        report['version']=sql('SELECT version() AS version')[0][0]['version']
        before=int(sql('SELECT count() AS n FROM oht.logs FINAL WHERE '+predicate)[0][0]['n'])
        check('run_is_complete' if a.query_only else 'new_run_has_no_existing_rows', before==a.rows if a.query_only else before==0)
        if not a.query_only:
            seed=(Path(__file__).with_name('seed.sql')).read_text(encoding='utf-8')
            started=time.perf_counter(); batches=[]
            for offset in range(0,a.rows,a.batch):
                size=min(a.batch,a.rows-offset)
                _,ms,_=sql(seed,start=offset,batch=size)
                batches.append({'start':offset,'rows':size,'milliseconds':round(ms,3)})
                print(f'INSERT {offset+size}/{a.rows}',flush=True)
            elapsed=time.perf_counter()-started
            report['load']={'seconds':round(elapsed,3),'rows_per_second':round(a.rows/elapsed),
                            'method':'ClickHouse server-side synthetic INSERT SELECT; not client ingestion throughput',
                            'batches':batches}
        count=sql('SELECT count() AS n, uniqExact(tuple(device_id,source,offset)) AS identities, '
                  'min(length(raw)) AS min_raw_bytes, max(length(raw)) AS max_raw_bytes '
                  'FROM oht.logs FINAL WHERE '+predicate)[0][0]
        check('expected_rows_and_unique_identities',int(count['n'])==a.rows and int(count['identities'])==a.rows)
        check('fixed_raw_length',int(count['min_raw_bytes'])==512 and int(count['max_raw_bytes'])==512)
        report['verified_rows']=int(count['n'])
        # Independent fixture counts, not counts returned by the target query itself.
        expected_levels=Counter('ERROR' if (n//a.devices)%100<2 else 'WARN' if (n//a.devices)%100<7 else 'INFO' for n in range(a.rows))
        for device in sorted({0,a.devices//2,a.devices-1}):
            indices=expected_indices(device)
            measure(f'api_list_device_{device}_24h_100',lambda d=device:api('/api/v1/logs',d),
                    lambda page,ns=indices:valid_page(page,ns,100))
            measure(f'api_summary_device_{device}_24h',lambda d=device:api('/api/v1/logs/summary',d),
                    lambda page,n=len(indices):page['total']==n and page['byParseStatus']=={'VALID':n})
        middle=expected_indices(0,12*3600000,13*3600000)
        measure('api_list_middle_hour_500',lambda:api('/api/v1/logs',0,12*3600000,13*3600000,500),
                lambda page:valid_page(page,middle,500))
        measure('sql_levels_all_devices',lambda:sql('SELECT level,count() AS n FROM oht.logs FINAL WHERE '+predicate+' GROUP BY level'),
                lambda rows:{r['level']:int(r['n']) for r in rows}==dict(expected_levels))
        carrier_count=len(range(42,a.rows,997))
        measure('sql_carrier_exact_all_devices',lambda:sql('SELECT count() AS n FROM oht.logs FINAL WHERE '+predicate+
                " AND JSONExtractString(data_json,'carrier_id')='CARRIER-0042'"),lambda rows:int(rows[0]['n'])==carrier_count)
        recovery_count=sum(1 for n in range(a.rows) if (n//a.devices)%17==0)
        measure('sql_message_contains_all_devices',lambda:sql('SELECT count() AS n FROM oht.logs FINAL WHERE '+predicate+
                " AND position(JSONExtractString(data_json,'message'),'recovery')>0"),lambda rows:int(rows[0]['n'])==recovery_count)
        measure('sql_minute_trend_all_devices',lambda:sql('SELECT toStartOfMinute(event_time) AS minute,count() AS n FROM oht.logs FINAL WHERE '+predicate+' GROUP BY minute'),
                lambda rows:sum(int(r['n']) for r in rows)==a.rows and len(rows)==min(1440,a.rows))
        # A bounded mixed-device burst. No sustained/max-capacity claim is made.
        def concurrent_read(i):
            d=i%a.devices; value,ms,_=api('/api/v1/logs',d)
            if not valid_page(value,expected_indices(d),100): raise AssertionError('Concurrent API mismatch')
            return ms
        start=time.perf_counter()
        with ThreadPoolExecutor(max_workers=4) as pool:
            times=list(pool.map(concurrent_read,range(20)))
        report['concurrent_api']={'workers':4,'requests':20,'errors':0,
            'seconds':round(time.perf_counter()-start,3),'median_ms':round(statistics.median(times),3),
            'max_ms':round(max(times),3),'samples_ms':[round(x,3) for x in times]}
        check('concurrent_api_reads_match',len(times)==20)
        report['table_storage']=sql("SELECT sum(rows) AS physical_rows,sum(bytes_on_disk) AS bytes_on_disk,count() AS active_parts "
                                    "FROM system.parts WHERE database='oht' AND table='logs' AND active")[0][0]
        report['sample_api_url']=a.api+'/api/v1/logs?'+urllib.parse.urlencode({'deviceId':a.run+'-0000','from':'2030-01-01T00:00:00Z','to':'2030-01-02T00:00:00Z','limit':100})
        report['passed']=True
    except Exception as exc:
        report['error']=str(exc)
        raise
    finally:
        output=ROOT/a.output
        output.parent.mkdir(parents=True,exist_ok=True)
        output.write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
        print('RESULT '+str(output),flush=True)


if __name__=='__main__':
    main()
