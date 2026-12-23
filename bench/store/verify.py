"""STO-401: synthetic HTTP -> Kafka -> Spring writer -> ClickHouse -> Spring reader.

Requires: docker compose -p oht-store -f infra/compose.store.yml up -d --build
Creates synthetic test identities only. Does not truncate tables or delete volumes.
--restart-db briefly restarts only this Compose project's ClickHouse service.
"""
from __future__ import annotations

import argparse
import datetime as dt
import importlib.util
import json
import math
from pathlib import Path
import subprocess
import time
import urllib.parse
import uuid

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = ['docker', 'compose', '-p', 'oht-store', '-f', str(ROOT / 'infra/compose.store.yml')]
spec = importlib.util.spec_from_file_location('prototype_smoke', ROOT / 'bench/prototype/smoke.py')
smoke = importlib.util.module_from_spec(spec)
spec.loader.exec_module(smoke)


def compose(*args, data=None, check=True):
    return subprocess.run([*COMPOSE, *args], cwd=ROOT, input=data, check=check,
                          capture_output=True, text=True, encoding='utf-8', timeout=120)


def sql(query):
    # Credentials resolve inside the container; query is a positional argument, not shell code.
    return compose('exec', '-T', 'clickhouse', 'sh', '-c',
                   'exec clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --query "$1"',
                   'query', query).stdout.strip()


def literal(value):
    return "'" + value.replace('\\', '\\\\').replace("'", "\\'") + "'"


def wait_for(check, timeout=90):
    deadline = time.monotonic() + timeout
    while True:
        value = check()
        if value:
            return value
        if time.monotonic() > deadline:
            raise TimeoutError('Timed out waiting for storage/API condition')
        time.sleep(0.5)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--base-url', default='http://127.0.0.1:18080')
    ap.add_argument('--restart-db', action='store_true')
    ap.add_argument('--output', default='bench/results/STO-401/integration.json')
    a = ap.parse_args()
    report = {'at': dt.datetime.now(dt.timezone.utc).isoformat(), 'checks': [],
              'scope': 'Spring HTTP/Kafka/Java ClickHouse Client on Compose; synthetic inputs; no Fluent Bit'}

    def check(name, condition):
        report['checks'].append({'name': name, 'pass': bool(condition)})
        print(('PASS ' if condition else 'FAIL ') + name, flush=True)
        if not condition:
            raise AssertionError(name)

    def get(path):
        status, body = smoke.http('GET', a.base_url.rstrip('/') + path)
        return status, json.loads(body)

    try:
        running = compose('ps', '--status', 'running', '--services').stdout.splitlines()
        check('dedicated_stack_running', all(s in running for s in ('backend', 'clickhouse', 'kafka')))
        report['version'] = sql('SELECT version()')
        check('clickhouse_26_8', report['version'] == '26.8.34.13')
        status, health = get('/actuator/health')
        check('spring_dependencies_healthy', status == 200 and health['status'] == 'UP')
        report['health_components'] = sorted(health['components'])
        check('migration_record', sql("SELECT count() FROM oht.schema_migrations FINAL WHERE name='001-oht-logs.sql'") == '1')

        # Port 8123 is the ClickHouse service's container port, not its host mapping.
        reply = compose('exec', '-T', 'backend', 'curl', '-fsS', 'http://clickhouse:8123/ping').stdout.strip()
        check('container_dns_and_http', reply == 'Ok.')

        tag = uuid.uuid4().hex[:12]
        device = 'TEST-' + tag
        now = smoke.utc_now().replace(microsecond=123456)
        t = now - dt.timedelta(seconds=1)
        good = smoke.record(t, 'INFO', 'SYNTHETIC', 'VALID', {'message':'한글 공백 "인용"', 'value':1.0, 'zero':-0.0})
        other = smoke.record(t, 'ERROR', 'SYNTHETIC', 'ERROR', {'result':'fail','unknown':{'flag':True}})
        invalid_time = json.dumps({'time':'invalid', 'lvl':'WARN','grp':'SYNTHETIC','ev':'BAD_TIME','data':{}})
        values = [good, '{broken synthetic JSON', invalid_time, other, good]
        sources = [f'sto401-{tag}/{device}/SideLogger/SIDEA_20300101_00.jsonl'] * 4 + [f'sto401-{tag}/{device}/SideLogger/SIDEA_no_date.jsonl']
        offsets = [0, 1024, 2048, 3072, 0]
        expected = {(source, offset): raw for source,offset,raw in zip(sources,offsets,values)}
        envelopes = [{'device_id':device,'source':'/logs/'+source,'offset':offset,'collected_at':now.isoformat(),'raw':raw}
                     for (source,offset),raw in expected.items()]
        body = ('\n'.join(json.dumps(e, ensure_ascii=False) for e in envelopes) + '\n').encode('utf-8')
        params = urllib.parse.urlencode({'deviceId':device,'from':smoke.iso_s(now-dt.timedelta(minutes=2)),
                                        'to':smoke.iso_s(now+dt.timedelta(minutes=2)),'limit':100})
        path = '/api/v1/logs?' + params

        def post():
            status, reply = smoke.http('POST', a.base_url.rstrip('/')+'/api/v1/logs', body,
                                      {'Content-Type':'application/x-ndjson'})
            return status == 200 and json.loads(reply)['accepted'] == len(envelopes)

        check('kafka_accepts_fixture', post())
        page = wait_for(lambda: (lambda r: r[1] if r[0]==200 and r[1]['count']==len(expected) else None)(get(path)))
        check('java_writer_and_reader_preserve_raw', {(r['source'],r['offset']):r['raw'] for r in page['items']} == expected)
        status, summary = get('/api/v1/logs/summary?' + params)
        check('invalid_raw_is_stored', status==200 and summary['total']==5 and summary['byParseStatus']=={'INVALID':2,'VALID':3})
        check('collected_at_microseconds', all(r['collectedAt']==now.isoformat().replace('+00:00','Z') for r in page['items']))
        no_date = next(r for r in page['items'] if r['source'].endswith('SIDEA_no_date.jsonl'))
        check('unknown_file_date_keeps_identity', no_date['logType']=='UNKNOWN' and no_date['source']==sources[-1])
        invalid = next(r for r in page['items'] if r['offset']==1024)
        check('invalid_time_source_is_explicit', invalid['eventTimeSource']=='collected_at')
        row = next(r for r in page['items'] if r['offset']==0 and r['source']==sources[0])
        data = row['dataJson']
        data = json.loads(data) if isinstance(data, str) and data else data
        check('data_json_values_preserved', data == json.loads(good)['data'])
        check('data_json_preserves_negative_zero', math.copysign(1, data['zero']) == -1)
        check('missing_data_is_empty', invalid['dataJson'] in (None, ''))
        check('api_rejects_invalid_query', get('/api/v1/logs?deviceId='+device)[0]==400)

        where = 'device_id=' + literal(device)
        previous = sql('SELECT toString(max(received_at)) FROM oht.logs FINAL WHERE ' + where)
        check('replay_kafka_accepted', post())
        wait_for(lambda: sql('SELECT count() FROM oht.logs FINAL WHERE ' + where +
                            ' AND received_at > toDateTime64('+literal(previous)+",3,'UTC')") == '5')
        page = get(path)[1]
        check('replay_has_five_logical_identities', page['count']==5 and {(r['source'],r['offset']):r['raw'] for r in page['items']} == expected)

        migrations = compose('run', '--rm', '--no-deps', 'schema')
        check('migration_rerun_skips_applied_file', 'Already applied: 001-oht-logs.sql' in migrations.stdout)
        check('migration_rerun_keeps_data', sql('SELECT count() FROM oht.logs FINAL WHERE '+where)=='5')

        # Alter only an ephemeral copy of the migration in a one-off schema container.
        changed = compose('run', '--rm', '--no-deps', '--entrypoint', 'sh', 'schema', '-c',
                          'mkdir -p /tmp/changed; cp /migrations/sql/*.sql /tmp/changed/; '
                          'printf "\\n-- synthetic checksum test\\n" >> /tmp/changed/001-oht-logs.sql; '
                          "sed 's@/migrations/sql@/tmp/changed@g' /migrations/migrate.sh > /tmp/changed/run.sh; "
                          'sh /tmp/changed/run.sh', check=False)
        check('changed_applied_migration_rejected', changed.returncode!=0 and 'Previously applied migration changed' in changed.stderr)
        check('checksum_failure_keeps_data', sql('SELECT count() FROM oht.logs FINAL WHERE '+where)=='5')

        # Key stability only: the baseline has no parser_version and promises no version precedence.
        # A separate synthetic device avoids changing the API fixture above.
        reparsed = device + '-REPARSE'
        columns = 'schema_version,device_id,source,offset,log_family,log_type,collected_at,received_at,event_time,event_time_source,level,event_group,event_name,data_json,parse_status,parse_error,raw'
        selected = "schema_version,%s,source,offset,log_family,log_type,collected_at,received_at,event_time,event_time_source,level,event_group,event_name,data_json,parse_status,parse_error,raw" % literal(reparsed)
        sql('INSERT INTO oht.logs ('+columns+') SELECT '+selected+' FROM oht.logs FINAL WHERE '+where+' AND source='+literal(sources[-1]))
        selected = selected.replace('collected_at,received_at,event_time,', 'collected_at+INTERVAL 3 DAY,received_at,event_time+INTERVAL 2 DAY,')
        sql('INSERT INTO oht.logs ('+columns+') SELECT '+selected+' FROM oht.logs FINAL WHERE '+where+' AND source='+literal(sources[-1]))
        check('changed_parsed_time_keeps_one_identity', sql('SELECT count() FROM oht.logs FINAL WHERE device_id='+literal(reparsed))=='1')
        check('changed_parsed_time_keeps_one_partition', sql('SELECT uniqExact(_partition_id) FROM oht.logs WHERE device_id='+literal(reparsed))=='1')

        if a.restart_db:
            compose('restart', 'clickhouse')
            def healthy():
                try:
                    status, reply = get('/actuator/health')
                    return status==200 and reply['status']=='UP'
                except OSError:
                    return False
            wait_for(healthy)
            page = get(path)[1]
            check('restart_preserves_data_and_java_reconnects', page['count']==5 and {(r['source'],r['offset']):r['raw'] for r in page['items']} == expected)
        report['restart_db'] = a.restart_db
        report['device_id'] = device
        report['passed'] = True
    except Exception as exc:
        report['passed'] = False
        report['error'] = str(exc)
        raise
    finally:
        path = ROOT / a.output
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding='utf-8')
        print('RESULT ' + str(path), flush=True)


if __name__ == '__main__':
    main()
