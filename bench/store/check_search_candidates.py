"""Check the real search API against unmerged synthetic versions in disposable services.

The existing 200M database is never accessed. Requires the built backend JAR,
ClickHouse 26.8.34.13 and the existing qa910-backend-runtime:local image.
"""
from __future__ import annotations
import json
import subprocess
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

from benchmark_native_scale import identity, order_key, scalar_match, string_values

ROOT = Path(__file__).resolve().parents[2]


def main():
    run = 'sto403-search-check-' + uuid.uuid4().hex[:10]
    private = ROOT / 'data/scratch/STO-403' / run
    private.mkdir(parents=True)
    report_path = ROOT / 'bench/results/STO-403' / (run + '.json')
    report = {'run': run, 'checks': [], 'passed': False, 'cleanup_complete': False}
    services = []
    network_created = False

    def docker(*args, stdin=None, check=True):
        p = subprocess.run(['docker', *args], input=stdin, capture_output=True, text=True,
                           encoding='utf-8', timeout=120)
        if check and p.returncode:
            (private / 'docker-error.txt').write_text(p.stdout + p.stderr, encoding='utf-8')
            raise RuntimeError('disposable docker command failed')
        return p.stdout.strip()

    def check(name, passed):
        report['checks'].append({'name': name, 'passed': bool(passed)})
        if not passed:
            raise AssertionError(name)

    def http(url, value=None):
        req = urllib.request.Request(url, data=None if value is None else json.dumps(value).encode(),
                                     headers={'Content-Type': 'application/json'})
        try:
            with urllib.request.urlopen(req, timeout=50) as response:
                return json.load(response)
        except urllib.error.HTTPError as error:
            (private / 'http-error.json').write_bytes(error.read())
            raise RuntimeError('HTTP_' + str(error.code)) from None

    ch_name, api_name = run + '-ch', run + '-api'
    try:
        docker('network', 'create', run)
        network_created = True
        mounts = []
        for source, target in [('infra/clickhouse/init', '/migrations/sql'),
                               ('infra/clickhouse/migrate.sh', '/migrations/migrate.sh'),
                               ('infra/clickhouse/validate-baseline.sql', '/migrations/validate-baseline.sql')]:
            mounts += ['--mount', f'type=bind,source={ROOT / source},target={target},readonly']
        docker('run', '-d', '--name', ch_name, '--network', run, '--network-alias', 'search-ch', '--memory', '1g',
               '-e', 'CLICKHOUSE_HOST=127.0.0.1', '-e', 'CLICKHOUSE_USER=oht', '-e', 'CLICKHOUSE_PASSWORD=synthetic-local',
               *mounts, 'clickhouse/clickhouse-server:26.8.34.13')
        services.append(ch_name)

        def sql(text, check=True):
            return docker('exec', '-i', ch_name, 'clickhouse-client', '--user', 'oht', '--password', 'synthetic-local',
                          '--async_insert=0', '--multiquery', stdin=text, check=check)

        deadline = time.monotonic() + 60
        while sql('SELECT 1', check=False) != '1':
            if time.monotonic() >= deadline:
                raise TimeoutError('isolated ClickHouse startup')
            time.sleep(.3)
        docker('exec', ch_name, 'sh', '/migrations/migrate.sh')
        sql('SYSTEM STOP MERGES oht.logs_v2; SYSTEM STOP MERGES oht.log_failures;')

        base = '2030-01-01T00:00:'
        latest = {}

        def record(offset, second, text='needle', **data):
            at = base + f'{second:02}.000Z'
            device = 'SYNTHETIC-' + str(offset % 2)
            source = f'synthetic/{device}/SideLogger/SIDEA_20300101.jsonl'
            body = {'message': text, 'phase': 'ready', 'core_heat': offset, **data}
            raw = json.dumps({'time': at, 'lvl': 'INFO', 'grp': 'QA', 'ev': 'SYNTHETIC', 'data': body}, ensure_ascii=False)
            row = dict(schema_version=1, device_id=device, source=source, offset=offset,
                       log_family='OHT', log_type='JSON', collected_at='2030-01-01 00:00:00.000000',
                       received_at='2030-01-01 00:00:00.000', event_time=at.replace('T', ' ').removesuffix('Z'),
                       event_time_source='RAW', level='INFO', event_group='QA', event_name='SYNTHETIC',
                       parse_status='VALID', parse_error='', shape='synthetic search-only fixture',
                       raw_input=raw, data_input=json.dumps(body, ensure_ascii=False))
            return row

        def insert(batch):
            for row in batch:
                latest[(row['device_id'], row['source'], row['offset'])] = row
            for table in ('logs_v2', 'log_failures'):
                rows = batch
                if table == 'log_failures':
                    rows = [{**{k: v for k, v in r.items() if k not in ('shape', 'raw_input', 'data_input')},
                             'raw': r['raw_input'], 'data_json': r['data_input'], 'failure_reason': 'SYNTHETIC'} for r in batch]
                columns = ','.join('`' + k + '`' for k in rows[0])
                sql('INSERT INTO oht.' + table + ' (' + columns + ') FORMAT JSONEachRow\n'
                    + '\n'.join(json.dumps(r, ensure_ascii=False) for r in rows))

        insert([record(i, min(58, 10 + i)) for i in range(1, 21)])
        # Reparse timestamps in both directions; invalidate old matches, move out of period,
        # and retain many identical physical keys at a candidate LIMIT boundary.
        insert([record(1, 57), record(2, 1), record(3, 58, 'other'), record(4, 5),
                record(5, 50, 'literal%_ slash\\ 한국어', phase=True), record(6, 50, phase=False),
                record(7, 50, phase=None), record(8, 50, phase='false'), record(9, 50, phase=True)])
        insert([record(10, 59), record(11, 59), record(12, 59)])
        changed_type = record(13, 51)
        changed_type['event_name'] = 'REPARSED'
        insert([changed_type])
        # More than 128 physical rows at the same timestamp exercise the real candidate boundary.
        for _ in range(50):
            insert([record(10, 59), record(11, 59), record(12, 59)])
        check('physical_duplicates_preserved', int(sql('SELECT count() FROM oht.logs_v2')) > int(sql('SELECT count() FROM oht.logs_v2 FINAL')))
        check('logical_identity_count', int(sql('SELECT count() FROM oht.logs_v2 FINAL')) == len(latest))

        jar = ROOT / 'backend/build/libs/log-collector-0.0.1-SNAPSHOT.jar'
        if not jar.is_file():
            jars = [p for p in (ROOT / 'backend/build/libs').glob('*.jar') if not p.name.endswith('-plain.jar')]
            if len(jars) != 1:
                raise RuntimeError('ambiguous backend JAR')
            jar = jars[0]
        docker('run', '-d', '--name', api_name, '--network', run, '--memory', '768m', '-p', '127.0.0.1::8080',
               '--mount', f'type=bind,source={jar},target=/app/app.jar,readonly', '--entrypoint', 'java',
               '-e', 'SPRING_PROFILES_ACTIVE=api', '-e', 'OHT_STORE_CLICKHOUSE_URL=http://search-ch:8123',
               '-e', 'OHT_STORE_CLICKHOUSE_USER=oht', '-e', 'OHT_STORE_CLICKHOUSE_PASSWORD=synthetic-local',
               '-e', 'OHT_STORE_CLICKHOUSE_TABLE=logs_v2', '-e', 'SPRING_KAFKA_ADMIN_AUTO_CREATE=false',
               'qa910-backend-runtime:local', '-Xmx384m', '-jar', '/app/app.jar')
        services.append(api_name)
        address = 'http://' + docker('port', api_name, '8080/tcp').splitlines()[0]
        deadline = time.monotonic() + 90
        while True:
            try:
                if http(address + '/actuator/health/liveness')['status'] == 'UP':
                    break
            except (OSError, ValueError, RuntimeError):
                if time.monotonic() >= deadline:
                    raise TimeoutError('isolated API startup')
                time.sleep(.5)

        def expected(request):
            found = []
            for key, row in latest.items():
                at = row['event_time'].replace(' ', 'T') + 'Z'
                body = json.loads(row['data_input'])
                r = {'device_id': key[0], 'source': key[1], 'offset': key[2], 'event_time': at}
                r['type'] = row['event_group'] + '/' + row['event_name']
                r['search_text'] = ' '.join(string_values(body))
                if not request['from'] <= at < request['to']:
                    continue
                if request.get('device_ids') and key[0] not in request['device_ids']:
                    continue
                if request.get('types') and r['type'] not in request['types']:
                    continue
                if request.get('text') is not None and request['text'] not in ' '.join(string_values(body)):
                    continue
                if any(not scalar_match(body.get(c['path']), c) for c in request.get('data', [])):
                    continue
                found.append(r)
            return sorted(found, key=order_key, reverse=True)

        cases = [{}, {'text': 'needle'}, {'text': 'n'}, {'text': 'ne'}, {'text': 'ABSENT_SYNTHETIC'},
                 {'text': '%_'}, {'text': '\\'}, {'text': '한국'}, {'device_ids': ['SYNTHETIC-0']},
                 {'types': ['QA/SYNTHETIC']}, {'types': ['QA/REPARSED']},
                 {'data': [{'path': 'phase', 'op': '=', 'value': True}]},
                 {'data': [{'path': 'phase', 'op': '=', 'value': False}]},
                 {'data': [{'path': 'phase', 'op': '!=', 'value': True}]},
                 {'data': [{'path': 'core_heat', 'op': '>=', 'value': 7}]}]
        requests = 0
        for failed in (False, True):
            endpoint = '/api/v1/logs/failures/search' if failed else '/api/v1/logs/search'
            for i, case in enumerate(cases):
                for limit in (1, 2, 5, 50, 500):
                    q = {'from': base + '04.000Z', 'to': base + '59.001Z', 'limit': limit, **case}
                    oracle = expected(q)
                    found = []
                    for page_number in range(len(latest) + 2):
                        page = http(address + endpoint, q)
                        requests += 1
                        found.extend(page['rows'])
                        if not page['next_cursor']:
                            break
                        q['cursor'] = page['next_cursor']
                    else:
                        raise AssertionError('cursor did not finish')
                    passed = [order_key(r) for r in found] == [order_key(r) for r in oracle]
                    passed = passed and all(a['type'] == b['type'] and a['search_text'] == b['search_text']
                                            for a, b in zip(found, oracle))
                    if not passed:
                        (private / 'mismatch.json').write_text(json.dumps({'query': q, 'actual': found, 'expected': oracle}, ensure_ascii=False), encoding='utf-8')
                    check(f'{"failure" if failed else "normal"}_{i}_limit{limit}', passed)
        report['http_requests'] = requests
        report['logical_rows_per_table'] = len(latest)
        report['passed'] = all(c['passed'] for c in report['checks'])
        print(json.dumps({'passed': report['passed'], 'checks': len(report['checks']), 'http_requests': requests}), flush=True)
    finally:
        for name in services:
            (private / (name + '.log')).write_text(docker('logs', name, check=False), encoding='utf-8')
        for name in reversed(services):
            docker('rm', '-f', '-v', name, check=False)
        if network_created:
            docker('network', 'rm', run, check=False)
        report['cleanup_complete'] = all(not docker('ps', '-aq', '--filter', 'name=^/' + name + '$') for name in services)
        report_path.write_text(json.dumps(report, indent=2), encoding='utf-8')
        print(json.dumps({'report': str(report_path.relative_to(ROOT)), 'cleanup_complete': report['cleanup_complete']}), flush=True)


if __name__ == '__main__':
    main()
