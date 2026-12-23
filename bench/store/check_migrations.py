"""Check baseline adoption/rejection in a disposable ClickHouse container, without host ports."""
import json
from pathlib import Path
import re
import subprocess
import time
import uuid

ROOT = Path(__file__).resolve().parents[2]
IMAGE = 'clickhouse/clickhouse-server:26.8.34.13'


def run(*args, check=True):
    return subprocess.run(list(args), check=check, capture_output=True, text=True,
                          encoding='utf-8', timeout=90)


def main():
    name = 'oht-store-migration-test-' + uuid.uuid4().hex[:8]
    report = {'image':IMAGE,'checks':[],'container_removed':False}
    created = False
    def sql(query):
        return run('docker','exec',name,'clickhouse-client','--user','oht','--password','synthetic-local',
                   '--async_insert=0','--multiquery','--query',query).stdout.strip()
    def migrate():
        return run('docker','exec',name,'sh','/migrations/migrate.sh',check=False)
    def check(label, value):
        report['checks'].append({'name':label,'pass':bool(value)})
        print(('PASS ' if value else 'FAIL ') + label,flush=True)
        if not value:
            raise AssertionError(label)
    try:
        mounts = []
        for src,dst in [('infra/clickhouse/migrate.sh','/migrations/migrate.sh'),
                        ('infra/clickhouse/init','/migrations/sql'),
                        ('infra/clickhouse/validate-baseline.sql','/migrations/validate-baseline.sql')]:
            mounts.extend(['--mount',f'type=bind,source={ROOT / src},target={dst},readonly'])
        run('docker','run','-d','--name',name,'--network','none','--memory','1g',
            '-e','CLICKHOUSE_HOST=127.0.0.1','-e','CLICKHOUSE_USER=oht','-e','CLICKHOUSE_PASSWORD=synthetic-local',
            *mounts,IMAGE)
        created = True
        deadline = time.monotonic()+60
        while True:
            try:
                sql('SELECT 1')
                break
            except subprocess.CalledProcessError:
                if time.monotonic()>deadline:
                    raise
                time.sleep(1)
        baseline = (ROOT/'infra/clickhouse/init/001-oht-logs.sql').read_text(encoding='utf-8')
        # Existing, populated prototype table without a migration ledger.
        sql(baseline)
        sql("INSERT INTO oht.logs (device_id,source,offset,raw) VALUES ('TEST-MIGRATION','synthetic/legacy',0,'synthetic raw')")
        result = migrate()
        check('adopt_existing_baseline', result.returncode==0)
        check('adoption_preserves_existing_row', sql("SELECT raw FROM oht.logs FINAL WHERE device_id='TEST-MIGRATION'")=='synthetic raw')
        migration_count = len(list((ROOT/'infra/clickhouse/init').glob('*.sql')))
        check('adoption_records_once', sql('SELECT count() FROM oht.schema_migrations FINAL')==str(migration_count))

        variants = {
            'wrong_engine': baseline.replace('ENGINE = ReplacingMergeTree','ENGINE = MergeTree'),
            'wrong_sorting_key': baseline.replace('ORDER BY (device_id, source, `offset`)','ORDER BY (device_id, event_time, source, `offset`)'),
            'wrong_column_type': re.sub(r'parse_error\s+String,','parse_error UInt8,',baseline),
        }
        for label, ddl in variants.items():
            if ddl == baseline:
                raise AssertionError('Fixture did not alter baseline: '+label)
            # Only this newly created, disposable container is reachable by this function.
            sql('DROP DATABASE oht SYNC')
            sql(ddl)
            result = migrate()
            check(label+'_rejected', result.returncode!=0 and 'STO-401 baseline' in result.stderr)
            check(label+'_not_recorded_as_applied', sql('SELECT count() FROM oht.schema_migrations FINAL')=='0')
        report['passed'] = True
    except Exception as exc:
        report['passed'] = False
        report['error'] = str(exc)
        raise
    finally:
        if created:
            cleanup = run('docker','rm','-f','-v',name,check=False)
            report['container_removed'] = cleanup.returncode==0
        output = ROOT/'bench/results/STO-401/migrations.json'
        output.parent.mkdir(parents=True,exist_ok=True)
        output.write_text(json.dumps(report,indent=2),encoding='utf-8')
        print('RESULT '+str(output),flush=True)


if __name__ == '__main__':
    main()
