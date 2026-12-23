"""Verify the native JSON/search schema with synthetic rows in an isolated container.

Run: uv run --no-project python bench/store/check_native_schema.py
No existing container/database, host port, corporate log or credential is used.
"""
import json
from pathlib import Path
import subprocess
import time
import uuid

ROOT = Path(__file__).resolve().parents[2]
IMAGE = 'clickhouse/clickhouse-server:26.8.34.13'
INDEXES = sorted(['st_ng2', 'err_ngrams', 'rsn_ngrams', 'method_eq', 'carrier_ng',
                  'port_ng', 'et_minmax', 'err_minmax', 'alarm_minmax', 'type_set',
                  'level_set', 'st_minmax'])  # 008 (DSH-501)


def run(*args, check=True, stdin=None):
    return subprocess.run(list(args), input=stdin, check=check, capture_output=True,
                          text=True, encoding='utf-8', timeout=90)


def main():
    name = 'oht-native-schema-test-' + uuid.uuid4().hex[:8]
    report = {'image': IMAGE, 'checks': [], 'container_removed': False}
    created = False

    def sql(query, check=True):
        return run('docker', 'exec', '-i', name, 'clickhouse-client', '--user', 'oht',
                   '--password', 'synthetic-local', '--async_insert=0', '--output_format_json_quote_64bit_integers=0', '--multiquery',
                   check=check, stdin=query)

    def value(query):
        return sql(query).stdout.strip()

    def check(label, passed, detail=None):
        report['checks'].append({'name': label, 'pass': bool(passed), 'detail': detail})
        print(('PASS ' if passed else 'FAIL ') + label, flush=True)
        if not passed:
            raise AssertionError(label + (': ' + str(detail) if detail is not None else ''))

    def rows(query):
        return [json.loads(row) for row in value(query + ' FORMAT JSONEachRow').splitlines()]

    def insert(items, table='logs_v2'):
        cols = ','.join('`' + key + '`' for key in items[0])
        sql('INSERT INTO oht.' + table + ' (' + cols + ') FORMAT JSONEachRow\n'
            + '\n'.join(json.dumps(row, ensure_ascii=False) for row in items))

    def record(offset, body, **changes):
        data_input = json.dumps(body, ensure_ascii=False, separators=(',', ':'))
        raw = '{"time":"2030-01-01T00:00:00.000Z","lvl":"INFO","grp":"TEST","ev":"SAMPLE","data":' + data_input + '}'
        row = dict(schema_version=1, device_id='SYNTHETIC-001',
                   source='synthetic/SYNTHETIC-001/SideLogger/SIDEA_20300101.jsonl', offset=offset,
                   log_family='OHT', log_type='JSON', collected_at='2030-01-01 00:00:00.123456',
                   received_at='2030-01-01 00:00:01.000', event_time='2030-01-01 00:00:00.000',
                   event_time_source='RAW', level='INFO', event_group='TEST', event_name='SAMPLE',
                   parse_status='VALID', parse_error='', shape='synthetic DDL fixture; codec verified separately',
                   raw_input=raw, data_input=data_input)
        row.update(changes)
        return row

    try:
        mounts = []
        for src, dst in [('infra/clickhouse/migrate.sh', '/migrations/migrate.sh'),
                         ('infra/clickhouse/init', '/migrations/sql'),
                         ('infra/clickhouse/validate-baseline.sql', '/migrations/validate-baseline.sql')]:
            mounts.extend(['--mount', f'type=bind,source={ROOT / src},target={dst},readonly'])
        run('docker', 'run', '-d', '--name', name, '--network', 'none', '--memory', '1g',
            '-e', 'CLICKHOUSE_HOST=127.0.0.1', '-e', 'CLICKHOUSE_USER=oht',
            '-e', 'CLICKHOUSE_PASSWORD=synthetic-local', *mounts, IMAGE)
        created = True
        deadline = time.monotonic() + 60
        while sql('SELECT 1', check=False).returncode:
            if time.monotonic() > deadline:
                raise TimeoutError('Disposable ClickHouse did not become ready')
            time.sleep(1)
        report['version'] = value('SELECT version()')
        # Adopting the old schema must preserve its data; only the isolated container is used.
        sql((ROOT / 'infra/clickhouse/init/001-oht-logs.sql').read_text(encoding='utf-8'))
        sql("INSERT INTO oht.logs (device_id,source,offset,raw) VALUES ('SYNTHETIC-LEGACY','synthetic/legacy',0,'preserved synthetic old row')")
        migration = run('docker', 'exec', name, 'sh', '/migrations/migrate.sh', check=False)
        check('migrations_apply', migration.returncode == 0, migration.stderr)
        check('old_table_preserved', value("SELECT raw FROM oht.logs FINAL") == 'preserved synthetic old row')
        count = len(list((ROOT / 'infra/clickhouse/init').glob('*.sql')))
        check('migration_ledger', value('SELECT count() FROM oht.schema_migrations FINAL') == str(count))
        check('migration_idempotent', run('docker', 'exec', name, 'sh', '/migrations/migrate.sh', check=False).returncode == 0)
        check('ten_documented_indexes', sorted(value("SELECT name FROM system.data_skipping_indices WHERE database='oht' AND table='logs_v2' FORMAT TSV").splitlines()) == INDEXES)
        columns = {row['name']: row for row in rows("SELECT name,type,default_kind FROM system.columns WHERE database='oht' AND table='logs_v2'")}
        check('input_and_compatibility_columns_not_stored',
              all(columns[c]['default_kind'] == 'EPHEMERAL' for c in ['raw_input', 'data_input'])
              and all(columns[c]['default_kind'] == 'ALIAS' for c in ['raw', 'data_json', 'grp']))
        check('data_native_materialized', columns['data']['type'].startswith('JSON(') and columns['data']['default_kind'] == 'MATERIALIZED')
        check('stable_identity', value("SELECT engine,partition_key,sorting_key FROM system.tables WHERE database='oht' AND name='logs_v2' FORMAT JSONEachRow") ==
              '{"engine":"ReplacingMergeTree","partition_key":"","sorting_key":"device_id, event_time, source, offset"}')
        # STO-406 migration 006: every stored column has an explicit codec (decision 0032).
        codecs = dict(line.split('\t') for line in value(
            "SELECT name, compression_codec FROM system.columns WHERE database='oht' AND table='logs_v2' "
            "AND default_kind NOT IN ('ALIAS','EPHEMERAL') FORMAT TSV").splitlines())
        def expected_codec(c):
            if c in ('offset', 'collected_at', 'received_at', 'event_time'): return 'CODEC(Delta(8), ZSTD(1))'
            if c == 'raw_bytes': return 'CODEC(T64, ZSTD(1))'
            if c in ('data', 'search_text'): return 'CODEC(ZSTD(3))'
            return 'CODEC(ZSTD(1))'
        check('column_codecs', len(codecs) == 32 and all(v == expected_codec(k) for k, v in codecs.items()), codecs)
        sql('SYSTEM STOP MERGES oht.logs_v2')

        body = dict(mth='SyntheticMethod', result='fail', err='escaped "needle"', reason='한글 사유',
                    carrier='SYN-CRR-17', port_id='SYN-PORT-2', node=42, name='Synthetic alarm', code=9001,
                    key_should_not_match='plain value', path='C:\\synthetic\\x', literal='100%_done',
                    nested={'x': 'nested string', 'n': 17}, values=['array string', None], flag=True,
                    negative_zero=-0.0, float_one=1.0, integer=9007199254740991, null_key=None)
        first = record(1, body, event_group='ALM', event_name='ALARM')
        insert([first])
        got = rows("SELECT method,result,is_error,err_text,reason,carrier_id,port_id,node,alarm_code,alarm_name,logger,type,search_text,toJSONString(data) AS native_json,data_json,raw,raw_bytes FROM oht.logs_v2 FINAL WHERE offset=1")[0]
        check('promoted_search_columns',
              [got[k] for k in ['method','result','is_error','err_text','reason','carrier_id','port_id','node','alarm_code','alarm_name','logger','type']] ==
              ['SyntheticMethod','fail',1,'escaped "needle"','한글 사유','SYN-CRR-17','SYN-PORT-2',42,9001,'Synthetic alarm','SIDEA','ALM/ALARM'])
        native = json.loads(got['native_json'])
        check('promoted_keys_skipped', not any(k in native for k in ['mth','result','err','reason','carrier_id','carrier','port_id','node','name']))
        check('native_nested_values', native['nested'] == body['nested'] and native['values'] == body['values'], native)
        check('raw_not_stored_and_byte_count', got['raw'] == '' and int(got['raw_bytes']) == len(first['raw_input'].encode('utf-8')))
        check('search_values_unescaped', all(s in got['search_text'] for s in ['escaped "needle"', '한글 사유', 'C:\\synthetic\\x', 'nested string', 'array string']))
        check('search_excludes_keys_numbers_booleans', all(s not in got['search_text'] for s in ['key_should_not_match', '9007199254740991', 'true', 'null_key']))
        check('compatibility_alias_json', json.loads(got['data_json'])['mth'] == body['mth'])
        report['compatibility_alias_numeric_output'] = got['data_json']
        check('no_physical_input_or_raw_columns', value("SELECT count() FROM system.parts_columns WHERE database='oht' AND table='logs_v2' AND active AND column IN ('raw_input','data_input','raw','data_json')") == '0')

        # These observations determine codec rejection rules. They are not claims of universal JSON support.
        probe_bodies = [dict(dotted={'a.b': 'literal dot'}, empty={'': 'empty key'}),
                        dict(mixed=[9007199254740991, 1.5, -0.0], null_only=None, empty_obj={}, empty_arr=[]),
                        dict(seq=['x', 17, None, True, {'inner': 'object'}]),
                        dict(mixed=[9007199254740993, 1.5], bool_int=[1, True], bool_string=['x', True],
                             number_string=['x', 17], nested_empty=[{}, None, []]),
                        dict(nested_numeric=[[9007199254740993], [1.5]],
                             object_numeric=[{'n':9007199254740993}, {'n':1.5}])]
        insert([record(10 + i, body) for i, body in enumerate(probe_bodies)])
        report['native_json_observations'] = rows("SELECT offset,toJSONString(data) AS native_json FROM oht.logs_v2 FINAL WHERE offset>=10 AND offset<20 ORDER BY offset")
        report['numeric_types'] = rows("SELECT dynamicType(data.negative_zero) AS negative_zero_type,dynamicType(data.float_one) AS float_one_type,toJSONString(data.negative_zero) AS negative_zero_json,toJSONString(data.integer) AS integer_json FROM oht.logs_v2 FINAL WHERE offset=1")
        print('NATIVE_JSON_OBSERVATIONS ' + json.dumps(report['native_json_observations'], ensure_ascii=False), flush=True)
        print('NUMERIC_TYPES ' + json.dumps(report['numeric_types']), flush=True)

        # One part per identity update: FINAL must still collapse time/type changes.
        changed = dict(first, event_time='2030-01-02 00:01:00.000', event_group='CHANGED', event_name='CHANGED')
        insert([changed])
        check('replay_changed_time_type_collapses', value('SELECT count() FROM oht.logs_v2 FINAL WHERE offset=1') == '1')
        check('latest_replayed_metadata', value("SELECT type FROM oht.logs_v2 FINAL WHERE offset=1") == 'CHANGED/CHANGED')
        plan = value("EXPLAIN indexes=1 SELECT offset FROM oht.logs_v2 WHERE search_text LIKE '%needle%' SETTINGS use_query_condition_cache=0")
        report['index_explain'] = plan
        check('ngram_index_used', 'st_ng2' in plan)
        for label, condition, index in [
                ('literal_ngram', r"search_text LIKE '%100\\%\\_done%'", 'st_ng2'),
                ('method_exact', "method='SyntheticMethod'", 'method_eq'),
                ('type_set', "type='ALM/ALARM'", 'type_set')]:
            explain = value('EXPLAIN indexes=1 SELECT offset FROM oht.logs_v2 WHERE ' + condition + ' SETTINGS use_query_condition_cache=0')
            report[label + '_explain'] = explain
            check(label + '_index_used', index in explain, explain)
        report['final_index_explain'] = value("EXPLAIN indexes=1 SELECT offset FROM oht.logs_v2 FINAL WHERE search_text LIKE '%needle%' SETTINGS use_skip_indexes_if_final=1,use_query_condition_cache=0")
        check('index_returns_correct_row', value("SELECT offset FROM oht.logs_v2 FINAL WHERE search_text LIKE '%needle%' SETTINGS use_skip_indexes_if_final=1") == '1')
        check('literal_like_escape', value(r"SELECT count() FROM oht.logs_v2 FINAL WHERE search_text LIKE '%100\\%\\_done%'") == '1')
        # FINAL plus an index must never resurrect an old version of the same identity.
        insert([record(50, {'message': 'superseded needle', 'mth': 'SupersededMethod'})])
        insert([record(50, {'message': 'replacement plain', 'mth': 'ReplacementMethod'})])
        report['final_index_update_count'] = value("SELECT count() FROM oht.logs_v2 FINAL WHERE offset=50 AND search_text LIKE '%needle%' SETTINGS use_skip_indexes_if_final=1")
        report['final_without_index_update_count'] = value("SELECT count() FROM oht.logs_v2 FINAL WHERE offset=50 AND search_text LIKE '%needle%' SETTINGS use_skip_indexes_if_final=0")
        print('FINAL_INDEX_UPDATE_COUNTS ' + report['final_index_update_count'] + '/' + report['final_without_index_update_count'], flush=True)
        check('final_does_not_resurrect_old_matching_version', report['final_index_update_count'] == '0' and report['final_without_index_update_count'] == '0')
        check('final_method_change_does_not_resurrect_old_version', value("SELECT count() FROM oht.logs_v2 FINAL WHERE method='SupersededMethod' SETTINGS use_skip_indexes_if_final=1") == '0')
        check('final_type_change_does_not_resurrect_old_version', value("SELECT count() FROM oht.logs_v2 FINAL WHERE type='ALM/ALARM' SETTINGS use_skip_indexes_if_final=1") == '0')

        failure = {k: v for k, v in first.items() if k not in ['shape','raw_input','data_input']}
        failure.update(offset=99, data_json='{synthetic malformed', raw='synthetic malformed {', parse_status='INVALID',
                       parse_error='synthetic parse failure', failure_reason='PARSE_ERROR')
        insert([failure], 'log_failures')
        check('failure_raw_preserved', value('SELECT raw FROM oht.log_failures FINAL') == failure['raw'])
        check('failure_malformed_body_preserved_without_search_error', rows('SELECT data_json,search_text FROM oht.log_failures FINAL')[0] == {'data_json':failure['data_json'], 'search_text':''})
        check('failure_identity_deduplicated', (insert([failure], 'log_failures') is None) and value('SELECT count() FROM oht.log_failures FINAL') == '1')
        insert([record(101, {'code': 9001}, event_group='DEV', event_name='ALARM')])
        check('alarm_code_requires_alarm_group', value('SELECT isNull(alarm_code) FROM oht.logs_v2 FINAL WHERE offset=101') == '1')
        report['passed'] = True
    except Exception as exc:
        report['passed'] = False
        report['error'] = str(exc)
        if isinstance(exc, subprocess.CalledProcessError):
            report['stderr'] = exc.stderr
            print(exc.stderr, flush=True)
        raise
    finally:
        if created:
            cleanup = run('docker', 'rm', '-f', '-v', name, check=False)
            report['container_removed'] = cleanup.returncode == 0
        output = ROOT / 'bench/results/STO-403/native-schema.json'
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding='utf-8')
        print('RESULT ' + str(output), flush=True)


if __name__ == '__main__':
    main()
