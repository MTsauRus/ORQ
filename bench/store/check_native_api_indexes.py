"""Explain the actual canonical API SQL recorded by ClickHouse, without DB changes.

Expanded SQL and detailed plans remain under data/. Public evidence has checks,
index names, granule counts and query resource counts only.
"""
from __future__ import annotations

import json
import re
import time
import uuid

from check_native_pipeline import API, ROOT, ch, http


def main():
    baseline = json.loads((ROOT / 'bench/results/STO-403/native-pipeline.json').read_text(encoding='utf-8'))
    device = 'STO403-' + baseline['run']
    run = uuid.uuid4().hex[:10]
    private = ROOT / 'data/scratch/STO-403' / ('api-indexes-' + run)
    private.mkdir(parents=True, exist_ok=True)
    report = {'run': run, 'checks': {}, 'scope': 'actual canonical API SQL from query_log'}
    request = {'from': '2030-01-01T00:00:00Z', 'to': '2030-01-01T00:00:01Z',
               'device_ids': [device], 'text': 'literal%_', 'limit': 50}
    started = ch('SELECT toUnixTimestamp(now()) AS now')[0]['now']
    status, body = http('POST', API + '/api/v1/logs/search', request)
    (private / 'api-response.json').write_bytes(body)
    report['checks']['api_literal_search_matches'] = status == 200 and len(json.loads(body).get('rows', [])) == 1
    record = None
    for _ in range(30):
        found = ch("SELECT query,query_id,read_rows,read_bytes,memory_usage,query_duration_ms,"
                   "ProfileEvents['QueryCacheHits'] AS query_cache_hits FROM system.query_log "
                   "WHERE type='QueryFinish' AND event_time>=fromUnixTimestamp({since:UInt32}) "
                   "AND startsWith(query,'SELECT device_id') AND position(query,'search_text LIKE')>0 "
                   "AND position(query,{device:String})>0 AND position(query,'literal')>0 "
                   "ORDER BY event_time_microseconds DESC LIMIT 1", since=started, device=device)
        if found:
            record = found[0]
            break
        time.sleep(.5)
    if record is None:
        raise RuntimeError('actual API query not found in query_log')
    (private / 'query-log.json').write_text(json.dumps(record, indent=2), encoding='utf-8')
    sql = record['query']
    # ClickHouse 26.8 stores the expanded SQL; this version has no query_parameters column.
    report['checks']['parameters_expanded_in_recorded_sql'] = not bool(re.search(r'\{\w+:\w+\}', sql))
    if not sql.startswith('SELECT device_id') or not report['checks']['parameters_expanded_in_recorded_sql']:
        raise RuntimeError('unexpected SQL shape in query_log')
    settings = " SETTINGS optimize_move_to_prewhere_if_final=0, output_format_json_quote_64bit_integers=0"
    plans = {}
    for name, options in [('indexes', 'indexes=1'), ('actions', 'actions=1,header=1')]:
        lines = ch('EXPLAIN ' + options + ' ' + sql + settings)
        plan = '\n'.join(next(iter(line.values())) for line in lines)
        plans[name] = plan
        (private / (name + '.txt')).write_text(plan, encoding='utf-8')
    names = re.findall(r'Name: ([A-Za-z0-9_]+)', plans['indexes'])
    report['index_names'] = sorted(set(names))
    report['granule_counts'] = re.findall(r'Granules: ([0-9]+(?:/[0-9]+)?)', plans['indexes'])
    report['checks']['actual_query_uses_st_ng2'] = 'st_ng2' in names
    report['checks']['list_avoids_whole_json_serialization'] = all(
        token not in sql + plans['actions'] for token in ('toJSONString(data)', 'JSONMergePatch(', 'JSONExtractString(data_json'))
    report['checks']['query_cache_not_hit'] = record['query_cache_hits'] == 0
    report['query_metrics'] = {key: record[key] for key in ('read_rows', 'read_bytes', 'memory_usage', 'query_duration_ms', 'query_cache_hits')}
    report['passed'] = all(report['checks'].values())
    target = ROOT / 'bench/results/STO-403/native-api-indexes.json'
    target.write_text(json.dumps(report, indent=2), encoding='utf-8')
    print(json.dumps(report), flush=True)
    if not report['passed']:
        raise SystemExit(1)


if __name__ == '__main__':
    main()
