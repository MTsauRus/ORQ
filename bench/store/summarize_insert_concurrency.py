"""Export numeric-only results from a completed INSERT concurrency or wire-format comparison."""
import argparse
import json
from pathlib import Path
import re


def memory_bytes(text):
    number, unit = re.match(r'([0-9.]+)([A-Za-z]+)', text).groups()
    return round(float(number) * {'B':1, 'KiB':1024, 'MiB':1024**2, 'GiB':1024**3}[unit])


def summarize(report, run_dir):
    if not (report.get('passed') and report.get('main_restored') and len(report['cases']) == 2):
        raise ValueError('comparison and original service restoration must be complete')
    output = {k:report[k] for k in ('run','started_at','finished_at','expected_rows','jar_sha256',
              'settings','partition_records','preload_seconds','limitations','passed','main_restored')}
    output['comparison']=report.get('comparison','writers')
    output['input_mode'] = 'Existing files reused, HTTP -> Kafka preload; no new log generation timed'
    output['resource_sample_window'] = 'Backend startup, drain and merge observation; excludes post-load validation'
    output['cpu_limitation'] = 'Sample maximum including startup/early ingestion, not integrated CPU consumption'
    output['normal_source_integrity_scope'] = 'All offsets/lengths plus file endpoints, not every raw reconstructed'
    output['cases'] = []
    for case in report['cases']:
        result = {k:v for k,v in case.items() if k != 'samples'}
        samples = case['samples']
        result['observed_max_outstanding'] = max(m['value'] for s in samples for m in s['outstanding'] if m['statistic']=='VALUE')
        result['heap_peak_bytes'] = max(m['value'] for s in samples for m in s['heap'] if m['statistic']=='VALUE')
        result['application_insert_failed_count'] = max((m['value'] for s in samples for m in s['insert_failed'] if m['statistic']=='COUNT'), default=0)
        result['admission_wait_final'] = samples[-1]['admission_wait']
        result['sampled_containers'] = {}
        for service in ('clickhouse','backend','kafka'):
            readings = [x for s in samples for x in s.get('containers',[]) if x['Name'].endswith('-'+service+'-1')]
            result['sampled_containers'][service] = {'samples':len(readings),
                'memory_peak_bytes':max(memory_bytes(x['MemUsage']) for x in readings),
                'cpu_peak_percent':max(float(x['CPUPerc'].rstrip('%')) for x in readings)}
        result['inventory'] = {k:v for k,v in case['inventory'].items() if k!='ddl'} if 'inventory' in case else json.loads((run_dir/f"inventory-{case['writers']}.json").read_text())
        result['actual_capacity'] = (case['actual_capacity'][0]['value'] if 'actual_capacity' in case
                                     else json.loads((run_dir/f"capacity-{case['writers']}.json").read_text())['measurements'][0]['value'])
        if 'actual_rowbinary' in case:
            result['actual_rowbinary']=case['actual_rowbinary'][0]['value']
        for metric in ('process_cpu_time','gc_allocated','gc_pauses'):
            readings=[s[metric] for s in samples if s.get(metric)]
            if readings:
                result[metric+'_first']=readings[0]
                result[metric+'_last']=readings[-1]
        only_one=[s for s in samples if sum(v>0 for v in s['partition_lag'].values())==1]
        if only_one:
            result['one_partition_tail_seconds']=case['start_to_commit_zero_seconds']-only_one[0]['elapsed_seconds']
            result['one_partition_tail_lag']=only_one[0]['lag']
        ok = [x for x in case['insert_summary'] if x['type']=='QueryFinish' and not x['exception_code']]
        if len(ok)!=1 or ok[0]['written_rows']!=report['expected_rows']:
            raise ValueError('unexpected INSERT success inventory')
        result['insert_rows_per_second'] = ok[0]['written_rows']/ok[0]['span_seconds']
        output['cases'].append(result)
    output['stored_content_equal'] = len({x['stored_content_sha256'] for x in output['cases']})==1
    return output


if __name__ == '__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run-dir',type=Path,required=True)
    parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args()
    report=json.loads((args.run_dir/'comparison.json').read_text(encoding='utf-8'))
    value=summarize(report,args.run_dir)
    args.output.parent.mkdir(parents=True,exist_ok=True)
    args.output.write_text(json.dumps(value,indent=2)+'\n',encoding='utf-8')
    print(json.dumps({'passed':value['passed'],'rows_per_trial':value['expected_rows'],
          'cases':[{'id':x.get('id',str(x['writers'])),'writers':x['writers'],'rows_per_second':x['insert_rows_per_second']} for x in value['cases']]}))
