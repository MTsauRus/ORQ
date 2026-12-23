"""Direct DB fixtures -> real Spring API: dataJson object/null, nested values and raw preservation.

Uses only the dedicated oht-store project. Does not send anything through Kafka.
"""
import argparse
import json
import math
from pathlib import Path
import urllib.parse
import uuid

import verify as store


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--base-url',default='http://127.0.0.1:18080')
    ap.add_argument('--output',default='bench/results/STO-401/data-json-response.json')
    a=ap.parse_args()
    rich={'seq':300,'message':'synthetic "quoted" text','value':1.0,'zero':-0.0,
          'nested':{'values':[1,'text',True,None]},'large_integer':9007199254740993}
    fixtures=[('object',rich,'VALID',''),('empty_object',{},'VALID',''),
              ('missing_data',None,'INVALID','MALFORMED_JSON'),
              ('invalid_time_with_data',{'ok':True},'INVALID','INVALID_TIME')]
    device='JSON-'+uuid.uuid4().hex[:12]
    rows=[]; expected={}; offset=0
    for name,data,status,error in fixtures:
        raw='{broken synthetic JSON' if data is None else json.dumps({
            'time':'bad-time' if error=='INVALID_TIME' else '2030-01-01T00:00:00Z',
            'lvl':'INFO','grp':'SYNTHETIC','ev':'JSON_RESPONSE','data':data},ensure_ascii=False)
        rows.append({'schema_version':1,'device_id':device,'source':device+'/SideLogger/SIDEA_20300101_00.jsonl',
            'offset':offset,'log_family':'SideLogger','log_type':'SIDEA','collected_at':'2030-01-01 00:00:00.000000',
            'received_at':'2030-01-01 00:00:00.000','event_time':'2030-01-01 00:00:00.000',
            'event_time_source':'collected_at' if error else 'raw','level':'INFO','event_group':'SYNTHETIC',
            'event_name':'JSON_RESPONSE','parse_status':status,'parse_error':error,
            'data_json':'' if data is None else json.dumps(data,ensure_ascii=False),'raw':raw})
        expected[offset]=(name,data,raw)
        offset+=len(raw.encode())+1
    report={'device':device,'scope':'Direct synthetic ClickHouse fixtures and real Spring GET; no Kafka',
            'checks':[],'passed':False}
    def check(name,ok):
        report['checks'].append({'name':name,'pass':bool(ok)})
        if not ok: raise AssertionError(name)
        print('PASS '+name,flush=True)
    try:
        store.sql('INSERT INTO oht.logs SETTINGS async_insert=0 FORMAT JSONEachRow\n'+
                  '\n'.join(json.dumps(r,ensure_ascii=False) for r in rows))
        query=urllib.parse.urlencode({'deviceId':device,'from':'2030-01-01T00:00:00Z',
                                     'to':'2030-01-01T01:00:00Z','limit':100})
        status,body=store.smoke.http('GET',a.base_url.rstrip('/')+'/api/v1/logs?'+query)
        page=json.loads(body)
        check('all_fixture_rows_returned',status==200 and page['count']==len(expected))
        for row in page['items']:
            name,data,raw=expected[row['offset']]
            check(name,'dataJson' in row and row['dataJson']==data and
                  (row['dataJson'] is None or isinstance(row['dataJson'],dict)))
            check(name+'_raw_unchanged',row['raw']==raw)
        value=page['items'][0]['dataJson']
        check('negative_zero_preserved',math.copysign(1,value['zero'])==-1)
        check('integer_not_rounded',value['large_integer']==9007199254740993)
        report['passed']=True
    except Exception as exc:
        report['error']=str(exc)
        raise
    finally:
        output=store.ROOT/a.output
        output.parent.mkdir(parents=True,exist_ok=True)
        output.write_text(json.dumps(report,indent=2)+'\n',encoding='utf-8')
        print('RESULT '+str(output),flush=True)


if __name__=='__main__':
    main()
