"""Run existing synthetic pipeline/REST/SSE/type checks on a fresh owned SSD stack."""
from pathlib import Path
import argparse
import json
import os
import subprocess
import sys
from single_node_stack import Stack, ROOT


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run',required=True)
    parser.add_argument('--jar',type=Path,required=True)
    parser.add_argument('--node',required=True)
    args=parser.parse_args()
    stack=Stack(args.run,ssd=True,fetch_min_bytes=524288)
    output=stack.public/'contract-summary.json'
    if stack.state['phase']!='new' or output.exists(): raise ValueError('existing evidence must not be overwritten')
    report={'passed':False,'main_restored':False,'checks':{}}
    try:
        stack.start(args.jar)
        environment={**os.environ,'OHT_BENCH_API':stack.api,'OHT_BENCH_CH':stack.ch,
            'OHT_BENCH_NODE':args.node,'OHT_BENCH_OUTPUT':str(stack.public/'pipeline.json')}
        for name,command in (
            ('pipeline',[sys.executable,str(ROOT/'bench/store/check_native_pipeline.py')]),
            ('contract',[sys.executable,str(ROOT/'bench/store/check_native_contract.py'),
                '--base-url',stack.api,'--output',str(stack.public/'contract.json')])):
            result=subprocess.run(command,cwd=ROOT,env=environment,capture_output=True,timeout=180)
            (stack.private/(name+'.log')).write_bytes(result.stdout+result.stderr)
            detail=json.loads((stack.public/(name+'.json')).read_text(encoding='utf-8'))
            report['checks'][name]={'exit_code':result.returncode,'passed':detail.get('passed'),
                'checks':len(detail.get('checks',[]))}
            print(json.dumps(report['checks'][name]),flush=True)
            if result.returncode or not detail.get('passed'):raise RuntimeError(name+' checks failed')
        report['passed']=True
    finally:
        try:stack.restore()
        finally:
            report['main_restored']=stack.state.get('main_restored',False)
            output.write_text(json.dumps(report,indent=2)+'\n',encoding='utf-8')


if __name__=='__main__':main()
