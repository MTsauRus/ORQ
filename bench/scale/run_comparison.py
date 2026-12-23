"""Run comparisons in dedicated projects only. Stops created stacks, preserves data volumes.

Requires prebuilt local backend/LB images. No build, pull, deletion of volumes, or changes
to the original oht-lb project. Both named test projects are exclusively owned by this run.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[2]
SPLIT = ['docker', 'compose', '--env-file', 'infra/lb/lb.scale.env.example', '-p', 'oht-lb-scale',
         '-f', 'infra/compose.lb.scale.yml', '--profile', 'scale2']
ALL = ['docker', 'compose', '--env-file', 'bench/scale/all.env.example', '-p', 'oht-lb-all-bench',
       '-f', 'infra/compose.lb.yml', '-f', 'bench/scale/compose.all.yml']


def run(command, timeout=300):
    subprocess.run(command, cwd=ROOT, check=True, timeout=timeout)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--cases', nargs='+', choices=['split-1', 'split-2', 'split-1-query', 'all', 'all-query',
                                                    'split-1-store', 'all-store'],
                        default=['split-1', 'split-2', 'split-1-query', 'all', 'all-query'])
    parser.add_argument('--seconds', type=float, default=120)
    parser.add_argument('--warmup', type=float, default=30)
    parser.add_argument('--rate', type=float, default=50)
    parser.add_argument('--trials', type=int, default=3)
    parser.add_argument('--settle-seconds', type=float, default=16,
                        help='allow LB DNS valid=10s plus resolver timeout=5s after topology changes')
    parser.add_argument('--output-dir', required=True)
    args = parser.parse_args()
    if args.settle_seconds < 0:
        parser.error('settle-seconds must be nonnegative')
    output = Path(args.output_dir)
    output.mkdir(parents=True, exist_ok=True)
    used = []
    try:
        for case in args.cases:
            compose = ALL if case.startswith('all') else SPLIT
            # Idle JVMs in the other project must not bias the comparison.
            other = SPLIT if compose is ALL else ALL
            run(other + ['stop'])
            if compose not in used:
                used.append(compose)
            services = [] if compose is ALL else ['kafka', 'clickhouse', 'store', 'api', 'ingest-1', 'lb', 'agent']
            run(compose + ['up', '-d', '--no-build', '--pull', 'never', '--wait', '--wait-timeout', '180', *services])
            if compose is SPLIT:
                if case == 'split-2':
                    run(compose + ['up', '-d', '--no-build', '--pull', 'never', '--wait', 'ingest-2'])
                else:
                    run(compose + ['stop', 'ingest-2'])
            command = [sys.executable, 'bench/scale/measure_scale.py', '--label', case,
                       '--seconds', str(args.seconds), '--warmup', str(args.warmup), '--rate', str(args.rate),
                       '--trials', str(args.trials), '--output', str(output / (case + '.json'))]
            if compose is ALL:
                command += ['--base-url', 'http://127.0.0.1:18400', '--clickhouse', 'http://127.0.0.1:18523',
                            '--project', 'oht-lb-all-bench']
            if case.endswith('query'):
                command += ['--query-rate', '10']
            if case.endswith('store'):
                command += ['--store-outage-seconds', '4']
            print(f'SETTLE {args.settle_seconds:g}s for LB DNS', flush=True)
            time.sleep(args.settle_seconds)
            print('CASE ' + case, flush=True)
            run(command, timeout=int((args.seconds + args.warmup + 180) * (args.trials + 1)))
    finally:
        errors = []
        for compose in used:
            result = subprocess.run(compose + ['down'], cwd=ROOT, timeout=120)
            if result.returncode:
                errors.append(' '.join(compose))
        if errors:
            print(json.dumps({'cleanup_failed': errors}), file=sys.stderr)


if __name__ == '__main__':
    main()
