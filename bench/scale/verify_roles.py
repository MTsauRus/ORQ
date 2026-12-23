"""Verify only the dedicated oht-lb-scale project. Optional store stop is always restored."""
from __future__ import annotations

import argparse
from collections import Counter
import datetime as dt
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import time
import uuid

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = ['docker', 'compose', '--env-file', str(ROOT / 'infra/lb/lb.scale.env.example'),
           '-p', 'oht-lb-scale', '-f', str(ROOT / 'infra/compose.lb.scale.yml'), '--profile', 'scale2']
spec = importlib.util.spec_from_file_location('lb_pipeline', ROOT / 'bench/lb/verify_pipeline.py')
pipeline = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pipeline)


def compose(*args):
    return subprocess.run([*COMPOSE, *args], cwd=ROOT, check=True,
                          capture_output=True, text=True, timeout=90).stdout


def curl(service, path, method='GET'):
    output = compose('exec', '-T', service, 'curl', '-sS', '--max-time', '10',
                     '-w', '\n%{http_code}', '-X', method, 'http://127.0.0.1:8080' + path)
    body, code = output.rsplit('\n', 1)
    return int(code), json.loads(body) if body else None


def store_recovery(base, timeout):
    now = pipeline.smoke.utc_now()
    source = 'roles-recovery-' + uuid.uuid4().hex[:12] + '/OHT-0001/SideLogger/SIDEA_synthetic.jsonl'
    raw = pipeline.smoke.record(now, 'INFO', 'SYNTHETIC', 'STORE_RECOVERY', {'test': True})
    stride = len(raw.encode()) + 1
    expected = {(source, i * stride): raw for i in range(20)}
    envelopes = [{'device_id': 'OHT-0001', 'source': '/logs/' + src, 'offset': offset,
                  'collected_at': now.isoformat(), 'raw': value} for (src, offset), value in expected.items()]
    data = ('\n'.join(json.dumps(e) for e in envelopes) + '\n').encode()
    try:
        compose('stop', 'store')
        status, response = pipeline.smoke.http('POST', base + '/api/v1/logs', data,
                                              {'Content-Type': 'application/x-ndjson'})
        assert status == 200 and json.loads(response)['accepted'] == 20, 'Kafka ACK while store stopped'
        time.sleep(2)
    finally:
        compose('start', 'store')
    pipeline.wait_for_identity_set(base, 'OHT-0001', expected, now, timeout)
    return {'kafka_ack_while_store_stopped': 20, 'recovered_identity_and_raw_match': 20}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--base-url', default='http://127.0.0.1:18100')
    parser.add_argument('--store-recovery', action='store_true')
    parser.add_argument('--two-ingest', action='store_true')
    parser.add_argument('--timeout', type=float, default=90)
    parser.add_argument('--output', required=True)
    args = parser.parse_args()
    running = compose('ps', '--status', 'running', '--services').splitlines()
    required = ['ingest-1', 'store', 'api'] + (['ingest-2'] if args.two_ingest else [])
    assert all(s in running for s in required), 'dedicated role services must already be running'
    result = {'roles': {}, 'store_recovery': 'NOT_RUN'}
    for service in required:
        status, health = curl(service, '/actuator/health')
        assert status == 200 and health['status'] == 'UP', service + ' health'
        components = set(health['components'])
        if service.startswith('ingest'):
            assert 'kafkaProducer' in components and not components & {'clickhouse', 'pipeline'}
            assert curl(service, '/api/v1/logs')[0] == 405
        elif service == 'store':
            assert {'pipeline', 'clickhouse'} <= components and 'kafkaProducer' not in components
            assert curl(service, '/api/v1/logs')[0] == 404
        else:
            assert 'clickhouse' in components and not components & {'pipeline', 'kafkaProducer'}
            assert curl(service, '/api/v1/logs', 'POST')[0] == 405
        assert curl(service, '/actuator/health/readiness')[0] == 200
        result['roles'][service] = sorted(components)
    if args.store_recovery:
        result['store_recovery'] = store_recovery(args.base_url, args.timeout)
    # Query strings and raw bodies are not part of the LB's access-log format.
    distribution = Counter()
    for line in compose('logs', '--no-log-prefix', 'lb').splitlines():
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if row.get('method') == 'POST' and row.get('uri') == '/api/v1/logs' and row.get('status') == 200:
            distribution[row['upstream_addr']] += 1
    if args.two_ingest:
        assert len(distribution) >= 2, 'no successful traffic observed at both ingest upstreams'
    result['successful_ingest_upstreams_since_start'] = dict(distribution)
    result['passed'] = True
    path = Path(args.output)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(result, indent=2), encoding='utf-8')
    print(json.dumps(result))


if __name__ == '__main__':
    main()
