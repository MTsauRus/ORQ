"""DSH-517: Java QuarantineReplayer vs Rust oht-replay on the same synthetic quarantine topic.

Starts a throwaway Kafka 4, writes synthetic quarantine records (every selection rule: valid, duplicate source,
foreign topic, missing/invalid source, existing replay count and replayed-from, custom headers), then runs
dry-run and real replays of each implementation with its own consumer group. Compares the `Result[...]` lines
and the records each one appended to the main topic (partition, key, value, headers in order).
Only synthetic values are used, so the full report is safe to share.

  python bench/api/compare_replay.py --jar backend/build/libs/backend-0.0.1-SNAPSHOT.jar \
      --rust-image oht-replay-rs:local --summary bench/results/DSH-517/replay.json
"""
import argparse
import json
import re
import subprocess
import time
from pathlib import Path

NET, KAFKA = 'dsh517-replay-net', 'dsh517-replay-kafka'
MAIN, QUAR = 'oht.logs.v1', 'oht.logs.quarantine.v1'
SEP = '\t'


def sh(*args, check=True, stdin=None, timeout=600):
    p = subprocess.run(args, input=stdin, capture_output=True, text=True, encoding='utf-8', timeout=timeout)
    if check and p.returncode:
        raise RuntimeError(f'{args[:4]} failed: {p.stderr[-800:]}')
    return p


def kafka(*args, **kw):
    return sh('docker', 'exec', '-i', KAFKA, *args, **kw)


def start_kafka():
    sh('docker', 'rm', '-f', KAFKA, check=False)
    sh('docker', 'network', 'create', NET, check=False)
    sh('docker', 'run', '-d', '--name', KAFKA, '--network', NET,
       '-e', 'KAFKA_NODE_ID=1', '-e', 'KAFKA_PROCESS_ROLES=broker,controller',
       '-e', 'KAFKA_CONTROLLER_QUORUM_VOTERS=1@' + KAFKA + ':9093',
       '-e', 'KAFKA_LISTENERS=INTERNAL://:9092,CONTROLLER://:9093',
       '-e', 'KAFKA_ADVERTISED_LISTENERS=INTERNAL://' + KAFKA + ':9092',
       '-e', 'KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT',
       '-e', 'KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL', '-e', 'KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER',
       '-e', 'KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1', '-e', 'KAFKA_AUTO_CREATE_TOPICS_ENABLE=false',
       '-e', 'CLUSTER_ID=ZHNoNTE3LXJlcGxheS1jbXA', 'apache/kafka:4.3.1')
    for _ in range(60):
        if kafka('/opt/kafka/bin/kafka-topics.sh', '--bootstrap-server', KAFKA + ':9092', '--list',
                 check=False).returncode == 0:
            break
        time.sleep(2)
    for topic in (MAIN, QUAR):
        kafka('/opt/kafka/bin/kafka-topics.sh', '--bootstrap-server', KAFKA + ':9092', '--create',
              '--topic', topic, '--partitions', '3', '--replication-factor', '1')


def records():
    src = lambda p, o, extra=(): [('oht.q.source.topic', MAIN), ('oht.q.source.partition', str(p)),
                                  ('oht.q.source.offset', str(o)), ('oht.q.reason', 'MALFORMED_JSON'),
                                  ('oht.q.worker', 'w1'), ('oht.q.quarantined-at', '2030-01-01T00:00:00Z'),
                                  *extra]
    rows = []
    for i in range(12):
        rows.append((i % 3, f'TEST-{i:04d}', f'{{"synthetic":{i}}}', src(i % 3, 100 + i, [('x-trace', f't{i}')])))
    rows.append((0, 'TEST-dup', '{"dup":1}', src(1, 104)))                       # same source as record 4
    rows.append((1, 'TEST-dup2', '{"dup":2}', src(1, 104)[:2] + [('oht.q.source.offset', '+104')]))
    rows.append((2, 'TEST-foreign', '{"foreign":1}', [('oht.q.source.topic', 'other.topic'),
                                                      ('oht.q.source.partition', '0'),
                                                      ('oht.q.source.offset', '5')]))
    rows.append((0, 'TEST-nosrc', '{"nosrc":1}', [('oht.q.source.topic', MAIN), ('oht.q.source.offset', '7')]))
    rows.append((1, 'TEST-badoff', '{"bad":1}', src(0, 1)[:2] + [('oht.q.source.offset', 'abc')]))
    rows.append((2, 'TEST-neg', '{"neg":1}', src(0, 1)[:2] + [('oht.q.source.offset', '-3')]))
    rows.append((0, 'TEST-replayed', '{"again":1}', src(2, 200, [('oht.q.replays', '2'),
                                                                 ('oht.q.replayed-from', 'old@1')])))
    rows.append((1, 'TEST-badcount', '{"count":1}', src(2, 201, [('oht.q.replays', 'x')])))
    rows.append((2, 'TEST-noreason', '{"noreason":1}', [h for h in src(2, 202) if h[0] != 'oht.q.reason']))
    return rows


def produce(rows):
    # The console producer picks the quarantine partition from the key (it has no --partition option).
    lines = [','.join(f'{k}:{v}' for k, v in headers) + f'{SEP}{key}{SEP}{value}' for _, key, value, headers in rows]
    kafka('/opt/kafka/bin/kafka-console-producer.sh', '--bootstrap-server', KAFKA + ':9092', '--topic', QUAR,
          '--property', 'parse.headers=true', '--property', 'parse.key=true',
          '--property', f'key.separator={SEP}', '--property', f'headers.delimiter={SEP}',
          stdin='\n'.join(lines) + '\n')


def end_offsets(topic):
    out = kafka('/opt/kafka/bin/kafka-get-offsets.sh', '--bootstrap-server', KAFKA + ':9092', '--topic', topic).stdout
    return {int(p): int(o) for _, p, o in (line.split(':') for line in out.split())}


def consume_main(after):
    out = kafka('/opt/kafka/bin/kafka-console-consumer.sh', '--bootstrap-server', KAFKA + ':9092', '--topic', MAIN,
                '--from-beginning', '--timeout-ms', '8000', '--property', 'print.partition=true',
                '--property', 'print.offset=true', '--property', 'print.headers=true', '--property', 'print.key=true',
                check=False).stdout
    recs = []
    for line in out.splitlines():
        m = re.match(r'Partition:(\d+)\tOffset:(\d+)\t(.*)\t(.*)\t(.*)$', line)
        if not m:
            continue
        p, o = int(m.group(1)), int(m.group(2))
        if o >= after.get(p, 0):
            recs.append(dict(partition=p, offset=o, key=m.group(4), value=m.group(5), headers=m.group(3)))
    return sorted(recs, key=lambda r: (r['partition'], r['key'], r['value']))


def strip_offsets(recs):
    return [{k: v for k, v in r.items() if k != 'offset'} for r in recs]


def consume_main_range(start, end):
    return [r for r in consume_main(start) if r['offset'] < end.get(r['partition'], 0)]


def run_java(jar, group, dry):
    p = sh('docker', 'run', '--rm', '--network', NET, '-v', f'{Path(jar).resolve()}:/app/app.jar:ro',
           '-e', 'SPRING_PROFILES_ACTIVE=quarantine-replay', '-e', f'SPRING_KAFKA_BOOTSTRAP_SERVERS={KAFKA}:9092',
           '-e', f'OHT_PIPELINE_QUARANTINE_REPLAY_GROUP={group}',
           '-e', f'OHT_PIPELINE_QUARANTINE_REPLAY_DRY_RUN={str(dry).lower()}',
           '-e', 'OHT_PIPELINE_AUTO_STARTUP=false', '-e', 'OHT_PIPELINE_PARTITIONS=3',
           '-e', 'OHT_PIPELINE_REPLICATION_FACTOR=1', '-e', 'OHT_PIPELINE_MIN_INSYNC_REPLICAS=1',
           '--entrypoint', 'java', 'qa910-backend-runtime:local', '-jar', '/app/app.jar', check=False)
    line = next((l for l in (p.stdout + p.stderr).splitlines() if 'quarantine replay' in l and 'Result[' in l), None)
    return p.returncode, (line[line.index('quarantine replay'):] if line else (p.stdout + p.stderr)[-600:])


def run_rust(image, group, dry):
    p = sh('docker', 'run', '--rm', '--network', NET, '-e', f'SPRING_KAFKA_BOOTSTRAP_SERVERS={KAFKA}:9092',
           '-e', f'OHT_PIPELINE_QUARANTINE_REPLAY_GROUP={group}',
           '-e', f'OHT_PIPELINE_QUARANTINE_REPLAY_DRY_RUN={str(dry).lower()}',
           '-e', 'OHT_PIPELINE_PARTITIONS=3', '-e', 'OHT_PIPELINE_REPLICATION_FACTOR=1',
           '-e', 'OHT_PIPELINE_MIN_INSYNC_REPLICAS=1', image, check=False)
    line = next((l for l in (p.stdout + p.stderr).splitlines() if 'Result[' in l), None)
    return p.returncode, (line if line else (p.stdout + p.stderr)[-600:])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--jar', required=True)
    ap.add_argument('--rust-image', default='oht-replay-rs:local')
    ap.add_argument('--summary', default='bench/results/DSH-517/replay.json')
    ap.add_argument('--keep', action='store_true')
    a = ap.parse_args()
    start_kafka()
    try:
        rows = records()
        produce(rows)
        report = dict(quarantine_records=len(rows), runs={})
        for dry in (True, False):
            mode = 'dry' if dry else 'real'
            before = end_offsets(MAIN)
            jc, jl = run_java(a.jar, f'java-{mode}', dry)
            mid = end_offsets(MAIN)
            rc, rl = run_rust(a.rust_image, f'rust-{mode}', dry)
            after_rust = consume_main(mid)
            java_recs = consume_main_range(before, mid)
            report['runs'][mode] = dict(java_exit=jc, rust_exit=rc, java_result=jl, rust_result=rl,
                                        result_line_equal=jl == rl,
                                        java_records=len(java_recs), rust_records=len(after_rust),
                                        records_equal=strip_offsets(java_recs) == strip_offsets(after_rust),
                                        java_main=java_recs, rust_main=after_rust)
            print(mode, jc, rc, jl == rl, len(java_recs), len(after_rust), strip_offsets(java_recs) == strip_offsets(after_rust))
        Path(a.summary).parent.mkdir(parents=True, exist_ok=True)
        Path(a.summary).write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    finally:
        if not a.keep:
            sh('docker', 'rm', '-f', KAFKA, check=False)
            sh('docker', 'network', 'rm', NET, check=False)


if __name__ == '__main__':
    main()
