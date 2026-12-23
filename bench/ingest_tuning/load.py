"""Synthetic HTTP->ingest->Kafka benchmark. Prebuild gzip bodies; no source data used.

Closed-loop saturation test, NOT an open-loop vehicle/Fluent Bit simulation.
Repeated payload identities intentionally exercise the full ingest path; counters are physical records.
"""
import argparse
import collections
import concurrent.futures
import gzip
import hashlib
import http.client
import json
import math
import pathlib
import random
import re
import threading
import time
import urllib.request


def metrics(base):
    with urllib.request.urlopen(base + '/actuator/prometheus', timeout=15) as r:
        return r.read().decode()


def parse(text):
    result = []
    for line in text.splitlines():
        if not line or line.startswith('#'):
            continue
        match = re.match(r'^(\w+)(?:\{(.*?)\})?\s+([^\s]+)', line)
        if match:
            name, labels, value = match.groups()
            try:
                v = float(value)
            except ValueError:
                continue
            if math.isfinite(v):
                result.append((name, dict(re.findall(r'(\w+)="([^"]*)"', labels or '')), v))
    return result


def select(rows, name, **labels):
    return sum(v for n,l,v in rows if n == name and all(l.get(k) == x for k,x in labels.items()))


def percentile(values, q):
    if not values:
        return None
    vs = sorted(values)
    return vs[min(len(vs)-1, math.ceil(q*len(vs))-1)]


def build_payload(label, worker, lines, padding, entropy=0):
    stamp = '2026-11-02T02:00:00.000Z'
    device = f'OHT-TUNE-{worker:04d}'
    run = hashlib.sha256(label.encode()).hexdigest()[:24] if entropy else label
    source = f'/logs/{run}/{device}/SideLogger/SIDEA_synthetic.jsonl'
    out, offset = [], 0
    rng = random.Random(worker+9173)
    for i in range(lines):
        raw = json.dumps({'time': stamp, 'lvl': 'INFO', 'grp': 'TRANSPORT', 'ev': 'POSITION',
                          'data': {'sequence': i, 'x': i % 1903, 'y': (i*7) % 1009,
                                   'speed': (i % 200)/10, 'state': 'RUNNING',
                                   'message': 'synthetic-local-test-' + 'x'*padding +
                                              (f'{rng.getrandbits(entropy*4):0{entropy}x}' if entropy else '')}}, separators=(',', ':'))
        env = {'device_id': device, 'source': source, 'offset': offset, 'collected_at': stamp, 'raw': raw}
        out.append(json.dumps(env, separators=(',', ':')))
        offset += len(raw.encode()) + 1
    body = ('\n'.join(out)+'\n').encode()
    return body, gzip.compress(body, compresslevel=6, mtime=0)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--base', default='http://ingest:8080')
    ap.add_argument('--label', required=True)
    ap.add_argument('--seconds', type=float, default=45)
    ap.add_argument('--warmup', type=float, default=20)
    ap.add_argument('--clients', type=int, default=32)
    ap.add_argument('--lines', type=int, default=1024)
    ap.add_argument('--padding', type=int, default=110)
    ap.add_argument('--encoding', choices=['gzip', 'identity'], default='gzip')
    ap.add_argument('--rate', type=float, default=0, help='target physical lines/s; 0 = saturation')
    ap.add_argument('--entropy', type=int, default=0, help='deterministic hex characters per raw line')
    ap.add_argument('--out', default='/measure/results')
    args = ap.parse_args()
    out = pathlib.Path(args.out) / args.label
    out.mkdir(parents=True, exist_ok=True)
    data = [build_payload(args.label, w, args.lines, args.padding, args.entropy) for w in range(args.clients)]
    (out/'synthetic-request.jsonl.gz').write_bytes(data[0][1])
    u = urllib.parse.urlsplit(args.base)
    gate = threading.Barrier(args.clients + 1)
    start = [0.0]
    stop = threading.Event()
    samples, errors = [], []

    def monitor():
        while not stop.is_set():
            try:
                began = time.monotonic()
                raw = metrics(args.base)
                rows = parse(raw)
                samples.append({'elapsed': began-start[0], 'scrape_seconds': time.monotonic()-began,
                                'metrics': rows})
            except Exception as e:
                errors.append(type(e).__name__)
            stop.wait(1)

    def worker(w):
        body = data[w][1 if args.encoding == 'gzip' else 0]
        headers = {'Content-Type': 'application/x-ndjson', 'Content-Length': str(len(body))}
        if args.encoding == 'gzip':
            headers['Content-Encoding'] = 'gzip'
        conn = http.client.HTTPConnection(u.hostname, u.port or 80, timeout=60)
        rng = random.Random(w)
        responses, latencies, statuses = [], [], collections.Counter()
        warm_statuses = collections.Counter()
        schedule_delays = []
        sequence = 0
        gate.wait()
        while time.monotonic() < start[0] + args.warmup + args.seconds:
            if args.rate:
                due = start[0] + (sequence*args.clients+w)*args.lines/args.rate
                if due >= start[0] + args.warmup + args.seconds:
                    break
                delay = due-time.monotonic()
                if delay > 0:
                    time.sleep(delay)
                sequence += 1
            sent = time.monotonic()
            measured = sent >= start[0] + args.warmup
            accepted, status = 0, 'connection_error'
            try:
                conn.request('POST', '/api/v1/logs', body, headers)
                r = conn.getresponse()
                payload = r.read()
                status = str(r.status)
                if r.status == 200:
                    accepted = int(json.loads(payload).get('accepted', 0))
            except (OSError, http.client.HTTPException, ValueError) as e:
                conn.close()
                conn = http.client.HTTPConnection(u.hostname, u.port or 80, timeout=60)
                status = type(e).__name__
            ms = (time.monotonic()-sent)*1000
            if measured:
                if args.rate:
                    schedule_delays.append(max(0,sent-due)*1000)
                statuses[status] += 1
                responses.append({'t':sent-start[0], 'ms':ms, 'status':status, 'accepted':accepted})
                if status == '200':
                    latencies.append(ms)
            else:
                warm_statuses[status] += 1
            if status != '200':
                time.sleep(rng.uniform(.05, .15))
        conn.close()
        return responses, latencies, statuses, warm_statuses, schedule_delays

    before = metrics(args.base)
    (out/'before.prom').write_text(before)
    began_cpu = time.process_time()
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.clients) as pool:
        futures = [pool.submit(worker,w) for w in range(args.clients)]
        start[0] = time.monotonic()
        watcher = threading.Thread(target=monitor, daemon=True)
        watcher.start()
        gate.wait()
        done = [f.result() for f in futures]
    ended = time.monotonic()
    stop.set()
    watcher.join(timeout=20)
    after = metrics(args.base)
    (out/'after.prom').write_text(after)
    before_rows, after_rows = parse(before), parse(after)
    responses = [x for res in done for x in res[0]]
    latencies = [x for res in done for x in res[1]]
    statuses, warm_statuses = collections.Counter(), collections.Counter()
    for _,_,counts,warm,_ in done:
        statuses.update(counts)
        warm_statuses.update(warm)
    measured_samples = [s for s in samples if args.warmup <= s['elapsed'] <= args.warmup+args.seconds]
    first = measured_samples[0]['metrics'] if measured_samples else before_rows
    last = after_rows
    def delta(name, **labels):
        return select(last,name,**labels)-select(first,name,**labels)
    span = ended-start[0]-args.warmup
    accepted = sum(r['accepted'] for r in responses)
    schedule_delays = [v for res in done for v in res[4]]
    phases = {}
    for phase in ['body_read_inflate','envelope_validate','event_parse','event_encode','producer_send','ack_wait']:
        sec = delta('bench_ingest_phase_seconds_sum', phase=phase)
        count = delta('bench_ingest_phase_seconds_count', phase=phase)
        phases[phase] = {'seconds':sec, 'requests':count, 'mean_ms':sec/count*1000 if count else None}
    def peak(name, **labels):
        return max((select(s['metrics'],name,**labels) for s in measured_samples),default=0)
    summary = {'args':vars(args), 'inflated_bytes':len(data[0][0]), 'wire_bytes':len(data[0][1 if args.encoding=='gzip' else 0]),
               'wall_seconds':ended-start[0], 'measurement_with_tail_seconds':span,
               'accepted_records':accepted, 'accepted_records_per_s':accepted/span,
               'status_counts':dict(statuses),'warmup_status_counts':dict(warm_statuses),
               'busy_pct':statuses['503']/max(1,sum(statuses.values()))*100,
               'success_latency_ms':{'p50':percentile(latencies,.5),'p95':percentile(latencies,.95),'p99':percentile(latencies,.99),'max':max(latencies,default=None)},
               'phase_timings':phases,
               'busy_by_reason':{r:delta('bench_ingest_busy_total',reason=r) for r in ['requests','bytes']},
               'gc_pause_seconds':delta('jvm_gc_pause_seconds_sum'),
               'gc_major_count':delta('jvm_gc_pause_seconds_count',action='end of major GC'),
               'gc_max_seconds':max((v for s in measured_samples for n,l,v in s['metrics'] if n=='jvm_gc_pause_seconds_max'),default=0),
               'heap_peak_bytes':peak('jvm_memory_used_bytes',area='heap'),
               'after_gc_peak_ratio':peak('jvm_memory_usage_after_gc',area='heap'),
               'inflight_requests_peak':peak('oht_ingest_inflight_requests'),
               'inflight_bytes_peak':peak('oht_ingest_inflight_bytes'),
               'producer_buffer_wait_ratio_peak':peak('kafka_producer_bufferpool_wait_ratio'),
               'producer_queue_avg_ms_peak':peak('kafka_producer_record_queue_time_avg'),
               'producer_request_avg_ms_peak':peak('kafka_producer_request_latency_avg'),
               'producer_errors_delta':delta('kafka_producer_record_error_total'),
               'generator_cpu_seconds':time.process_time()-began_cpu,
               'server_metrics_accepted_delta_full':select(after_rows,'oht_ingest_records_total')-select(before_rows,'oht_ingest_records_total'),
               'client_accepted_records_full':accepted+sum(v for k,v in warm_statuses.items() if k=='200')*args.lines,
               'monitor_errors':errors}
    summary['schedule_delay_ms']={'p95':percentile(schedule_delays,.95),'max':max(schedule_delays,default=None)}
    (out/'summary.json').write_text(json.dumps(summary,indent=2),encoding='utf-8')
    (out/'samples.json').write_text(json.dumps(samples),encoding='utf-8')
    (out/'requests.json').write_text(json.dumps(responses),encoding='utf-8')
    print(json.dumps(summary),flush=True)


if __name__ == '__main__':
    main()
