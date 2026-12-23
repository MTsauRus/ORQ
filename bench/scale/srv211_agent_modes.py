"""SRV-211 실제 Fluent Bit 전송 모드 확인 — 지금 켜진 agent 모드(identity · gzip)로 합성 줄을 흘려 전 구간을 본다.

agent 모드는 먼저 BUF-301의 OHT_AGENT_COMPRESS로 바꿔 둔다(compose 기본 gzip, 빈 값이면 비압축).
이 스크립트는 lifecycle을 건드리지 않는다. 예:

    OHT_AGENT_COMPRESS= docker compose --env-file infra/lb/lb.scale.env.example -p oht-lb-scale \
      -f infra/compose.lb.scale.yml up -d --no-deps --force-recreate agent   # identity

입력은 전부 이 스크립트가 지어낸 줄이다. 파일은 agent가 읽는 runs 폴더(기본 data/scratch/SRV-208/runs) 아래 새 run에만 쓴다.
출력은 건수 · 바이트 · 지연만 남긴다(원문을 화면이나 결과 파일에 내지 않는다).

확인하는 것
  1. FINAL 논리 행 = 쓴 줄 수, (source, offset)별 raw가 byte 단위로 같다(한글 · CRLF · 깨진 JSON · 긴 줄 포함).
  2. 수신 서버 메트릭 oht.ingest.body.bytes{encoding}: 이번 모드 태그만 agent 요청만큼 늘고, 다른 태그는
     --mixed로 직접 보낸 반대 인코딩 요청 수만큼만 는다. 즉 실제 Fluent Bit가 보낸 Content-Encoding을 서버에서 확인한다.
  3. 거절(4xx · busy · Kafka 503) 증가 0. 요청당 전송 · 해제 후 바이트 평균과 최대(최대는 Micrometer 시간 창 값).

다른 전송이 없다고 가정한다(같은 ingest에 다른 발생기를 붙이지 않는다). 호스트에 Python이 없으면 compose 네트워크에서:

    docker run --rm --network oht-lb-scale_default -v "$PWD:/repo" -w /repo python:3.12-slim \
      python -X utf8 -u bench/scale/srv211_agent_modes.py --mode gzip --mixed 5 --output data/scratch/SRV-211/out/gzip.json
"""
from __future__ import annotations

import argparse
import datetime as dt
import gzip
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import statistics
import sys
import threading
import time

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location('prototype_smoke', ROOT / 'bench/prototype/smoke.py')
smoke = importlib.util.module_from_spec(spec)
spec.loader.exec_module(smoke)

ENCODINGS = ('identity', 'gzip')
SIZES = ('oht.ingest.body.bytes', 'oht.ingest.inflated.bytes')
RESULTS = ('accepted', 'rejected_400', 'rejected_413', 'rejected_415', 'rejected_busy', 'kafka_unavailable')


def metric(base, name, tag):
    status, body = smoke.http('GET', f'{base}/actuator/metrics/{name}?tag={tag}')
    if status == 404:  # 아직 한 번도 기록되지 않은 태그
        return {'COUNT': 0.0, 'TOTAL': 0.0, 'MAX': 0.0}
    if status != 200:
        raise RuntimeError(f'{base} metrics HTTP {status}')
    return {m['statistic']: float(m['value']) for m in json.loads(body)['measurements']}


def snapshot(ingests):
    return {base: {
        'sizes': {name: {enc: metric(base, name, f'encoding:{enc}') for enc in ENCODINGS} for name in SIZES},
        'results': {r: metric(base, 'oht.ingest.requests', f'result:{r}')['COUNT'] for r in RESULTS},
    } for base in ingests}


def deltas(before, after):
    out = {}
    for enc in ENCODINGS:
        row = {}
        for name, key in zip(SIZES, ('wire', 'inflated')):
            count = sum(after[b]['sizes'][name][enc]['COUNT'] - before[b]['sizes'][name][enc]['COUNT'] for b in after)
            total = sum(after[b]['sizes'][name][enc]['TOTAL'] - before[b]['sizes'][name][enc]['TOTAL'] for b in after)
            row['requests'] = int(count)
            row[f'{key}_total'] = int(total)
            row[f'{key}_avg'] = round(total / count) if count else None
            row[f'{key}_max_window'] = int(max(after[b]['sizes'][name][enc]['MAX'] for b in after))
        row['wire_over_inflated'] = round(row['wire_total'] / row['inflated_total'], 4) if row['inflated_total'] else None
        out[enc] = row
    out['results'] = {r: int(sum(after[b]['results'][r] - before[b]['results'][r] for b in after)) for r in RESULTS}
    out['per_ingest_requests'] = {
        b: {enc: int(after[b]['sizes'][SIZES[0]][enc]['COUNT'] - before[b]['sizes'][SIZES[0]][enc]['COUNT'])
            for enc in ENCODINGS} for b in after}
    return out


class Source:
    """한 파일에 줄을 이어 쓴다. 한 번의 쓰기는 항상 완전한 줄 묶음이다.

    O_APPEND 대신 직접 센 offset에 pwrite한다. Windows Docker Desktop bind mount에서 agent가 같은 파일을 읽는 동안
    여러 파일에 append하면 EOF가 늦게 반영되어 앞 줄이 덮어써지는 것을 봤다(SRV-211 result). 다 쓴 뒤 다시 읽어 확인한다.
    """

    def __init__(self, root, run, rel):
        self.path = root / run / rel
        self.source = f'{run}/{rel}'
        self.expected = {}
        self.size = 0
        self.written = 0
        self.pending = []
        self.digest = hashlib.sha256()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_EXCL)

    def append(self, raw, crlf=False):
        data = raw.encode('utf-8') + (b'\r\n' if crlf else b'\n')
        self.expected[self.size] = raw
        self.size += len(data)
        self.pending.append(data)
        self.digest.update(data)

    def flush(self):
        data = memoryview(b''.join(self.pending))
        self.pending = []
        while data:
            n = os.pwrite(self.fd, data, self.written)
            self.written += n
            data = data[n:]

    def close(self):
        self.flush()
        os.close(self.fd)

    def intact(self):
        return hashlib.sha256(self.path.read_bytes()).digest() == self.digest.digest()


def write_lines(root, run, device, start, lines, batch):
    hour = start.astimezone().strftime('%Y%m%d_%H')
    sources = [Source(root, run, f'{device}/MainLogger/{t}/{hour}_{t}.jsonl') for t in smoke.MAIN_TYPES]
    sources += [Source(root, run, f'{device}/SideLogger/{t}_{hour}.jsonl') for t in smoke.SIDE_TYPES]
    app = sources[len(smoke.MAIN_TYPES)]
    app.append('{깨진 JSON 줄')
    app.append('{"lvl":"WARN","grp":"MOT","ev":"HALT","data":{"mth":"시각 없음"}}')
    app.append(smoke.record(start, 'INFO', 'DEV', 'NOTES', {'mth': '긴 줄', 'pad': '가' * 30000}))
    sources[0].append(smoke.record(start, 'INFO', 'SEQ', 'PHASE_SHIFT', {'mth': 'crlf'}), crlf=True)
    levels = ('INFO', 'DEBUG', 'WARN', 'ERROR')
    for i in range(lines):
        at = start + dt.timedelta(milliseconds=i)
        data = {'mth': '합성시험', 'i': i, 'axis': i % 7, 'v': round(i * 0.37, 2), 'note': 'x' * (i % 160)}
        sources[i % len(sources)].append(smoke.record(at, levels[i % 4], 'SYN', f'EV_{i % 23}', data))
        if (i + 1) % (batch * len(sources)) == 0:
            for s in sources:
                s.flush()
    for s in sources:
        s.close()
    broken = [s.path.name for s in sources if not s.intact()]
    if broken:
        raise RuntimeError(f'written files differ from intended bytes: {broken}')
    return sources


def send_direct(lb, run, device, encoding, count, results):
    """반대 인코딩으로 직접 보낸다(섞인 입력). source는 디스크에 없는 이름이라 agent가 읽지 않는다."""
    for n in range(count):
        src = f'/logs/{run}/{device}/SideLogger/SIDEA_direct-{encoding}-{n}.jsonl'
        envs = []
        for off in range(50):
            raw = smoke.record(smoke.utc_now(), 'INFO', 'DIRECT', 'MIXED', {'mth': '섞인 입력', 'n': n, 'off': off})
            envs.append({'collected_at': smoke.iso_ms(smoke.utc_now()), 'source': src, 'offset': off * 1000,
                         'raw': raw, 'device_id': device})
            results['expected'][(src[len('/logs/'):], off * 1000)] = raw
        body = ''.join(json.dumps(e, ensure_ascii=False) + '\n' for e in envs).encode()
        headers = {'Content-Type': 'application/x-ndjson'}
        if encoding == 'gzip':
            body = gzip.compress(body)
            headers['Content-Encoding'] = 'gzip'
        status, _ = smoke.http('POST', f'{lb}/api/v1/logs', body, headers)
        results['statuses'].append(status)
        time.sleep(0.3)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--mode', required=True, choices=ENCODINGS, help='OHT_AGENT_COMPRESS로 켜 둔 agent 모드(gzip 또는 빈 값=identity)')
    ap.add_argument('--runs-root', default=str(ROOT / 'data/scratch/SRV-208/runs'))
    ap.add_argument('--device', default='OHT-0001', help='agent OHT_DEVICE_ID와 같아야 한다')
    ap.add_argument('--lb', default='http://lb:80')
    ap.add_argument('--clickhouse', default='http://clickhouse:8123')
    ap.add_argument('--ch-user', default='oht')
    ap.add_argument('--ch-password', default='oht_local_dev')
    ap.add_argument('--ingest', action='append', help='수신 서버 actuator 주소. 기본 ingest-1 · ingest-2')
    ap.add_argument('--lines', type=int, default=20000)
    ap.add_argument('--write-batch', type=int, default=20, help='파일마다 한 번에 쓰는 줄 수(항상 완전한 줄)')
    ap.add_argument('--mixed', type=int, default=0, help='반대 인코딩으로 직접 보낼 요청 수(요청당 50줄)')
    ap.add_argument('--timeout', type=float, default=300)
    ap.add_argument('--output')
    a = ap.parse_args()
    ingests = a.ingest or ['http://ingest-1:8080', 'http://ingest-2:8080']
    other = 'gzip' if a.mode == 'identity' else 'identity'

    ch = smoke.ClickHouse(a.clickhouse, a.ch_user, a.ch_password)
    failures = []

    def check(ok, what):
        print(('PASS ' if ok else 'FAIL ') + what)
        if not ok:
            failures.append(what)

    before = snapshot(ingests)
    start = smoke.utc_now()
    run = f'srv211-{a.mode}-' + start.strftime('%Y%m%dT%H%M%SZ')
    sources = write_lines(Path(a.runs_root), run, a.device, start, a.lines, a.write_batch)
    expected = {(s.source, off): raw for s in sources for off, raw in s.expected.items()}
    written = sum(s.size for s in sources)
    print(f'run={run} mode={a.mode} files={len(sources)} lines={len(expected)} bytes={written}')

    direct = {'expected': {}, 'statuses': []}
    sender = threading.Thread(target=send_direct, args=(a.lb, run, a.device, other, a.mixed, direct))
    sender.start()
    t0 = time.monotonic()
    sender.join()
    expected.update(direct['expected'])
    check(all(s == 200 for s in direct['statuses']), f'direct {other} requests 200 ({direct["statuses"]})')

    def logical():
        return int(ch.rows('SELECT count() AS n FROM logs FINAL WHERE device_id={d:String} AND startsWith(source, {p:String})',
                           d=a.device, p=run + '/')[0]['n'])

    got = smoke.wait_until(lambda: logical() >= len(expected), a.timeout, 1)
    elapsed = time.monotonic() - t0
    check(got is not None, f'all lines stored within {a.timeout:.0f}s (expected {len(expected)}, got {logical()}, {elapsed:.1f}s)')
    time.sleep(2)  # 마지막 응답의 메트릭 기록 여유
    after = snapshot(ingests)

    stored = {(r['source'], int(r['offset'])): r['raw'] for r in ch.rows(
        'SELECT source, toString(`offset`) AS offset, raw FROM logs FINAL '
        'WHERE device_id={d:String} AND startsWith(source, {p:String})', d=a.device, p=run + '/')}
    missing = [k for k in expected if k not in stored]
    extra = [k for k in stored if k not in expected]
    mismatched = [k for k in expected if k in stored and stored[k] != expected[k]]
    check(not missing and not extra and not mismatched,
          f'identity/raw match: expected={len(expected)} stored={len(stored)} missing={len(missing)} '
          f'extra={len(extra)} raw_mismatch={len(mismatched)}')

    d = deltas(before, after)
    check(d[a.mode]['requests'] > 0, f'server saw agent requests tagged encoding={a.mode} ({d[a.mode]["requests"]})')
    check(d[other]['requests'] == a.mixed,
          f'encoding={other} requests only from direct mixed sends ({d[other]["requests"]} == {a.mixed})')
    rejected = {k: v for k, v in d['results'].items() if k != 'accepted' and v}
    check(not rejected, f'no rejections or Kafka 503 ({rejected or 0})')
    check(d['results']['accepted'] == d['identity']['requests'] + d['gzip']['requests'],
          f'accepted {d["results"]["accepted"]} == sized requests')
    check(d[a.mode]['inflated_max_window'] <= 8 * 1024 * 1024, 'agent request inflated size within 8 MiB')

    lat = sorted(float(r['s']) for r in ch.rows(
        'SELECT toFloat64(stored_at - collected_at) AS s FROM logs FINAL '
        'WHERE device_id={d:String} AND startsWith(source, {p:String}) AND NOT positionUTF8(source, \'SIDEA_direct-\')',
        d=a.device, p=run + '/'))
    latency = {'p50': round(statistics.median(lat), 3), 'p95': round(lat[max(0, int(len(lat) * 0.95) - 1)], 3),
               'max': round(lat[-1], 3), 'n': len(lat)} if lat else None
    for enc in ENCODINGS:
        print(f'INFO {enc}: {json.dumps(d[enc])}')
    print(f'INFO results: {json.dumps(d["results"])} per_ingest: {json.dumps(d["per_ingest_requests"])}')
    print(f'INFO collected->stored seconds {latency}')

    if a.output:
        out = Path(a.output)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps({
            'run': run, 'mode': a.mode, 'started_at': smoke.iso_ms(start), 'lines': len(expected) - len(direct['expected']),
            'bytes_written': written, 'mixed_direct_requests': a.mixed, 'mixed_direct_encoding': other,
            'stored_wait_seconds': round(elapsed, 1), 'deltas': d, 'collected_to_stored_seconds': latency,
            'failures': failures}, ensure_ascii=False, indent=2), encoding='utf-8')
    print(f'RESULT {"PASS" if not failures else "FAIL"} run={run} checks_failed={len(failures)}')
    return 0 if not failures else 1


if __name__ == '__main__':
    sys.exit(main())
