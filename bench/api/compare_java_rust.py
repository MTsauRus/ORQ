"""DSH-517: Java (Spring) vs Rust query API, same ClickHouse.

  diff  : build requests from sampled DB rows, send each to both servers, compare status, key headers and body
          (byte-identical, JSON-equal, or different with the first differing path). Pages are followed by cursor.
  perf  : fixed request mix at several concurrencies against each server; latency percentiles, throughput, errors.

Bodies and sampled values come from confidential logs, so full request/response pairs go only under data/.
The summary (counts, timings, request kinds) is safe to share.

  python bench/api/compare_java_rust.py diff --java http://127.0.0.1:18080 --rust http://127.0.0.1:18081 \
      --clickhouse http://127.0.0.1:38123 --out data/scratch/DSH-517/diff --summary bench/results/DSH-517/diff.json
"""
import argparse
import base64
import concurrent.futures as cf
import datetime as dt
import http.client
import json
import random
import statistics
import time
import urllib.parse
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CH_AUTH = 'Basic ' + base64.b64encode(b'oht:oht_local_dev').decode()
HEADERS = ('content-type', 'cache-control', 'retry-after')


def ch(url, sql):
    u = urllib.parse.urlsplit(url)
    c = http.client.HTTPConnection(u.hostname, u.port, timeout=120)
    c.request('POST', '/?default_format=JSONEachRow&output_format_json_quote_64bit_integers=0', sql.encode(),
              {'Authorization': CH_AUTH})
    r = c.getresponse()
    body = r.read()
    if r.status != 200:
        raise RuntimeError('clickhouse ' + body[:300].decode(errors='replace'))
    return [json.loads(x) for x in body.splitlines() if x.strip()]


def call(base, method, path, query=None, body=None, timeout=60):
    u = urllib.parse.urlsplit(base)
    target = path + ('?' + urllib.parse.urlencode(query, doseq=True) if query else '')
    c = http.client.HTTPConnection(u.hostname, u.port, timeout=timeout)
    data = None if body is None else (body if isinstance(body, bytes) else json.dumps(body).encode())
    headers = {'Content-Type': 'application/json'} if data is not None else {}
    start = time.perf_counter()
    c.request(method, target, data, headers)
    r = c.getresponse()
    raw = r.read()
    elapsed = time.perf_counter() - start
    hdr = {k: r.getheader(k) for k in HEADERS if r.getheader(k) is not None}
    c.close()
    return r.status, hdr, raw, elapsed


def iso(t):
    return t.strftime('%Y-%m-%dT%H:%M:%S.') + f'{t.microsecond // 1000:03d}Z'


def parse_time(s):
    return dt.datetime.fromisoformat(s.replace(' ', 'T')).replace(tzinfo=dt.timezone.utc)


def first_difference(a, b, path='$'):
    if type(a) is not type(b):
        return path, 'type'
    if isinstance(a, dict):
        if list(a.keys()) != list(b.keys()):
            return path, 'keys ' + str(sorted(set(a) ^ set(b)) or 'order')
        for k in a:
            d = first_difference(a[k], b[k], f'{path}.{k}')
            if d:
                return d
        return None
    if isinstance(a, list):
        if len(a) != len(b):
            return path, f'length {len(a)} vs {len(b)}'
        for i, (x, y) in enumerate(zip(a, b)):
            d = first_difference(x, y, f'{path}[{i}]')
            if d:
                return d
        return None
    return None if a == b else (path, 'value')


def next_cursor(doc):
    if not isinstance(doc, dict):
        return None
    for key in ('next_cursor', 'nextCursor'):
        if doc.get(key):
            return key, doc[key]
    return None


def requests_from_db(clickhouse, samples, seed):
    random.seed(seed)
    anchors = ch(clickhouse, f"""
        SELECT device_id, source, offset, toString(event_time) AS t, type, level, logger, grp, method,
               carrier_id, port_id, node, alarm_code, is_error, search_text
        FROM oht.logs_v2 WHERE event_time > '2020-01-01' AND event_time < '2029-01-01'
        ORDER BY cityHash64(device_id, source, offset) LIMIT {samples}""")
    reqs = []

    def add(kind, method, path, query=None, body=None, pages=1):
        reqs.append(dict(kind=kind, method=method, path=path, query=query, body=body, pages=pages))

    for a in anchors:
        t = parse_time(a['t'])
        d1h = (iso(t - dt.timedelta(minutes=30)), iso(t + dt.timedelta(minutes=30)))
        d6h = (iso(t - dt.timedelta(hours=3)), iso(t + dt.timedelta(hours=3)))
        dev = a['device_id']
        words = [w for w in (a['search_text'] or '').split() if len(w) >= 3]
        word = random.choice(words) if words else None
        # GET list / summary / noise (LogQueryController)
        for noise in (None, 'exclude', 'only'):
            q = dict(deviceId=dev, **{'from': d6h[0], 'to': d6h[1]}, limit=50)
            if noise:
                q['noise'] = noise
            add('get_logs' + ('_' + noise if noise else ''), 'GET', '/api/v1/logs', q)
        add('summary', 'GET', '/api/v1/logs/summary', {'deviceId': dev, 'from': d6h[0], 'to': d6h[1]})
        add('noise_summary', 'GET', '/api/v1/logs/noise', {'deviceId': dev, 'from': d6h[0], 'to': d6h[1]})
        # GET /search (DSH-503) cursor pages, context (page-number mode was removed; see err_page_mode)
        add('get_search_device', 'GET', '/api/v1/logs/search',
            {'deviceIds': dev, 'from': d6h[0], 'to': d6h[1], 'limit': 100}, pages=3)
        add('get_search_all_asc', 'GET', '/api/v1/logs/search',
            {'from': d1h[0], 'to': d1h[1], 'order': 'asc', 'limit': 200, 'levels': a['level']}, pages=2)
        add('context', 'GET', '/api/v1/logs/context', {'deviceId': dev, 'source': a['source'], 'offset': a['offset']})
        # detail
        add('detail', 'GET', '/api/v1/logs/detail', {'device_id': dev, 'source': a['source'], 'offset': a['offset']})
        # POST /search (documented) variants
        base = {'from': d6h[0], 'to': d6h[1], 'limit': 100}
        variants = {
            'all_devices': {},
            'device': {'device_ids': [dev]},
            'types': {'types': [a['type']]} if a['type'] else None,
            'levels': {'levels': [a['level']]} if a['level'] else None,
            'loggers': {'loggers': [a['logger']]} if a['logger'] else None,
            'groups': {'groups': [a['grp']]} if a['grp'] else None,
            'method': {'method': a['method']} if a['method'] else None,
            'only_errors': {'only_errors': True},
            'text_word': {'text': word} if word else None,
            'text_2char': {'text': word[:2]} if word else None,
            'carrier_exact': {'carrier_id': {'value': a['carrier_id'], 'match': 'exact'}} if a['carrier_id'] else None,
            'carrier_prefix': {'carrier_id': {'value': a['carrier_id'][:3], 'match': 'prefix'}} if a['carrier_id'] else None,
            'port_exact': {'port_id': {'value': a['port_id'], 'match': 'exact'}} if a['port_id'] else None,
            'node': {'node': a['node']} if a['node'] is not None else None,
            'alarm': {'alarm_code': a['alarm_code']} if a['alarm_code'] is not None else None,
            'noise_exclude': {'noise': 'exclude'},
            'noise_only': {'noise': 'only'},
            'device_text': {'device_ids': [dev], 'text': word} if word else None,
        }
        for name, extra in variants.items():
            if extra is not None:
                add('post_search_' + name, 'POST', '/api/v1/logs/search', body={**base, **extra}, pages=3)
        add('failures_search', 'POST', '/api/v1/logs/failures/search', body={**base, 'device_ids': [dev]}, pages=2)
        # legacy POST search (tokens / contains / data)
        if word:
            add('legacy_tokens', 'POST', '/api/v1/logs/search/legacy', body=
                {'from': d6h[0], 'to': d6h[1], 'text': word, 'limit': 100}, pages=2)
            add('legacy_contains', 'POST', '/api/v1/logs/search/legacy', body=
                {'from': d6h[0], 'to': d6h[1], 'deviceIds': [dev], 'text': word[:4], 'textMode': 'contains'}, pages=2)
        add('legacy_data', 'POST', '/api/v1/logs/search/legacy', body=
            {'from': d6h[0], 'to': d6h[1], 'dataConditions': [{'path': 'seq', 'op': 'gte', 'value': 1}], 'limit': 50})
    # contract errors: same code, message and status are expected
    t = parse_time(anchors[0]['t'])
    bad = [
        ('err_window', 'GET', '/api/v1/logs', {'from': iso(t), 'to': iso(t + dt.timedelta(hours=30))}, None),
        ('err_from_missing', 'GET', '/api/v1/logs', {'to': iso(t)}, None),
        ('err_not_utc', 'GET', '/api/v1/logs/search', {'from': '2026-10-20T00:00:00+09:00', 'to': iso(t)}, None),
        ('err_limit', 'GET', '/api/v1/logs', {'from': iso(t), 'to': iso(t + dt.timedelta(hours=1)), 'limit': 0}, None),
        ('err_cursor', 'GET', '/api/v1/logs/search', {'from': iso(t), 'to': iso(t + dt.timedelta(minutes=30)),
                                                      'cursor': 'not-a-cursor'}, None),
        ('err_page_mode', 'GET', '/api/v1/logs/search', {'from': iso(t), 'to': iso(t + dt.timedelta(minutes=30)),
                                                         'page': 2}, None),
        ('err_unknown_field', 'POST', '/api/v1/logs/search', None, {'from': iso(t), 'to': iso(t), 'bogus': 1}),
        ('err_body_json', 'POST', '/api/v1/logs/search', None, b'{not json'),
        ('err_8days', 'POST', '/api/v1/logs/search', None,
         {'from': iso(t), 'to': iso(t + dt.timedelta(days=8))}),
        ('err_detail_missing', 'GET', '/api/v1/logs/detail', {'device_id': 'NO-SUCH', 'source': 'x', 'offset': 1}, None),
        ('err_legacy_mode', 'POST', '/api/v1/logs/search/legacy', None, {'textMode': 'regex', 'text': 'a'}),
        ('err_legacy_data_path', 'POST', '/api/v1/logs/search/legacy', None,
         {'dataConditions': [{'path': 'nope', 'op': 'eq', 'value': 1}]}),
    ]
    for kind, method, path, q, b in bad:
        reqs.append(dict(kind=kind, method=method, path=path, query=q, body=b, pages=1))
    return reqs


def compare_one(java, rust, req):
    out = []
    q, body = req['query'], req['body']
    for page in range(req['pages']):
        jr = call(java, req['method'], req['path'], q, body)
        rr = call(rust, req['method'], req['path'], q, body)
        rec = dict(kind=req['kind'], page=page, java_status=jr[0], rust_status=rr[0],
                   java_ms=round(jr[3] * 1000, 1), rust_ms=round(rr[3] * 1000, 1))
        if jr[0] != rr[0]:
            rec['result'] = 'status'
        elif jr[1] != rr[1]:
            rec['result'] = 'headers'
            rec['detail'] = [jr[1], rr[1]]
        elif jr[2] == rr[2]:
            rec['result'] = 'identical'
        elif call(java, req['method'], req['path'], q, body)[2] != jr[2]:
            # Java itself answers differently on a repeat (e.g. ties in sort order): not a port mismatch.
            rec['result'] = 'java_unstable'
        else:
            try:
                ja, ra = json.loads(jr[2]), json.loads(rr[2])
                d = first_difference(ja, ra)
                rec['result'] = 'json_equal' if d is None else 'different'
                if d:
                    rec['detail'] = d
            except ValueError:
                rec['result'] = 'different'
                rec['detail'] = ('$', 'not json')
        rec['_java'] = jr[2][:20000].decode(errors='replace')
        rec['_rust'] = rr[2][:20000].decode(errors='replace')
        out.append(rec)
        if rec['result'] not in ('identical', 'json_equal', 'java_unstable') or jr[0] != 200:
            break
        nc = next_cursor(json.loads(jr[2]))
        if not nc:
            break
        if req['method'] == 'GET':
            q = {**q, 'cursor': nc[1]}
            q.pop('page', None)
        else:
            body = {**body, 'cursor': nc[1]}
    return out


def diff(args):
    reqs = requests_from_db(args.clickhouse, args.samples, args.seed)
    results = []
    with cf.ThreadPoolExecutor(args.workers) as pool:
        for recs in pool.map(lambda r: compare_one(args.java, args.rust, r), reqs):
            results.extend(recs)
    private = Path(args.out)
    private.mkdir(parents=True, exist_ok=True)
    (private / 'pairs.jsonl').write_text('\n'.join(json.dumps(r, ensure_ascii=False) for r in results) + '\n',
                                         encoding='utf-8')
    by_kind = {}
    for r in results:
        k = by_kind.setdefault(r['kind'], dict(responses=0, identical=0, json_equal=0, java_unstable=0, different=0, status=0,
                                               headers=0, java_ms=[], rust_ms=[], statuses=set()))
        k['responses'] += 1
        k[r['result']] += 1
        k['java_ms'].append(r['java_ms'])
        k['rust_ms'].append(r['rust_ms'])
        k['statuses'].add(r['java_status'])
        if r['result'] in ('different', 'status', 'headers'):
            k.setdefault('first_mismatch', [r.get('detail'), r['java_status'], r['rust_status']])
    summary = dict(requests=len(reqs), responses=len(results),
                   totals={x: sum(1 for r in results if r['result'] == x)
                           for x in ('identical', 'json_equal', 'java_unstable', 'different', 'status', 'headers')},
                   by_kind={k: {**{x: v[x] for x in ('responses', 'identical', 'json_equal', 'java_unstable', 'different',
                                                    'status', 'headers')},
                                'statuses': sorted(v['statuses']),
                                'java_median_ms': statistics.median(v['java_ms']),
                                'rust_median_ms': statistics.median(v['rust_ms']),
                                **({'first_mismatch': v['first_mismatch']} if 'first_mismatch' in v else {})}
                            for k, v in sorted(by_kind.items())})
    Path(args.summary).parent.mkdir(parents=True, exist_ok=True)
    Path(args.summary).write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=str) + '\n',
                                  encoding='utf-8')
    print(json.dumps(summary['totals']))


def perf(args):
    reqs = [r for r in requests_from_db(args.clickhouse, args.samples, args.seed) if not r['kind'].startswith('err_')]
    mix = [r for r in reqs if r['kind'] in args.kinds.split(',')]
    report = dict(kinds=args.kinds.split(','), requests_in_mix=len(mix), runs=[])
    for name, base in [(n, args.java if n == 'java' else args.rust) for n in args.servers.split(',')]:
        for _ in range(args.warmup):
            for r in mix:
                call(base, r['method'], r['path'], r['query'], r['body'])
        for conc in [int(c) for c in args.concurrency.split(',')]:
            stop = time.perf_counter() + args.seconds
            lat, errors = [], 0

            def worker(i):
                nonlocal errors
                local, k = [], i
                while time.perf_counter() < stop:
                    r = mix[k % len(mix)]
                    k += conc
                    s, _, _, e = call(base, r['method'], r['path'], r['query'], r['body'])
                    if s != 200:
                        errors += 1
                    local.append(e)
                return local

            started = time.perf_counter()
            with cf.ThreadPoolExecutor(conc) as pool:
                for part in pool.map(worker, range(conc)):
                    lat.extend(part)
            wall = time.perf_counter() - started
            lat.sort()
            pct = lambda p: round(lat[min(len(lat) - 1, int(p * len(lat)))] * 1000, 1)
            run = dict(server=name, concurrency=conc, requests=len(lat), errors=errors,
                       rps=round(len(lat) / wall, 1), p50_ms=pct(0.5), p95_ms=pct(0.95), p99_ms=pct(0.99),
                       start=started, seconds=round(wall, 1))
            report['runs'].append(run)
            print(json.dumps(run))
    Path(args.summary).parent.mkdir(parents=True, exist_ok=True)
    Path(args.summary).write_text(json.dumps(report, indent=2) + '\n', encoding='utf-8')


def main():
    p = argparse.ArgumentParser()
    p.add_argument('mode', choices=['diff', 'perf'])
    p.add_argument('--java', required=True)
    p.add_argument('--rust', required=True)
    p.add_argument('--clickhouse', required=True)
    p.add_argument('--samples', type=int, default=30)
    p.add_argument('--seed', type=int, default=517)
    p.add_argument('--workers', type=int, default=4)
    p.add_argument('--out', default='data/scratch/DSH-517/diff')
    p.add_argument('--summary', default='bench/results/DSH-517/diff.json')
    p.add_argument('--kinds', default='get_logs,summary,detail,get_search_device,post_search_device,'
                                      'post_search_all_devices,post_search_text_word,legacy_tokens')
    p.add_argument('--concurrency', default='1,8,32')
    p.add_argument('--seconds', type=float, default=20)
    p.add_argument('--warmup', type=int, default=2)
    p.add_argument('--servers', default='java,rust')
    args = p.parse_args()
    out = (ROOT / args.out).resolve() if not Path(args.out).is_absolute() else Path(args.out)
    if args.mode == 'diff' and not out.is_relative_to((ROOT / 'data').resolve()):
        raise SystemExit('--out holds response bodies and must stay under data/')
    args.out = str(out)
    diff(args) if args.mode == 'diff' else perf(args)


if __name__ == '__main__':
    main()
