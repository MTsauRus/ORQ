"""실제 LB 설정 + 합성 upstream의 공개 행동 검사. 전용 시험 compose에서만 실행."""
from __future__ import annotations

import argparse
import hashlib
import http.client
import json
import time
from collections import Counter
from urllib.parse import urlsplit


def connection(base):
    u = urlsplit(base)
    if u.scheme != 'http':
        raise ValueError('HTTP test endpoint required')
    return http.client.HTTPConnection(u.hostname, u.port or 80, timeout=10)


def request(base, method, path, body=None, headers=None, conn=None, chunked=False):
    client = conn or connection(base)
    try:
        client.request(method, path, body, headers or {}, encode_chunked=chunked)
        r = client.getresponse()
        data = r.read()
        try:
            value = json.loads(data)
        except (ValueError, UnicodeDecodeError):
            value = None
        return r.status, dict(r.getheaders()), value
    finally:
        if conn is None:
            client.close()


def reset(nodes, mode='ok'):
    for node in nodes:
        assert request(node, 'POST', '/__control', json.dumps({'mode': mode, 'reset': True}).encode())[0] == 200


def events(nodes):
    return [event for node in nodes for event in request(node, 'GET', '/__events')[2]]


def assert_routes(base, nodes):
    reset(nodes)
    body = '{"synthetic":"가짜 로그\\n한 줄"}\n'.encode()
    headers = {'Content-Type': 'application/x-ndjson', 'Content-Encoding': 'identity'}
    status, _, event = request(base, 'POST', '/api/v1/logs?trace=synthetic', body, headers)
    assert status == 200 and event['node'].startswith('ingest-'), 'POST ingest routing'
    assert event['sha256'] == hashlib.sha256(body).hexdigest() and event['length'] == len(body)
    assert event['content_type'] == headers['Content-Type'] and event['encoding'] == 'identity'
    assert event['query'] == 'trace=synthetic'
    for path in ['/api/v1/logs?deviceId=SYNTHETIC&limit=2', '/api/v1/logs/summary?deviceId=SYNTHETIC']:
        status, _, event = request(base, 'GET', path)
        assert status == 200 and event['node'] == 'api', 'GET api routing'
        assert event['query'] == path.split('?')[1]
    assert request(base, 'GET', '/healthz')[0] == 200
    for path in ['/actuator', '/actuator/health', '/actuator/metrics']:
        assert request(base, 'GET', path)[0] == 404, path
    for method in ['PUT', 'DELETE', 'PATCH']:
        assert request(base, method, '/api/v1/logs', b'')[0] == 405, method
    before = len(events(nodes))
    assert request(base, 'POST', '/api/v1/logs/wrong', body, headers)[0] == 404
    assert len(events(nodes)) == before, 'unknown ingestion path must not publish'


def assert_body_limit(base, nodes):
    body = b'x' * (8 * 1024 * 1024)
    for chunked in [False, True]:
        reset(nodes)
        payload = iter([body[:4000000], body[4000000:]]) if chunked else body
        status, _, event = request(base, 'POST', '/api/v1/logs', payload,
                                   {'Content-Type': 'application/x-ndjson'}, chunked=chunked)
        assert status == 200 and event['length'] == len(body), '8 MiB boundary'
        before = len(events(nodes))
        payload = iter([body, b'x']) if chunked else body + b'x'
        # Server may reject an explicit oversize Content-Length before upload completes.
        try:
            status, _, _ = request(base, 'POST', '/api/v1/logs', payload,
                                   {'Content-Type': 'application/x-ndjson'}, chunked=chunked)
        except (BrokenPipeError, ConnectionResetError):
            if chunked:
                raise
            c = connection(base)
            c.putrequest('POST', '/api/v1/logs')
            c.putheader('Content-Length', str(len(body) + 1))
            c.endheaders()
            r = c.getresponse(); status = r.status; r.read(); c.close()
        assert status == 413, 'oversize rejected'
        assert len(events(nodes)) == before, 'oversize must not reach upstream'


def assert_keepalive(base, nodes):
    reset(nodes)
    c = connection(base)
    sockets = []
    try:
        for _ in range(20):
            status, _, _ = request(base, 'POST', '/api/v1/logs', b'{}\n', conn=c)
            assert status == 200
            sockets.append(c.sock.getsockname())
    finally:
        c.close()
    assert len(set(sockets)) == 1, 'front TCP connection not reused'
    hits = events(nodes)
    for node in ['ingest-1', 'ingest-2']:
        selected = [e for e in hits if e['node'] == node]
        assert len(selected) > 1 and len({e['connection'] for e in selected}) < len(selected), 'upstream TCP reuse'


def assert_distribution(base, nodes):
    reset(nodes)
    c = connection(base)
    try:
        for _ in range(100):
            assert request(base, 'POST', '/api/v1/logs', b'{}\n', conn=c)[0] == 200
    finally:
        c.close()
    counts = Counter(e['node'] for e in events(nodes))
    assert counts == {'ingest-1': 50, 'ingest-2': 50}, f'single worker round-robin: {counts}'


def assert_no_post_replay(base, nodes):
    ingest = nodes[:2]
    for mode, expected in [('503', 503), ('drop', 502), ('delay', 504)]:
        reset(ingest, mode)
        status, headers, _ = request(base, 'POST', '/api/v1/logs', b'{}\n', {'X-Probe-Id': mode})
        assert status == expected, f'{mode}: expected {expected}, got {status}'
        hits = [e for e in events(ingest) if e['probe'] == mode]
        assert len(hits) == 1, f'POST replay: {len(hits)}'
        if mode == '503':
            assert headers.get('Retry-After') == '5'
        reset(ingest)
        # fail_timeout of the test configuration must expire before next failure mode.
        time.sleep(11)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--base-url', default='http://127.0.0.1:18001')
    ap.add_argument('--nodes', nargs=3, default=['http://127.0.0.1:18011','http://127.0.0.1:18012','http://127.0.0.1:18013'])
    args = ap.parse_args()
    for test in [assert_routes, assert_body_limit, assert_keepalive, assert_distribution, assert_no_post_replay]:
        test(args.base_url, args.nodes)
        print('PASS', test.__name__, flush=True)
    print('PASS proxy contract suite')


if __name__ == '__main__':
    main()
