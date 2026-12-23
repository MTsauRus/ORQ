"""QA-916 · 실험 중 조회 부하. 03 대시보드의 조회 API 패널을 실제 값으로 보려고 수집과 함께 돌린다.

    python bench/obs/query_traffic.py --base http://<S IP> --seconds 600

LB 를 거쳐 목록 · 요약 · 검색 · 내용 검색을 섞어 보내고 SSE 연결을 유지한다. 읽기만 하며 저장소에 쓰지 않는다.
응답 본문(로그 원문)은 읽어서 바로 버린다. 남기는 것은 상태코드 · 소요 시간 · SSE 이벤트 수뿐이다.
"""
from __future__ import annotations

import argparse
import collections
import datetime as dt
import http.client
import json
import sys
import threading
import time
import urllib.parse

KINDS = ('list', 'summary', 'search', 'content_search')
TIMEOUT = 30
SSE_RETRY_SECONDS = 3


def stamp(t: float) -> str:
    return dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


def request_for(kind: str, now: float, window: int) -> tuple[str, str, dict | None]:
    """(메서드, 경로, JSON 본문). 시간 창은 요청마다 지금 기준으로 다시 잡는다."""
    start, end = stamp(now - window), stamp(now)
    query = urllib.parse.urlencode({'from': start, 'to': end})
    body = {'from': start, 'to': end, 'limit': 50}
    return {
        'list': ('GET', f'/api/v1/logs?{query}&limit=50', None),
        'summary': ('GET', f'/api/v1/logs/summary?{query}', None),
        'search': ('POST', '/api/v1/logs/search', body),
        'content_search': ('POST', '/api/v1/logs/search/legacy', body),
    }[kind]


class Stats:
    def __init__(self):
        self.lock = threading.Lock()
        self.codes = collections.defaultdict(collections.Counter)
        self.millis = collections.defaultdict(list)
        self.sse_events = 0

    def add(self, name: str, status, millis: float | None = None) -> None:
        with self.lock:
            self.codes[name][str(status)] += 1
            if millis is not None:
                self.millis[name].append(millis)

    def summary(self) -> dict:
        with self.lock:
            out = {}
            for name, codes in sorted(self.codes.items()):
                row = {'status': dict(codes)}
                values = sorted(self.millis[name])
                if values:
                    row['p50Ms'] = round(values[len(values) // 2], 1)
                    row['p95Ms'] = round(values[min(int(len(values) * 0.95), len(values) - 1)], 1)
                out[name] = row
            return {'requests': out, 'sseEvents': self.sse_events}


def connect(base: str, timeout: float = TIMEOUT) -> http.client.HTTPConnection:
    url = urllib.parse.urlsplit(base)
    return http.client.HTTPConnection(url.hostname, url.port or 80, timeout=timeout)


def send(base: str, method: str, path: str, body: dict | None) -> int | str:
    conn = connect(base)
    try:
        headers = {'Content-Type': 'application/json'} if body is not None else {}
        conn.request(method, path, json.dumps(body) if body is not None else None, headers)
        response = conn.getresponse()
        response.read()
        return response.status
    except OSError as e:
        return type(e).__name__
    finally:
        conn.close()


def query_loop(base: str, deadline: float, pace: float, window: int, first: int, stats: Stats) -> None:
    i = first
    while time.time() < deadline:
        kind = KINDS[i % len(KINDS)]
        i += 1
        started = time.perf_counter()
        status = send(base, *request_for(kind, time.time(), window))
        elapsed = time.perf_counter() - started
        stats.add(kind, status, elapsed * 1000)
        time.sleep(max(0.0, min(pace - elapsed, deadline - time.time())))


def sse_loop(base: str, deadline: float, stats: Stats) -> None:
    while time.time() < deadline:
        conn = connect(base)
        try:
            conn.request('GET', '/api/v1/logs/stream', headers={'Accept': 'text/event-stream'})
            response = conn.getresponse()
            stats.add('sse_connect', response.status)
            while response.status == 200 and time.time() < deadline:
                line = response.readline()
                if not line:
                    break
                if line.startswith(b'event:'):
                    with stats.lock:
                        stats.sse_events += 1
        except OSError as e:
            stats.add('sse_connect', type(e).__name__)
        finally:
            conn.close()
        # 서버가 끊거나(resync_required) 상한에 걸리면 조금 쉬고 다시 붙는다.
        time.sleep(max(0.0, min(SSE_RETRY_SECONDS, deadline - time.time())))


def run(base: str, seconds: float, rps: float, workers: int, sse: int, window: int) -> dict:
    deadline = time.time() + seconds
    stats = Stats()
    pace = workers / rps
    threads = [threading.Thread(target=query_loop, args=(base, deadline, pace, window, n, stats), daemon=True)
               for n in range(workers)]
    # SSE 는 다음 이벤트를 기다리다 끝날 수 있어 끝을 기다리지 않는다(daemon).
    streams = [threading.Thread(target=sse_loop, args=(base, deadline, stats), daemon=True) for _ in range(sse)]
    for t in threads + streams:
        t.start()
    for t in threads:
        t.join()
    return stats.summary()


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description='Read-only query traffic during an experiment')
    parser.add_argument('--base', required=True, help='LB 주소, 예 http://192.168.0.10')
    parser.add_argument('--seconds', type=float, default=600)
    parser.add_argument('--rps', type=float, default=2, help='조회 요청 합계(요청/초)')
    parser.add_argument('--workers', type=int, default=2, help='동시 조회 수')
    parser.add_argument('--sse', type=int, default=1, help='유지할 SSE 연결 수')
    parser.add_argument('--window-seconds', type=int, default=300, help='조회할 시간 창')
    args = parser.parse_args(argv)
    if args.rps <= 0 or args.workers < 1:
        parser.error('--rps must be > 0 and --workers >= 1')
    result = run(args.base, args.seconds, args.rps, args.workers, args.sse, args.window_seconds)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    ok = sum(codes['status'].get('200', 0) for codes in result['requests'].values())
    return 0 if ok else 1


if __name__ == '__main__':
    sys.exit(main())
