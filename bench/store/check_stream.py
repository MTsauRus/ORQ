"""Real Spring SSE checks on synthetic ClickHouse data. Kafka is not exercised.

Run from the repo root with the uv venv interpreter. Existing data is preserved.
Requires the dedicated oht-store stack.
"""
import argparse
import datetime as dt
import json
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

import verify as store


from check_search import fixture, insert


class Stream:
    def __init__(self, base, device=None):
        suffix = '' if device is None else '?' + urllib.parse.urlencode({'deviceId': device})
        self.response = urllib.request.urlopen(urllib.request.Request(base + '/api/v1/logs/stream' + suffix,
                                                headers={'Accept': 'text/event-stream'}), timeout=15)

    def event(self, wanted):
        deadline = time.monotonic() + 20
        event, payload = '', []
        while time.monotonic() < deadline:
            raw = self.response.readline()
            if not raw:
                raise EOFError('stream ended before ' + wanted)
            line = raw.decode('utf-8').rstrip('\r\n')
            if not line:
                if event == wanted:
                    return json.loads('\n'.join(payload))
                if event in ('resync_required', 'stream_error'):
                    raise AssertionError('unexpected stream event ' + event + ': ' + ''.join(payload))
                event, payload = '', []
            elif line.startswith('event:'):
                event = line[6:].strip()
            elif line.startswith('data:'):
                payload.append(line[5:].strip())
        raise TimeoutError('SSE event ' + wanted)

    def close(self):
        self.response.close()


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--base-url', default='http://127.0.0.1:18080')
    ap.add_argument('--output', default='bench/results/STO-401/stream.json')
    args = ap.parse_args()
    base = args.base_url.rstrip('/')
    report = {'scope': 'Direct synthetic DB inserts -> real Spring API; no Kafka',
              'startedAt': dt.datetime.now(dt.timezone.utc).isoformat(), 'checks': [], 'passed': False}
    streams = []

    def check(name, value):
        report['checks'].append({'name': name, 'pass': bool(value)})
        if not value:
            raise AssertionError(name)
        print('PASS ' + name, flush=True)

    def http(path, body=None, headers=None):
        encoded = None if body is None else json.dumps(body).encode('utf-8')
        request = urllib.request.Request(base + path, data=encoded,
                    headers=headers or {'Content-Type': 'application/json'})
        try:
            response = urllib.request.urlopen(request, timeout=20)
        except urllib.error.HTTPError as exc:
            response = exc
        with response:
            return response.status, json.loads(response.read())

    try:
        tag = uuid.uuid4().hex[:10]
        stream_device = 'LIVE-' + tag
        s = Stream(base, stream_device); streams.append(s)
        ready = s.event('ready')
        check('sse_ready_and_headers', ready['pollIntervalMillis'] == 2000 and not ready['durableResume'] and
              s.response.headers.get_content_type() == 'text/event-stream' and s.response.headers.get('X-Accel-Buffering') == 'no')
        live = fixture(stream_device, 0, {'message': 'live synthetic'})
        # Old event time proves delivery follows storage time, not event time.
        live['event_time'] = '2020-01-01 00:00:00.000'
        started = time.monotonic()
        insert([live])
        row = s.event('log')
        report['observedDeliveryMillis'] = round((time.monotonic() - started) * 1000)
        check('sse_receives_newly_stored_old_event', row['deviceId'] == stream_device and row['eventTime'].startswith('2020-01-01') and isinstance(row['dataJson'], dict))
        s.close(); streams.remove(s)
        reconnect = Stream(base, stream_device); streams.append(reconnect)
        reconnect.event('ready')
        check('sse_reconnect_replays_overlap', reconnect.event('log')['offset'] == 0)
        reconnect.close(); streams.remove(reconnect)
        status, error = http('/api/v1/logs/stream', headers={'Accept': 'text/event-stream', 'Last-Event-ID': '1'})
        check('sse_rejects_unsupported_resume_as_json', status == 400 and error['error'] == 'INVALID_QUERY')
        status, _ = http('/api/v1/logs/stream?deviceId=invalid%2Fid', headers={'Accept': 'text/event-stream'})
        check('sse_rejects_bad_device', status == 400)

        global_stream = Stream(base); streams.append(global_stream)
        global_stream.event('ready')
        insert([fixture('GLOBAL-' + tag, 0, {'message': 'global live synthetic'})])
        global_row = None
        for _ in range(20):
            global_row = global_stream.event('log')
            if global_row['deviceId'] == 'GLOBAL-' + tag:
                break
        check('sse_global_subscription_receives_device', global_row['deviceId'] == 'GLOBAL-' + tag)
        global_stream.close(); streams.remove(global_stream)

        overloaded = 'OVERLOAD-' + tag
        insert([fixture(overloaded, i, {}) for i in range(1001)])
        over = Stream(base, overloaded); streams.append(over)
        over.event('ready')
        check('sse_overflow_requests_resync', over.event('resync_required')['reason'] == 'too_many_recent_logs')
        over.close(); streams.remove(over)
        # Let the server's heartbeat observe the earlier client disconnects before filling capacity.
        time.sleep(3)
        for i in range(4):
            deadline = time.monotonic() + 15
            while True:
                try:
                    connection = Stream(base, 'CAPACITY-' + tag + '-' + str(i))
                    break
                except urllib.error.HTTPError as exc:
                    if exc.code != 503 or time.monotonic() >= deadline:
                        raise
                    exc.close()
                    time.sleep(0.5)
            streams.append(connection)
            connection.event('ready')
        status, error = http('/api/v1/logs/stream', headers={'Accept': 'text/event-stream'})
        check('sse_connection_capacity_returns_json_503', status == 503 and error['error'] == 'STORE_UNAVAILABLE')
        for connection in streams:
            connection.close()
        streams.clear()
        report['passed'] = True
    except Exception as exc:
        report['error'] = str(exc)
        raise
    finally:
        for connection in streams:
            connection.close()
        output = store.ROOT / args.output
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(report, indent=2) + '\n', encoding='utf-8')
        print('RESULT ' + str(output), flush=True)


if __name__ == '__main__':
    main()
