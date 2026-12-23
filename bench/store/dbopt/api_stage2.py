"""Real API check for decision 0046 on the external SSD DB: start a backend jar (profile api) against it, send
POST /api/v1/logs/search first pages (7 days to the dense load end, limit 500) for a few text cases, then stop it.
Run once with the dev jar and once with the changed jar and compare time and the row identities (hash only).
Read only. Terms are picked from the data and never printed.
  python api_stage2.py <label> <jar> [port]
"""
import hashlib, json, os, subprocess, sys, time, urllib.request
from datetime import timedelta
import ch
ch.URL = 'http://127.0.0.1:28123/'
import pages as P
import suite_search as U

label, jar = sys.argv[1], sys.argv[2]
port = int(sys.argv[3]) if len(sys.argv) > 3 else 18990
p = U.pick(P.T)
start, end = P.END - timedelta(days=7), P.END
iso = lambda d: d.strftime('%Y-%m-%dT%H:%M:%S.000Z')
cases = {'text_phrase': p['phrase'], 'text_common2': p['common2'], 'text_rare2': p['rare2'],
         'text_rare_word': p['rare_word'], 'text_nomatch': 'qzxjvwk'}
env = {**os.environ, 'SPRING_PROFILES_ACTIVE': 'api', 'SERVER_PORT': str(port),
       'OHT_STORE_CLICKHOUSE_URL': 'http://127.0.0.1:28123',
       # This run only: 2 GiB and 600 s per query; the default 10 s cannot finish all cases.
       'OHT_STORE_CLICKHOUSE_QUERY_TIMEOUT': '600s', 'OHT_STORE_CLICKHOUSE_QUERY_MAX_MEMORY_BYTES': '2147483648'}
log = open(f'results/api-stage2-{label}.log', 'w')
proc = subprocess.Popen([os.environ.get('JAVA_BIN', 'java'), '-Xmx1g', '-jar', jar], env=env, stdout=log, stderr=subprocess.STDOUT)
try:
    for _ in range(120):
        try:
            if urllib.request.urlopen(f'http://127.0.0.1:{port}/actuator/health/liveness', timeout=2).status == 200:
                break
        except Exception:
            time.sleep(1)
    else:
        raise SystemExit('api did not start')
    for case, term in cases.items():
        body = json.dumps({'from': iso(start), 'to': iso(end), 'text': term, 'limit': 500}).encode()
        req = urllib.request.Request(f'http://127.0.0.1:{port}/api/v1/logs/search', data=body,
                                     headers={'Content-Type': 'application/json'})
        t0 = time.time()
        try:
            with urllib.request.urlopen(req, timeout=900) as r:
                status, data = r.status, json.loads(r.read())
        except urllib.error.HTTPError as e:
            status, data = e.code, {}
        wall = round(time.time() - t0, 2)
        rows = data.get('rows', [])
        ident = hashlib.sha256(json.dumps([(x['device_id'], x['source'], x['offset']) for x in rows]).encode()).hexdigest()[:12]
        print(json.dumps({'label': label, 'case': case, 'status': status, 'wall_s': wall, 'rows': len(rows),
                          'identity_hash': ident}), flush=True)
finally:
    proc.terminate()
    try:
        proc.wait(30)
    except subprocess.TimeoutExpired:
        proc.kill()
