"""OPS-814 archive_experiment: 순수 함수와, 가짜 Prometheus(127.0.0.1 임시 포트)로 보관 폴더 계약을 확인한다. 합성 값만 쓴다.

test_runner_exporter 와 같이 Windows 의 일시 바인딩 실패(WinError 10014)는 한 번 재시도 뒤 skip.
"""
from __future__ import annotations

import gzip
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import sys
import tempfile
import threading
import unittest
import urllib.parse

sys.path.insert(0, str(Path(__file__).resolve().parent))
import archive_experiment as ax  # noqa: E402

T0 = 1_800_000_000.0


def start_server(case: unittest.TestCase, handler) -> ThreadingHTTPServer:
    last = None
    for _ in range(2):
        try:
            server = ThreadingHTTPServer(('127.0.0.1', 0), handler)
            break
        except OSError as e:
            last = e
    else:
        case.skipTest(f'cannot bind a local test server: {last}')
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    case.addCleanup(server.server_close)
    case.addCleanup(server.shutdown)
    return server


class PureFunctions(unittest.TestCase):
    def test_duration_and_when(self):
        self.assertEqual(ax.parse_duration('90s'), 90)
        self.assertEqual(ax.parse_duration('1h30m'), 5400)
        with self.assertRaises(ValueError):
            ax.parse_duration('abc')
        self.assertEqual(ax.parse_when('now', now=100.0), 100.0)
        self.assertEqual(ax.parse_when('now-30m', now=3600.0), 1800.0)
        self.assertEqual(ax.parse_when('-1h', now=3600.0), 0.0)
        epoch = ax.parse_when('2026-10-30T05:00:00Z')
        self.assertEqual(ax.parse_when('2026-10-30T14:00:00+09:00'), epoch)
        self.assertEqual(ax.parse_when('2026-10-30T05:00:00'), epoch)        # 오프셋 없으면 UTC
        self.assertEqual(ax.iso(epoch), '2026-10-30T05:00:00Z')

    def test_chunks_cover_window_without_gaps(self):
        cs = ax.chunks(0, 100, 30)
        self.assertEqual(cs, [(0, 30), (30, 60), (60, 90), (90, 100)])
        self.assertEqual(ax.chunks(5, 5, 30), [])

    def test_safe_name(self):
        self.assertEqual(ax.safe_name('job:rule:x'), 'job__rule__x')
        self.assertEqual(ax.safe_name('oht_queue_lag'), 'oht_queue_lag')

    def test_merge_series_dedupes_and_sorts(self):
        a = [{'metric': {'__name__': 'm', 'host': 'h1'}, 'values': [[T0 + 15, '1'], [T0, '0']]}]
        b = [{'metric': {'__name__': 'm', 'host': 'h1'}, 'values': [[T0 + 15, '1'], [T0 + 30, 'NaN']]},
             {'metric': {'__name__': 'm', 'host': 'h2'}, 'values': [[T0, '7']]}]
        merged = ax.merge_series([a, b])
        self.assertEqual(len(merged), 2)
        h1 = next(s for s in merged if s['labels'] == {'host': 'h1'})
        self.assertEqual(h1['t'], [T0, T0 + 15, T0 + 30])
        self.assertEqual(h1['v'], [0.0, 1.0, 'NaN'])

    def test_privacy_scan_counts_series_not_values(self):
        clean = [{'labels': {'device': 'OHT-0001', 'host': 'gen-1'}, 't': [], 'v': []}]
        dirty = clean + [{'labels': {'path': 'data/x/y.jsonl'}, 't': [], 'v': []}]
        self_scrape = [{'labels': {'job': 'prometheus', 'handler': '/api/v1/query'}, 't': [], 'v': []}]
        self.assertEqual(ax.privacy_scan(self_scrape), 0)
        self.assertEqual(ax.privacy_scan(clean), 0)
        self.assertEqual(ax.privacy_scan(dirty), 1)

    def test_detect_runs(self):
        series = [{'labels': {'host': 'gen-1'}, 't': [T0, T0 + 15, T0 + 30, T0 + 45, T0 + 60], 'v': [0, 1, 1, 0, 1]}]
        runs = ax.detect_runs(series)
        self.assertEqual(len(runs), 2)
        self.assertEqual(runs[0]['start'], ax.iso(T0 + 15))
        self.assertEqual(runs[0]['end'], ax.iso(T0 + 30))
        self.assertEqual(runs[0]['seconds'], 15)
        self.assertTrue(runs[1].get('open'))

    def test_host_selector_escapes(self):
        self.assertEqual(ax.host_selector(None), 'host=~".*"')
        self.assertEqual(ax.host_selector('a"b'), 'host="a\\"b"')

    def test_summarize_stages(self):
        doc = {'stages': {'ingest': {'title': 'ingest', 'scopes': {'all': {'status': [[T0, 0], [T0 + 15, 1], [T0 + 30, 2], [T0 + 45, 0]]}}}}}
        rows = ax.summarize_stages(doc)
        self.assertEqual(rows[0]['worst'], '위험')
        self.assertEqual(rows[0]['first_warn'], ax.iso(T0 + 15))
        self.assertEqual(rows[0]['first_crit'], ax.iso(T0 + 30))
        self.assertEqual(rows[0]['last'], '정상')

    def test_read_env_file_and_connection(self):
        with tempfile.TemporaryDirectory() as d:
            env = Path(d) / '.env'
            env.write_text('# c\nOHT_OBS_BIND_IP=10.0.0.9\nOHT_OBS_PROMETHEUS_PORT=19090\nOHT_OBS_GRAFANA_DS_USER="grafana"\n', encoding='utf-8')
            pw = Path(d) / 'grafana.password'
            pw.write_text('secret-value\n', encoding='utf-8')
            a = ax.build_parser().parse_args(['export', '--env-file', str(env), '--prom-password-file', str(pw)])
            conn = ax.resolve_connection(a)
            self.assertEqual(conn['prometheus'], 'http://10.0.0.9:19090')
            self.assertEqual(conn['grafana'], 'http://10.0.0.9:3000')
            self.assertEqual(conn['user'], 'grafana')
            self.assertEqual(conn['password'], 'secret-value')

    def test_output_must_be_under_data(self):
        with self.assertRaises(SystemExit):
            ax.ensure_under_data(Path(tempfile.gettempdir()) / 'x')
        self.assertTrue(str(ax.ensure_under_data(ax.ROOT / 'data' / 'obs-archive' / 'x')).endswith('x'))


# ── 가짜 Prometheus ──────────────────────────────────────────────────────────────────
NAMES = ['up', 'oht_queue_lag', 'oht_sim_running', 'empty_metric']
SERIES = {
    'up': [({'job': 'oht-backend', 'role': 'store', 'host': 'h1', 'instance': 'store:8080'}, 1.0)],
    'oht_queue_lag': [({'host': 'h1', 'job': 'oht-backend'}, 42.0)],
    'oht_sim_running': [({'host': 'gen-1'}, 1.0)],
}


def fake_prometheus(state: dict):
    def ok(data):
        return json.dumps({'status': 'success', 'data': data}).encode()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def _reply(self, status: int, body: bytes):
            self.send_response(status)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _query(self, params: dict):
            q = params.get('query', [''])[0]
            state.setdefault('queries', []).append(q)
            if q == 'time()':
                return ok({'resultType': 'scalar', 'result': [T0, str(T0 + 2)]})
            m = None
            for name in NAMES:
                if f'__name__="{name}"' in q:
                    m = name
            if m is not None and m == state.get('fail_metric'):
                return None                                   # → 500
            if m is not None:
                t = float(params.get('time', [T0])[0])
                result = [{'metric': {'__name__': m, **labels},
                           'values': [[t - 30, str(v)], [t - 15, str(v)], [t, str(v)]]} for labels, v in SERIES.get(m, [])]
                return ok({'resultType': 'matrix', 'result': result})
            return ok({'resultType': 'vector', 'result': []})

        def _handle(self, params: dict):
            if self.headers.get('Authorization') is None:
                return self._reply(401, b'Unauthorized')
            p = urllib.parse.urlparse(self.path).path
            if p == '/-/ready':
                return self._reply(200, b'Prometheus Server is Ready.')
            if p == '/api/v1/query':
                body = self._query(params)
                if body is None:
                    return self._reply(500, b'{"status":"error","errorType":"internal","error":"boom"}')
                return self._reply(200, body)
            if p == '/api/v1/query_range':
                q = params.get('query', [''])[0]
                state.setdefault('ranges', []).append(q)
                s, e, step = float(params['start'][0]), float(params['end'][0]), float(params['step'][0])
                val = '2' if 'bool' in q or 'label_replace' in q else '5'
                values = []
                t = s
                while t <= e:
                    values.append([t, val])
                    t += step
                return self._reply(200, ok({'resultType': 'matrix', 'result': [{'metric': {}, 'values': values}]}))
            if p == '/api/v1/label/__name__/values':
                return self._reply(200, ok(NAMES))
            if p == '/api/v1/label/host/values':
                return self._reply(200, ok(['h1', 'gen-1']))
            if p == '/api/v1/targets':
                return self._reply(200, ok({'activeTargets': [
                    {'labels': {'job': 'oht-backend', 'instance': 'store:8080', 'host': 'h1'}, 'health': 'up', 'lastError': ''},
                    {'labels': {'job': 'fluentbit', 'instance': 'fb-1:2020', 'host': 'gen-1'}, 'health': 'down', 'lastError': 'dial tcp: refused'}],
                    'droppedTargets': []}))
            if p == '/api/v1/metadata':
                return self._reply(200, ok({'oht_queue_lag': [{'type': 'gauge', 'help': 'lag'}]}))
            if p.startswith('/api/v1/status/'):
                kind = p.rsplit('/', 1)[1]
                if kind == 'config':
                    return self._reply(200, ok({'yaml': 'global:\n  scrape_interval: 15s\n'}))
                return self._reply(200, ok({'kind': kind, 'version': 'fake'}))
            if p == '/api/v1/series':
                return self._reply(200, ok([{'__name__': 'up'}]))
            return self._reply(404, b'{}')

        def do_GET(self):
            params = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            self._handle(params)

        def do_POST(self):
            n = int(self.headers.get('Content-Length') or 0)
            params = urllib.parse.parse_qs(self.rfile.read(n).decode())
            self._handle(params)

    return Handler


class ExportContract(unittest.TestCase):
    def setUp(self):
        self.state = {}
        self.server = start_server(self, fake_prometheus(self.state))
        self.base = f'http://127.0.0.1:{self.server.server_address[1]}'
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        # 출력은 data/ 아래여야 하므로 시험용 하위 폴더를 쓴다.
        self.root = ax.ROOT / 'data' / 'obs-archive' / '_unittest'
        self.pw = Path(self.tmp.name) / 'pw'
        self.pw.write_text('x\n', encoding='utf-8')

    def _run(self, *extra: str, label: str = 'ut') -> Path:
        logs = []
        # main() 은 print 로 기록한다 → run_export 를 직접 불러 로그를 모은다.
        a = ax.build_parser().parse_args(['export', '--prometheus', self.base, '--grafana', 'http://127.0.0.1:1',
                                          '--prom-user', 'grafana', '--prom-password-file', str(self.pw),
                                          '--env-file', str(Path(self.tmp.name) / 'none.env'), '--last', '60s',
                                          '--label', label, '--output-root', str(self.root), '--no-logs', '--chunk', '20', *extra])
        code = ax.run_export(a, log=logs.append)
        self.assertEqual(code, 0, '\n'.join(logs))
        archive = Path(logs[0].split('archive: ', 1)[1].splitlines()[0])
        self.addCleanup(lambda: _rmtree(archive))
        return archive

    def test_archive_layout_and_contents(self):
        archive = self._run('--note', 'unit test')
        manifest = json.loads((archive / 'manifest.json').read_text(encoding='utf-8'))
        self.assertEqual(manifest['label'], 'ut')
        self.assertEqual(manifest['prom_user'], 'grafana')
        blob = b''.join(p.read_bytes() for p in archive.rglob('*') if p.is_file() and p.suffix != '.gz')
        self.assertNotIn(b'unit-secret-9f', blob)                 # 비밀번호 값은 어떤 산출물에도 없다
        self.assertNotIn('prom_password', json.dumps(manifest['args']))
        self.assertIn('clock_offset_s', manifest)
        self.assertNotIn('func', manifest['args'])
        self.assertEqual(manifest['notes'][0]['note'], 'unit test')
        self.assertEqual(len(manifest['windows']), 1)
        self.assertEqual(manifest['windows'][0]['empty_metrics'], 1)
        index = json.loads((archive / 'series_index.json').read_text(encoding='utf-8'))
        self.assertEqual(set(index), {'up', 'oht_queue_lag', 'oht_sim_running'})
        # 원시 표본: chunk 20s × 3 → 각 chunk 가 3표본, 시각 중복은 합쳐진다
        rows = [json.loads(l) for l in gzip.open(archive / 'samples' / 'oht_queue_lag.jsonl.gz', 'rt', encoding='utf-8')]
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['labels'], {'host': 'h1', 'job': 'oht-backend'})
        self.assertEqual(rows[0]['t'], sorted(rows[0]['t']))
        self.assertEqual(len(rows[0]['t']), len(set(rows[0]['t'])))
        self.assertTrue(all(v == 42.0 for v in rows[0]['v']))
        # 신호 · 구간
        defs = json.loads((archive / 'signals' / 'definitions.json').read_text(encoding='utf-8'))
        self.assertTrue(defs['signals'] and defs['stages'])
        stages = json.loads((archive / 'signals' / 'stages.json').read_text(encoding='utf-8'))
        self.assertIn('ingest', stages['stages'])
        self.assertEqual(set(stages['stages']['ingest']['scopes']), {'all', 'h1', 'gen-1'})
        one = json.loads((archive / 'signals' / f'{defs["signals"][0]["id"]}.json').read_text(encoding='utf-8'))
        self.assertTrue(one['scopes']['all']['value'])
        self.assertTrue(one['scopes']['all']['state'])
        # 메타 · 실행 구간 · 요약
        for name in ('targets.json', 'metadata.json', 'buildinfo.json', 'tsdb.json', 'flags.json', 'config.yml',
                     'targets_history.jsonl', 'grafana_health.json'):
            self.assertTrue((archive / 'meta' / name).is_file(), name)
        runs = json.loads((archive / 'runs.json').read_text(encoding='utf-8'))
        self.assertEqual(runs[0]['host'], 'gen-1')
        summary = json.loads((archive / 'summary.json').read_text(encoding='utf-8'))
        self.assertEqual(summary['targets_by_job']['fluentbit']['down'], 1)
        self.assertEqual(summary['stages'][0]['worst'], '위험')
        readme = (archive / 'README.md').read_text(encoding='utf-8')
        self.assertIn('구간 신호등', readme)
        self.assertIn('oht_queue_lag', readme)
        # 질의가 라벨 이름 그대로 선택자를 썼는지(이름에 특수문자가 있어도 안전)
        self.assertTrue(any('{__name__="oht_queue_lag"}[' in q for q in self.state['queries']))

    def test_append_to_existing_archive(self):
        archive = self._run()
        before = json.loads((archive / 'manifest.json').read_text(encoding='utf-8'))
        self._run('--archive', str(archive))
        after = json.loads((archive / 'manifest.json').read_text(encoding='utf-8'))
        self.assertEqual(len(after['windows']), 2)
        self.assertGreaterEqual(after['totals']['samples'], before['totals']['samples'])
        rows = [json.loads(l) for l in gzip.open(archive / 'samples' / 'up.jsonl.gz', 'rt', encoding='utf-8')]
        self.assertEqual(len(rows), 2)          # 회차마다 한 줄씩 덧붙는다(gzip member 연결)
        merged = ax._load_series(archive, 'up')
        self.assertEqual(len(merged), 1)        # 로더는 계열 단위로 합친다

    def test_csv_and_summary_commands(self):
        archive = self._run()
        logs = []
        a = ax.build_parser().parse_args(['csv', '--archive', str(archive), '--metric', 'up'])
        self.assertEqual(ax.run_csv(a, log=logs.append), 0)
        csv_path = archive / 'csv' / 'up.csv'
        lines = csv_path.read_text(encoding='utf-8').splitlines()
        self.assertEqual(lines[0], 'time_utc,epoch_s,value,host,instance,job,role')
        self.assertGreaterEqual(len(lines), 2)
        a = ax.build_parser().parse_args(['summary', '--archive', str(archive)])
        self.assertEqual(ax.run_summary(a, log=logs.append), 0)
        a = ax.build_parser().parse_args(['csv', '--archive', str(archive), '--metric', 'nope'])
        self.assertEqual(ax.run_csv(a, log=logs.append), 1)

    def test_metric_failure_is_recorded_not_fatal(self):
        self.state['fail_metric'] = 'oht_sim_running'
        logs = []
        a = ax.build_parser().parse_args(['export', '--prometheus', self.base, '--grafana', 'http://127.0.0.1:1',
                                          '--prom-user', 'grafana', '--prom-password-file', str(self.pw),
                                          '--env-file', str(Path(self.tmp.name) / 'none.env'), '--last', '60s',
                                          '--label', 'ut-fail', '--output-root', str(self.root), '--no-logs', '--no-signals'])
        code = ax.run_export(a, log=logs.append)
        archive = Path(logs[0].split('archive: ', 1)[1].splitlines()[0])
        self.addCleanup(lambda: _rmtree(archive))
        self.assertEqual(code, 1, chr(10).join(logs))                   # 실패가 있으면 종료 코드 1
        manifest = json.loads((archive / 'manifest.json').read_text(encoding='utf-8'))
        self.assertEqual([e['metric'] for e in manifest['windows'][0]['errors']], ['oht_sim_running'])
        index = json.loads((archive / 'series_index.json').read_text(encoding='utf-8'))
        self.assertEqual(set(index), {'up', 'oht_queue_lag'})         # 나머지 지표는 보관됨
        self.assertTrue((archive / 'README.md').is_file())

    def test_unreachable_server_exits_2(self):
        a = ax.build_parser().parse_args(['export', '--prometheus', 'http://127.0.0.1:1', '--prom-user', 'g',
                                          '--prom-password-file', str(self.pw), '--env-file', 'none', '--last', '60s',
                                          '--output-root', str(self.root), '--no-logs'])
        logs = []
        self.assertEqual(ax.run_export(a, log=logs.append), 2)
        self.assertIn('ready', logs[-1])


def _rmtree(path: Path) -> None:
    if not path.exists():
        return
    for p in sorted(path.rglob('*'), reverse=True):
        p.unlink() if p.is_file() else p.rmdir()
    path.rmdir()
    parent = path.parent
    if parent.name == '_unittest' and not any(parent.iterdir()):
        parent.rmdir()


if __name__ == '__main__':
    unittest.main()
