"""Runner contract with a fake generator. No real generator or log content is used here."""
import dataclasses
import datetime as dt
import json
import os
from pathlib import Path
import sys
import tempfile
import textwrap
import threading
import time
import unittest
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer

import runner
from runner import ApiError, Config, ProgressParser, Runner, allocate_window, build_args, validate

# 실제 발생기 대신 쓰는 가짜. 합성 줄만 쓰고, 표준출력은 실제 발생기와 같은 모양으로 낸다
# (진행 줄은 '\r'로 다시 그림, 끝나면 파일 종류별 집계). 배속 0은 기간(초)만큼 줄을 바로 쓰고 끝내고,
# 그 밖에는 SIGINT를 받을 때까지 0.05초마다 한 줄씩 쓴다. FAKE_EXIT로 종료 코드를,
# FAKE_REPORT_EXTRA로 집계를 파일보다 크게 바꾼다(실행기가 파일이 아니라 출력을 읽는지 확인).
FAKE_GENERATOR = textwrap.dedent('''
    import os, signal, sys, time
    args = sys.argv[1:]
    if args == ['--version']:
        print('ohtsim 9.9.9-fake'); print('notice'); sys.exit(0)
    opt = dict(zip(args[::2], args[1::2]))
    path = os.path.join(opt['--out'], opt['--device-prefix'] + '-0001', 'SideLogger', 'SIDEA_20000101_00.jsonl')
    os.makedirs(os.path.dirname(path), exist_ok=True)
    extra = int(os.environ.get('FAKE_REPORT_EXTRA', '0'))
    stopped = []
    signal.signal(signal.SIGINT, lambda *_: stopped.append(1))
    print('ohtsim 9.9.9-fake | out ' + opt['--out'], flush=True)
    n = 0
    def progress(end='\\r'):
        sys.stdout.write('[2000-01-01 00:00:00] 누적 {:,}줄 {:.1f}MB | 시뮬레이션 기준 1.0줄/s    {}'.format(n + extra, n / 1e6, end))
        sys.stdout.flush()
    with open(path, 'a') as f:
        if opt['--speed'] == '0':
            for i in range(int(opt['--duration'][:-1])):
                f.write('{"synthetic":%d}\\n' % i); n += 1
        else:
            while not stopped:
                f.write('{"synthetic":1}\\n'); f.flush(); n += 1; progress(); time.sleep(0.05)
    progress('\\n')
    print('  SIDEA       {:>6,}줄      0.00MB'.format(n))
    print('  SIDED       {:>6,}줄      0.00MB'.format(extra))
    sys.exit(int(os.environ.get('FAKE_EXIT', '0')))
''')

NOW = dt.datetime(2026, 1, 2, 3, 4, 5, 678000, tzinfo=dt.timezone.utc)


def config(root, max_vehicles=1, pyz=True, with_map=False):
    root = Path(root)
    gen = root / 'ohtsim' / 'ohtsim.pyz'
    gen.parent.mkdir(parents=True, exist_ok=True)
    if pyz:
        gen.write_text(FAKE_GENERATOR)
    if with_map:
        (root / 'ohtsim' / 'map').mkdir(exist_ok=True)
        (root / 'ohtsim' / 'map' / 'm.xlsx').write_bytes(b'x')
    return Config(pyz=gen, map_dir=root / 'ohtsim' / 'map', runs_dir=root / 'runs', state_dir=root / 'state',
                  device_prefix='TST', max_vehicles=max_vehicles, python=sys.executable)


class ValidateTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.cfg = config(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def invalid(self, body, map_available=False):
        with self.assertRaises(ApiError) as ctx:
            validate(body, self.cfg, map_available)
        self.assertEqual((ctx.exception.status, ctx.exception.code), (400, 'INVALID_RUN'))

    def test_defaults(self):
        self.assertEqual(validate({'durationSec': 60}, self.cfg, False),
                         {'vehicles': 1, 'profile': 'peak', 'speed': 1, 'durationSec': 60, 'seed': 1,
                          'map': False, 'extraEvents': True, 'retainHours': 0})

    def test_retain_hours_for_continuous_runs(self):
        # 2026-11-12 연속 발생: 지난 시간 파일을 지운다(--retain-hours). 0~24 정수만.
        self.assertEqual(validate({'durationSec': 60, 'retainHours': 1}, self.cfg, False)['retainHours'], 1)
        for bad in (-1, 25, True, '1'):
            with self.subTest(bad=bad):
                self.invalid({'durationSec': 60, 'retainHours': bad})
        with tempfile.TemporaryDirectory() as tmp:
            params = {'vehicles': 1, 'profile': 'peak', 'speed': 1, 'durationSec': 60, 'seed': 1,
                      'map': False, 'extraEvents': True, 'retainHours': 1}
            args = build_args(config(tmp), params, Path('/runs/r1'), NOW, None)
        self.assertEqual(args[args.index('--retain-hours') + 1], '1')

    def test_rejects(self):
        for body in ({}, {'durationSec': 9}, {'durationSec': 6 * 3600 + 1}, {'durationSec': 60, 'vehicles': 2},
                     {'durationSec': 60, 'vehicles': True}, {'durationSec': 60, 'speed': 5},
                     {'durationSec': 60, 'speed': True}, {'durationSec': 60, 'profile': 'busy'},
                     {'durationSec': 60, 'seed': -1}, {'durationSec': 60, 'extraEvents': 'yes'},
                     {'durationSec': 60, 'out': '/etc'}, {'durationSec': '60'}, ['durationSec']):
            with self.subTest(body=body):
                self.invalid(body)

    def test_map_needs_file(self):
        self.invalid({'durationSec': 60, 'map': True})
        self.assertTrue(validate({'durationSec': 60, 'map': True}, self.cfg, True)['map'])


class WindowTest(unittest.TestCase):
    def seconds(self, n):
        return dt.timedelta(seconds=n)

    def test_real_time_starts_now(self):
        start, (lo, hi) = allocate_window(NOW, 1, 60, [])
        self.assertEqual(start, NOW.replace(microsecond=0))
        self.assertEqual((lo, hi), (start - self.seconds(10), start + self.seconds(70)))

    def test_real_time_overlap_reports_wait(self):
        reserved = [(NOW - self.seconds(100), NOW + self.seconds(5))]
        with self.assertRaises(ApiError) as ctx:
            allocate_window(NOW, 1, 60, reserved)
        self.assertEqual((ctx.exception.status, ctx.exception.code), (409, 'WINDOW_OVERLAP'))
        self.assertEqual(ctx.exception.extra['retryAfterSec'], 16)

    def test_fast_run_is_in_the_past(self):
        now = NOW.replace(microsecond=0)
        start, (lo, hi) = allocate_window(NOW, 0, 3600, [])
        self.assertEqual(hi, now)
        self.assertEqual(start, now - self.seconds(3610))
        self.assertEqual(lo, start - self.seconds(10))

    def test_fast_run_skips_reserved_windows(self):
        now = NOW.replace(microsecond=0)
        reserved = [(now - self.seconds(50), now + self.seconds(60)),
                    (now - self.seconds(200), now - self.seconds(60))]
        start, (lo, hi) = allocate_window(NOW, 10, 60, reserved)
        # 첫 빈칸 [now-60, now-50)은 80초 창에 모자라 두 예약 창보다 앞으로 간다.
        self.assertEqual(hi, now - self.seconds(200))
        self.assertEqual(lo, hi - self.seconds(80))
        for r in reserved:
            self.assertFalse(runner.overlaps(lo, hi, *r))


class ArgsTest(unittest.TestCase):
    def test_args(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = config(tmp)
            params = {'vehicles': 1, 'profile': 'daily', 'speed': 10, 'durationSec': 90, 'seed': 7,
                      'map': True, 'extraEvents': False}
            args = build_args(cfg, params, Path('/runs/r1'), NOW, Path('/opt/map.xlsx'))
        self.assertEqual(args[1:], [str(cfg.pyz), '--out', str(Path('/runs/r1')), '--vehicles', '1',
                                    '--device-prefix', 'TST', '--profile', 'daily', '--speed', '10',
                                    '--duration', '90s', '--seed', '7', '--start', '2026-01-02T03:04:05',
                                    '--workers', '1', '--retain-hours', '0', '--no-extra-events',
                                    '--map', str(Path('/opt/map.xlsx'))])

    def test_rust_binary_replaces_python_and_pyz(self):
        """QA-916: OHT_SIM_BIN → argv starts with the binary; nothing else about the options changes."""
        self.assertIsNone(Config.from_env({}).bin)
        self.assertEqual(Config.from_env({}).generator, 'python')
        cfg = Config.from_env({'OHT_SIM_BIN': '/opt/ohtsim/bin/ohtsim-linux', 'OHT_SIM_PYZ': '/opt/ohtsim/ohtsim.pyz'})
        self.assertEqual((cfg.generator, str(cfg.executable).replace('\\', '/')), ('rust', '/opt/ohtsim/bin/ohtsim-linux'))
        self.assertEqual(cfg.command(), [str(Path('/opt/ohtsim/bin/ohtsim-linux'))])
        self.assertEqual(Config.from_env({'OHT_SIM_BIN': '  '}).bin, None)
        with tempfile.TemporaryDirectory() as tmp:
            base = config(tmp)
            rust = dataclasses.replace(base, bin=Path(tmp) / 'ohtsim' / 'bin' / 'ohtsim-linux')
            params = {'vehicles': 2, 'profile': 'peak', 'speed': 1, 'durationSec': 10, 'seed': 1,
                      'map': False, 'extraEvents': True}
            py_args = build_args(base, params, Path('/runs/r1'), NOW, None)
            rs_args = build_args(rust, params, Path('/runs/r1'), NOW, None)
        self.assertEqual(rs_args[0], str(Path(tmp) / 'ohtsim' / 'bin' / 'ohtsim-linux'))
        self.assertEqual(rs_args[1:], py_args[2:])                     # same options after the argv prefix
        self.assertNotIn(sys.executable, rs_args)

    def test_workers_from_env(self):
        self.assertEqual(Config.from_env({}).workers, 1)
        self.assertEqual(Config.from_env({'OHT_SIM_WORKERS': '0'}).workers, 0)
        self.assertEqual(Config.from_env({'OHT_SIM_WORKERS': '8'}).workers, 8)
        for bad in ('-1', '65', 'x'):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                Config.from_env({'OHT_SIM_WORKERS': bad})
        with tempfile.TemporaryDirectory() as tmp:
            cfg = dataclasses.replace(config(tmp), workers=0)
            params = {'vehicles': 1, 'profile': 'peak', 'speed': 1, 'durationSec': 10, 'seed': 1,
                      'map': False, 'extraEvents': True}
            args = build_args(cfg, params, Path('/runs/r1'), NOW, None)
        self.assertEqual(args[args.index('--workers') + 1], '0')


class ProgressParserTest(unittest.TestCase):
    def test_running_total_then_summary(self):
        p = ProgressParser()
        self.assertEqual(p.snapshot()['source'], None)
        p.feed('header | 차량 1대\n\r[2000-01-01 00:00:00] 누적 1,2'.encode())
        self.assertIsNone(p.snapshot()['lines'])  # 숫자가 잘린 진행 줄은 읽지 않는다
        # 실제 발생기처럼 '\r'이 줄 앞에 온다: 다음 줄이 오기 전이라도 완성된 최신 진행 줄을 읽는다
        p.feed('34줄 0.3MB | 시뮬레이션 기준 1.0줄/s    '.encode())
        self.assertEqual((p.snapshot()['lines'], p.snapshot()['mb'], p.snapshot()['source']), (1234, 0.3, 'progress'))
        p.feed('\r[2000-01-01 00:00:01] 누적 2,0'.encode())
        self.assertEqual(p.snapshot()['lines'], 1234)
        # 한글이 청크 경계에서 잘려도 줄 단위로 모아 해석한다
        tail = '00줄 0.5MB | x    \n  MAIN_A      1,500줄      0.24MB\n  SIDEA           500줄      0.21MB'.encode()
        p.feed(tail[:7])
        p.feed(tail[7:])
        p.close()
        snap = p.snapshot()
        self.assertEqual((snap['lines'], snap['mb'], snap['source'], snap['byFile']),
                         (2000, 0.5, 'summary', {'MAIN_A': 1500, 'SIDEA': 500}))

    def test_unknown_format_stays_unknown(self):
        p = ProgressParser()
        p.feed(b'something else entirely\n')
        p.close()
        self.assertEqual((p.snapshot()['lines'], p.snapshot()['source']), (None, None))


class ServerTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.start_server(config(self.tmp.name))

    def start_server(self, cfg):
        self.runner = Runner(cfg)
        self.server = ThreadingHTTPServer(('127.0.0.1', 0), runner.make_handler(self.runner))
        self.server.RequestHandlerClass.log_message = lambda *a: None
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def tearDown(self):
        if self.runner.process is not None:
            self.runner.process.kill()
            self.runner.process.wait()
        self.server.shutdown()
        self.server.server_close()
        self.tmp.cleanup()

    def call(self, method, path, body=None, raw=None):
        conn = HTTPConnection('127.0.0.1', self.server.server_port, timeout=10)
        data = raw if raw is not None else (json.dumps(body).encode() if body is not None else None)
        conn.request(method, path, body=data, headers={'Content-Type': 'application/json'})
        res = conn.getresponse()
        payload = json.loads(res.read())
        conn.close()
        return res.status, payload

    def wait_state(self, *states, timeout=15):
        deadline = time.time() + timeout
        while time.time() < deadline:
            run = self.call('GET', '/sim/v1/runs/current')[1]['run']
            if run and run['state'] in states:
                return run
            time.sleep(0.05)
        self.fail(f'state not in {states}: {run}')

    def test_health(self):
        status, body = self.call('GET', '/sim/v1/health')
        self.assertEqual(status, 200)
        self.assertEqual((body['available'], body['version'], body['deviceId'], body['maxVehicles'], body['mapAvailable']),
                         (True, '9.9.9-fake', 'TST-0001', 1, False))
        self.assertEqual(body['generator'], 'python')
        self.assertTrue(body['executable'].endswith('ohtsim.pyz'))

    def test_bulk_run_finishes_with_counts_and_record(self):
        status, run = self.call('POST', '/sim/v1/runs', {'durationSec': 25, 'speed': 0, 'seed': 3})
        self.assertEqual(status, 201)
        self.assertEqual(run['state'], 'running')
        done = self.wait_state('finished')
        self.assertEqual((done['exitCode'], done['progress']['lines'], done['progress']['source']), (0, 25, 'summary'))
        self.assertEqual(done['progress']['byFile'], {'SIDEA': 25, 'SIDED': 0})
        self.assertEqual(done['ohtsimVersion'], '9.9.9-fake')
        out = (self.runner.manifests / f"{run['runId']}.out").read_text(encoding='utf-8')
        self.assertIn('누적 25줄', out)  # 발생기 출력은 실행 기록 폴더에 그대로 남는다
        self.assertLessEqual(runner.parse_iso(done['window']['to']), dt.datetime.now(dt.timezone.utc))
        saved = json.loads((self.runner.manifests / f"{run['runId']}.json").read_text(encoding='utf-8'))
        self.assertEqual(saved['state'], 'finished')
        self.assertEqual(self.call('GET', '/sim/v1/runs')[1]['runs'][0]['runId'], run['runId'])
        # 다음 고속 실행은 겹치지 않는 더 이른 구간을 받는다.
        status, second = self.call('POST', '/sim/v1/runs', {'durationSec': 25, 'speed': 0})
        self.assertEqual(status, 201)
        self.assertLessEqual(second['window']['to'], run['window']['from'])
        self.wait_state('finished')

    def test_stop_and_single_active_run(self):
        status, run = self.call('POST', '/sim/v1/runs', {'durationSec': 600})
        self.assertEqual(status, 201)
        status, body = self.call('POST', '/sim/v1/runs', {'durationSec': 600})
        self.assertEqual((status, body['error'], body['runId']), (409, 'RUN_ACTIVE', run['runId']))
        time.sleep(0.4)
        self.assertEqual(self.call('POST', '/sim/v1/runs/current/stop')[0], 202)
        stopped = self.wait_state('stopped')
        self.assertEqual(stopped['exitCode'], 0)
        self.assertGreater(stopped['progress']['lines'], 0)
        # 실시간 실행을 멈추면 창 끝이 중지 시각 근처로 줄어든다.
        self.assertLess(runner.parse_iso(stopped['window']['to']),
                        runner.parse_iso(stopped['startedAt']) + dt.timedelta(seconds=600))
        self.assertEqual(self.call('POST', '/sim/v1/runs/current/stop')[1]['error'], 'NO_ACTIVE_RUN')

    def test_counts_come_from_generator_output_not_files(self):
        # 가짜 발생기가 파일에는 10줄만 쓰고 집계는 3줄 더 크게 낸다. 실행기는 집계를 따라야 한다.
        os.environ['FAKE_REPORT_EXTRA'] = '3'
        try:
            self.call('POST', '/sim/v1/runs', {'durationSec': 10, 'speed': 0})
            done = self.wait_state('finished')
        finally:
            del os.environ['FAKE_REPORT_EXTRA']
        self.assertEqual((done['progress']['lines'], done['progress']['byFile']), (13, {'SIDEA': 10, 'SIDED': 3}))

    def test_running_progress_from_stdout(self):
        status, run = self.call('POST', '/sim/v1/runs', {'durationSec': 600})
        self.assertEqual(status, 201)
        deadline = time.time() + 10
        while time.time() < deadline:
            progress = self.call('GET', '/sim/v1/runs/current')[1]['run']['progress']
            if progress['lines']:
                break
            time.sleep(0.05)
        self.assertEqual(progress['source'], 'progress')
        self.assertGreater(progress['lines'], 0)
        self.call('POST', '/sim/v1/runs/current/stop')
        stopped = self.wait_state('stopped')
        self.assertEqual(stopped['progress']['source'], 'summary')

    def test_generator_failure(self):
        os.environ['FAKE_EXIT'] = '3'
        try:
            self.call('POST', '/sim/v1/runs', {'durationSec': 10, 'speed': 0})
            failed = self.wait_state('failed')
        finally:
            del os.environ['FAKE_EXIT']
        self.assertEqual((failed['exitCode'], failed['reason']), (3, 'disk_low'))

    def test_errors(self):
        self.assertEqual(self.call('POST', '/sim/v1/runs', raw=b'{')[1]['error'], 'INVALID_RUN')
        self.assertEqual(self.call('POST', '/sim/v1/runs', {'durationSec': 60, 'vehicles': 2})[0], 400)
        self.assertEqual(self.call('GET', '/sim/v1/nope')[0], 404)
        self.assertEqual(self.call('POST', '/sim/v1/health')[0], 405)
        self.assertEqual(self.call('POST', '/sim/v1/runs', raw=b' ' * 5000)[1]['error'], 'BODY_TOO_LARGE')
        self.assertEqual(self.call('GET', '/sim/v1/runs/current')[1], {'run': None})

    def test_missing_generator(self):
        self.runner.config.pyz.unlink()
        self.assertFalse(self.call('GET', '/sim/v1/health')[1]['available'])
        status, body = self.call('POST', '/sim/v1/runs', {'durationSec': 60})
        self.assertEqual((status, body['error']), (503, 'SIM_UNAVAILABLE'))

    def test_restart_closes_interrupted_run(self):
        status, run = self.call('POST', '/sim/v1/runs', {'durationSec': 600})
        self.assertEqual(status, 201)
        # 실행기가 갑자기 죽은 상황을 만든다: 발생기를 끝내고, 기록은 running으로 되돌려 둔다.
        self.runner.process.kill()
        self.wait_state('failed')
        manifest = self.runner.manifests / f"{run['runId']}.json"
        saved = json.loads(manifest.read_text(encoding='utf-8'))
        saved['state'] = 'running'
        manifest.write_text(json.dumps(saved), encoding='utf-8')
        restarted = Runner(self.runner.config)
        self.assertEqual((restarted.run['state'], restarted.run['reason']), ('failed', 'runner_restart'))
        # 중단된 실시간 실행의 창은 재시작 시각 근처로 줄어 다음 실시간 실행을 막지 않는다.
        self.assertLess(runner.parse_iso(restarted.run['window']['to']),
                        runner.parse_iso(run['startedAt']) + dt.timedelta(seconds=600))


if __name__ == '__main__':
    unittest.main()
