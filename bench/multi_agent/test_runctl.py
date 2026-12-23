"""Single run per namespace against a fake QA-911 runner HTTP API (same routes/fields as bench/sim/runner.py)."""
from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import shutil
import tempfile
import threading
import unittest

from bench.multi_agent import lifecycle, runctl
from bench.multi_agent._fakes import FakeDockerBackend, make_config, meminfo
from bench.multi_agent.dockerctl import Docker
from bench.multi_agent.errors import ToolError
from bench.multi_agent.prepare import prepare
from bench.multi_agent.test_source_manifest import write_device


class FakeRunner:
    """Minimal stand-in: health, current, POST runs (creates runs/<runId>/ like the real runner), history."""

    def __init__(self, runs_root: Path, vehicles: int, prefix: str, devices: list[str]):
        self.runs_root = runs_root
        self.health = {'available': True, 'version': '9.9.9-fake', 'mapAvailable': False, 'deviceId': f'{prefix}-0001',
                       'maxVehicles': vehicles}
        self.devices = devices
        self.runs: list[dict] = []
        self.posts: list[dict] = []
        self.finish_state = 'finished'
        self.polls_until_done = 2
        self.polls = 0
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def send(self, status, payload):
                data = json.dumps(payload).encode()
                self.send_response(status)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def do_GET(self):
                if self.path == '/sim/v1/health':
                    return self.send(200, outer.health)
                if self.path == '/sim/v1/runs/current':
                    run = outer.runs[-1] if outer.runs else None
                    if run and run['state'] == 'running':
                        outer.polls += 1
                        if outer.polls >= outer.polls_until_done:
                            run['state'] = outer.finish_state
                            run['progress'] = {'lines': 54, 'mb': 0.1, 'source': 'summary',
                                               'byFile': {'SIDEA': 6, 'MAIN_A': 6, 'SIDEB': 42}}
                    return self.send(200, {'run': run})
                if self.path == '/sim/v1/runs':
                    return self.send(200, {'runs': list(reversed(outer.runs))})
                self.send(404, {'error': 'NOT_FOUND'})

            def do_POST(self):
                length = int(self.headers.get('Content-Length') or 0)
                body = json.loads(self.rfile.read(length) or b'{}')
                if self.path == '/sim/v1/runs':
                    if outer.runs and outer.runs[-1]['state'] == 'running':
                        return self.send(409, {'error': 'RUN_ACTIVE', 'runId': outer.runs[-1]['runId']})
                    outer.posts.append(body)
                    run_id = f'run-2030010{len(outer.runs) + 1}T000000Z-fa{len(outer.runs):02d}'
                    (outer.runs_root / run_id).mkdir(parents=True)
                    for d in outer.devices[:body['vehicles']]:
                        write_device(outer.runs_root / run_id, d, 2)
                    run = {'runId': run_id, 'state': 'running', 'params': body, 'startedAt': '2030-01-01T00:00:00Z',
                           'progress': {'lines': None, 'source': None, 'byFile': None}}
                    outer.runs.append(run)
                    return self.send(201, run)
                self.send(404, {'error': 'NOT_FOUND'})

        self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f'http://127.0.0.1:{self.server.server_port}'

    def close(self):
        self.server.shutdown()
        self.server.server_close()


class RunTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.data = Path(self.tmp.name) / 'data'
        self.data.mkdir()
        self.m = prepare(make_config(self.data, vehicles=3, startBatchSize=3))
        self.runner = FakeRunner(self.m.runs_root, 3, 'TST', self.m.devices)
        self.client = runctl.RunnerClient(self.runner.url, sleep=lambda s: None)
        self.backend = FakeDockerBackend(images={'fluent/fluent-bit:5.2.0', 'python:3.12-slim'})
        self.backend.meminfo = meminfo(8 * 1024 ** 2, 6 * 1024 ** 2)
        self.docker = Docker(run=self.backend.run)

    def tearDown(self):
        self.runner.close()
        self.tmp.cleanup()

    def run_cmd(self, mode='file', client=None, **kw):
        return runctl.run(self.m, self.docker, client or self.client, mode, sleep=lambda s: None, clock=lambda: 0.0,
                          poll=0, **kw)

    def ups(self):
        return [c for c in self.backend.calls if c[:2] == ['docker', 'compose'] and 'up' in c]

    def test_file_mode_posts_once_then_starts_agents(self):
        record = self.run_cmd('file', meta={'linkType': 'wifi', 'note': 'synthetic'})
        self.assertEqual(record['state'], 'finished')
        self.assertEqual(record['integrity'], 'OK')
        self.assertEqual(self.runner.posts, [{'vehicles': 3, 'profile': 'peak', 'speed': 0, 'durationSec': 60,
                                              'seed': 1, 'map': False, 'extraEvents': True}])
        self.assertTrue(record['agentStart']['complete'])
        self.assertEqual(len(record['agentStart']['started']), 3)
        self.assertEqual(record['measurement']['byFile'], {'SIDEA': 6, 'MAIN_A': 6, 'SIDEB': 42})
        self.assertEqual(record['environment']['network']['linkType'], 'wifi')
        self.assertEqual(record['environment']['network']['measuredMbpsAtoB'], 'NOT_MEASURED')
        self.assertEqual(record['environment']['operatorMeta'], {'note': 'synthetic'})
        self.assertIsNotNone(record['phases']['drainDeadlineAt'])
        saved = json.loads(self.m.run_record_path.read_text(encoding='utf-8'))
        self.assertEqual(saved['runId'], record['runId'])
        with self.assertRaises(ToolError) as ctx:
            self.run_cmd('file')
        self.assertEqual(ctx.exception.code, 'RUN_RECORD_EXISTS')
        self.assertEqual(len(self.runner.posts), 1)
        resumed = runctl.resume(self.m, self.client)
        self.assertEqual(resumed['runId'], record['runId'])
        self.assertEqual(len(self.runner.posts), 1)
        self.assertFalse(self.m.lock_path.exists())

    def test_realtime_requires_running_agents(self):
        with self.assertRaises(ToolError) as ctx:
            self.run_cmd('realtime')
        self.assertEqual(ctx.exception.code, 'AGENTS_NOT_READY')
        self.assertEqual(self.runner.posts, [])
        lifecycle.start(self.m, self.docker, sleep=lambda s: None, clock=lambda: 0.0)
        record = self.run_cmd('realtime')
        self.assertEqual(self.runner.posts[0]['speed'], 1)
        self.assertEqual(record['state'], 'finished')
        self.assertIsNone(record['agentStart'])

    def test_file_mode_prestart_and_evidence_checked_before_post(self):
        self.backend.images.discard('fluent/fluent-bit:5.2.0')
        with self.assertRaises(ToolError) as ctx:
            self.run_cmd('file')
        self.assertEqual(ctx.exception.code, 'PRESTART_FAILED')
        self.assertEqual(self.runner.posts, [])
        self.assertFalse(self.m.run_record_path.exists())
        self.backend.images.add('fluent/fluent-bit:5.2.0')
        big = prepare(make_config(self.data, namespace='big-ns', vehicles=30, startBatchSize=10))
        big_runner = FakeRunner(big.runs_root, 30, 'TST', big.devices)
        try:
            with self.assertRaises(ToolError) as ctx:
                runctl.run(big, self.docker, runctl.RunnerClient(big_runner.url), 'file', sleep=lambda s: None,
                           clock=lambda: 0.0, poll=0)
            self.assertEqual(ctx.exception.code, 'STAGE_EVIDENCE_REQUIRED')
            self.assertEqual(big_runner.posts, [])
        finally:
            big_runner.close()

    def test_preconditions(self):
        (self.m.runs_root / 'run-old').mkdir()
        with self.assertRaises(ToolError) as ctx:
            self.run_cmd()
        self.assertEqual(ctx.exception.code, 'RUNS_ROOT_NOT_EMPTY')
        (self.m.runs_root / 'run-old').rmdir()
        (self.m.sim_state / 'runs').mkdir(parents=True)
        (self.m.sim_state / 'runs' / 'run-old.json').write_text('{}', encoding='utf-8')
        with self.assertRaises(ToolError) as ctx:
            self.run_cmd()
        self.assertEqual(ctx.exception.code, 'SIM_STATE_NOT_EMPTY')
        (self.m.sim_state / 'runs' / 'run-old.json').unlink()
        self.runner.health['maxVehicles'] = 1
        with self.assertRaises(ToolError) as ctx:
            self.run_cmd()
        self.assertEqual(ctx.exception.code, 'RUNNER_MISMATCH')
        self.runner.health['maxVehicles'] = 3
        self.runner.health['available'] = False
        with self.assertRaises(ToolError) as ctx:
            self.run_cmd()
        self.assertEqual(ctx.exception.code, 'SIM_UNAVAILABLE')
        self.assertEqual(self.runner.posts, [])
        self.assertFalse(self.m.run_record_path.exists())

    def test_external_run_makes_namespace_inconclusive(self):
        status, run, _ = self.client.post('/sim/v1/runs', {'vehicles': 1, 'durationSec': 60})
        self.assertEqual(status, 201)
        with self.assertRaises(ToolError) as ctx:
            self.run_cmd()
        self.assertEqual(ctx.exception.code, 'RUNS_ROOT_NOT_EMPTY')
        shutil.rmtree(self.m.runs_root / run['runId'])
        with self.assertRaises(ToolError) as ctx:
            self.run_cmd()
        self.assertEqual(ctx.exception.code, 'EXTERNAL_RUN')
        self.assertEqual(len(self.runner.posts), 1)

    def test_extra_run_dir_detected_after_generation(self):
        runs_root = self.m.runs_root
        posted = []

        class Client(runctl.RunnerClient):
            def post(inner, path, body=None):
                posted.append(path)
                return super().post(path, body)

            def get(inner, path):
                if posted and path == '/sim/v1/runs/current' and not (runs_root / 'run-manual').exists():
                    (runs_root / 'run-manual').mkdir()
                return super().get(path)

        with self.assertRaises(ToolError) as ctx:
            self.run_cmd('file', client=Client(self.runner.url, sleep=lambda s: None))
        self.assertEqual(ctx.exception.code, 'RUN_DIR_MISMATCH')
        self.assertEqual(json.loads(self.m.run_record_path.read_text(encoding='utf-8'))['integrity'], 'RUN_DIR_MISMATCH')
        self.assertEqual(self.ups(), [])

    def test_generator_failure_does_not_start_agents(self):
        self.runner.finish_state = 'failed'
        with self.assertRaises(ToolError) as ctx:
            self.run_cmd('file')
        self.assertEqual(ctx.exception.code, 'GENERATOR_NOT_FINISHED')
        self.assertEqual(self.ups(), [])

    def test_ambiguous_post_never_posts_twice_and_resume_adopts(self):
        real_post = runctl.RunnerClient.post

        class LostResponse(runctl.RunnerClient):
            def post(inner, path, body=None):
                for _ in range(5):                      # the runner did start the run … (retry only against the
                    status, _body, _err = real_post(inner, path, body)   # test host's transient socket errors)
                    if status == 201:
                        break
                return None, None, 'connection reset'   # … but we never saw the answer

        with self.assertRaises(ToolError) as ctx:
            self.run_cmd('file', client=LostResponse(self.runner.url, sleep=lambda s: None))
        self.assertEqual(ctx.exception.code, 'RUN_AMBIGUOUS')
        record = json.loads(self.m.run_record_path.read_text(encoding='utf-8'))
        self.assertEqual((record['state'], record['integrity'], record['runId']), ('posting-ambiguous', 'AMBIGUOUS_POST', None))
        self.assertEqual(record['diagnostics']['runnerHistoryIds'], [self.runner.runs[0]['runId']])
        self.assertEqual(len(self.runner.posts), 1)
        with self.assertRaises(ToolError) as ctx:
            self.run_cmd('file')
        self.assertEqual(ctx.exception.code, 'RUN_RECORD_EXISTS')
        self.assertEqual(len(self.runner.posts), 1)
        # resume adopts: runner history has exactly one run and runs/ holds exactly that folder
        adopted = runctl.resume(self.m, self.client)
        self.assertEqual((adopted['runId'], adopted['integrity'], adopted['adopted']), (self.runner.runs[0]['runId'], 'OK', True))
        self.assertEqual(len(self.runner.posts), 1)

    def test_resume_refuses_ambiguous_adoption(self):
        self.m.run_record_path.write_text(json.dumps({'schemaVersion': 1, 'runId': None, 'state': 'posting-ambiguous',
                                                      'integrity': 'AMBIGUOUS_POST', 'phases': {}}), encoding='utf-8')
        self.client.post('/sim/v1/runs', {'vehicles': 1, 'durationSec': 60})
        (self.m.runs_root / 'run-extra').mkdir()
        with self.assertRaises(ToolError) as ctx:
            runctl.resume(self.m, self.client)
        self.assertEqual(ctx.exception.code, 'RUN_AMBIGUOUS')
        self.assertEqual(len(self.runner.posts), 1)

    def test_deterministic_rejection_releases_namespace(self):
        class Rejecting(runctl.RunnerClient):
            def post(inner, path, body=None):
                return 400, {'error': 'INVALID_RUN'}, None

        with self.assertRaises(ToolError) as ctx:
            self.run_cmd('file', client=Rejecting(self.runner.url, sleep=lambda s: None))
        self.assertEqual(ctx.exception.code, 'RUNNER_REJECTED')
        self.assertFalse(self.m.run_record_path.exists())
        self.assertEqual(self.run_cmd('file')['state'], 'finished')

    def test_generator_wait_scales_with_fleet(self):
        # small runs keep the old durationSec + 300; 5,000 x 300 s at max speed outlasts that by far
        self.assertEqual(runctl.generator_wait_sec({'vehicles': 3, 'durationSec': 60}), 360)
        self.assertEqual(runctl.generator_wait_sec({'vehicles': 500, 'durationSec': 300}), 1050)
        self.assertEqual(runctl.generator_wait_sec({'vehicles': 5000, 'durationSec': 300}), 7800)
        self.assertEqual(runctl.generator_wait_sec({'vehicles': 7, 'durationSec': 100}), 400)

    def test_wait_timeout_reports_ceiling_and_starts_no_agent(self):
        self.runner.polls_until_done = 10 ** 9
        ticks = iter(range(0, 10 ** 6, 100))
        with self.assertRaises(ToolError) as ctx:
            runctl.run(self.m, self.docker, self.client, 'file', sleep=lambda s: None, clock=lambda: next(ticks),
                       poll=0)
        self.assertEqual(ctx.exception.code, 'WAIT_TIMEOUT')
        self.assertIn('generator wait 360s', str(ctx.exception))
        saved = json.loads(self.m.run_record_path.read_text(encoding='utf-8'))
        self.assertEqual((saved['integrity'], saved['phases']['generatorWaitSec']), ('WAIT_TIMEOUT', 360))
        self.assertEqual(self.ups(), [])


if __name__ == '__main__':
    unittest.main()
