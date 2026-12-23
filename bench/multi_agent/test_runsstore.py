"""QA-916 runsStorage volume: config, generated Compose, volume ownership, the single-run guards through the probe
container, disk checks, source manifest equality with bind mode and volume removal (fake Docker only, synthetic lines)."""
from __future__ import annotations

import json
from pathlib import Path
import tempfile
import unittest

from bench.multi_agent import cli, lifecycle, preflight, runctl, runsstore, source_manifest
from bench.multi_agent._fakes import FakeDockerBackend, make_config, meminfo
from bench.multi_agent.dockerctl import Docker
from bench.multi_agent.errors import ToolError
from bench.multi_agent.manifest import Manifest
from bench.multi_agent.prepare import prepare
from bench.multi_agent.test_runctl import FakeRunner
from bench.multi_agent.test_source_manifest import write_device

VOL = 'qa915-a-ut-ns-runs'
LABELS = {'oht.qa915.namespace': 'ut-ns', 'oht.qa915.role': 'runs'}


def no_remote(method, url, body=None, headers=None, timeout=10):
    return {'status': None, 'body': b'', 'error': 'unit test: no network', 'headers': {}}


def compose_doc(m: Manifest, rel: str) -> str:
    return m.rel(rel).read_text(encoding='utf-8')


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.data = Path(self.tmp.name) / 'data'
        self.data.mkdir()
        self.backend = FakeDockerBackend(images={'fluent/fluent-bit:5.2.0', 'python:3.12-slim'})
        self.backend.meminfo = meminfo(8 * 1024 ** 2, 6 * 1024 ** 2)
        self.backend.volume_root = self.data / 'fake-docker-volumes'
        self.docker = Docker(run=self.backend.run)

    def tearDown(self):
        self.tmp.cleanup()

    def manifest(self, **kw):
        kw.setdefault('runsStorage', 'volume')
        return prepare(make_config(self.data, **kw))

    def start_sim(self, m):
        return lifecycle.start(m, self.docker, simulator=True, sleep=lambda s: None, clock=lambda: 0.0)


class ConfigAndCompose(Base):
    def test_config_default_and_rules(self):
        self.assertEqual(make_config(self.data)['runsStorage'], 'bind')
        with self.assertRaises(ToolError) as ctx:
            make_config(self.data, runsStorage='tmpfs')
        self.assertEqual(ctx.exception.code, 'INVALID_CONFIG')
        with self.assertRaises(ToolError) as ctx:
            make_config(self.data, role='b', runsStorage='volume',
                        serverB={'bindIp': '192.168.50.20'}, targetNetworkConfirmed='lab')
        self.assertEqual(ctx.exception.code, 'INVALID_CONFIG')

    def test_manifest_before_qa916_still_loads_as_bind(self):
        m = prepare(make_config(self.data))
        del m.data['config']['runsStorage']
        m.write()
        loaded = Manifest.load(m.path)
        self.assertFalse(runsstore.is_volume(loaded))
        self.assertIn(f'source: "{(loaded.root / "runs").as_posix()}"', compose_doc(loaded, loaded.simulator['composeFile']))

    def test_volume_compose_shares_one_external_volume(self):
        m = self.manifest(vehicles=4, groupSize=2)
        self.assertEqual(m.simulator['runsVolume'], VOL)
        sim = compose_doc(m, m.simulator['composeFile'])
        self.assertIn('type: "volume"\n        source: "runs"\n        target: "/runs"\n', sim)
        self.assertIn(f'volumes:\n  runs:\n    external: true\n    name: "{VOL}"', sim)
        self.assertNotIn((m.root / 'runs').as_posix(), sim)
        self.assertEqual(len(m.groups), 2)
        for g in m.groups:
            doc = compose_doc(m, g['composeFile'])
            self.assertEqual(doc.count('source: "runs"\n        target: "/logs"\n        read_only: true'), 2)
            self.assertEqual(doc.count(f'name: "{VOL}"'), 1)
            self.assertNotIn((m.root / 'runs').as_posix(), doc)
        bundled = prepare(make_config(self.data, namespace='ut-b', vehicles=4, devicesPerAgent=2, runsStorage='volume'))
        doc = compose_doc(bundled, bundled.groups[0]['composeFile'])
        self.assertIn('agent-0001-db:', doc)
        self.assertIn('name: "qa915-a-ut-b-runs"', doc)

    def test_edited_volume_name_is_refused(self):
        m = self.manifest()
        m.data['simulator']['runsVolume'] = 'someone-else'
        m.write()
        with self.assertRaises(ToolError) as ctx:
            Manifest.load(m.path)
        self.assertEqual(ctx.exception.code, 'MANIFEST_TAMPERED')


class VolumeLifecycle(Base):
    def test_start_simulator_creates_labelled_volume(self):
        m = self.manifest()
        rec = self.start_sim(m)
        self.assertTrue(rec['runsVolume']['created'])
        self.assertEqual(self.backend.volumes[VOL], LABELS)
        again = self.start_sim(m)
        self.assertNotIn('created', again['runsVolume'])

    def test_foreign_volume_is_refused_before_compose(self):
        m = self.manifest()
        self.backend.volumes[VOL] = {'oht.qa915.namespace': 'other'}
        with self.assertRaises(ToolError) as ctx:
            self.start_sim(m)
        self.assertEqual(ctx.exception.code, 'PRESTART_FAILED')
        self.assertIn('runs_volume', [c['name'] for c in ctx.exception.details['checks'] if not c['ok']])
        with self.assertRaises(ToolError) as ctx:
            runsstore.ensure_volume(m, self.docker)
        self.assertEqual(ctx.exception.code, 'RUNS_VOLUME_FOREIGN')
        self.assertFalse([c for c in self.backend.calls if c[:2] == ['docker', 'compose']])

    def test_agents_need_the_volume(self):
        m = self.manifest()
        with self.assertRaises(ToolError) as ctx:
            lifecycle.start(m, self.docker, sleep=lambda s: None, clock=lambda: 0.0)
        self.assertEqual(ctx.exception.code, 'RUNS_VOLUME_MISSING')
        self.start_sim(m)
        rec = lifecycle.start(m, self.docker, sleep=lambda s: None, clock=lambda: 0.0)
        self.assertTrue(rec['complete'])

    def test_preflight_and_disk_checks(self):
        m = self.manifest(diskFreeFloor='1g')
        names = {c['name']: c for c in preflight.preflight_a(m, self.docker, http=no_remote, probe_vm=False)['checks']}
        self.assertTrue(names['runs_volume']['ok'])
        self.assertTrue(names['runs_root_consistent']['ok'])
        self.assertTrue(names['runs_volume_disk_free_floor']['ok'])
        self.backend.vm_disk_free = 512 * 1024 ** 2          # host drive fine, VM disk below the floor
        checks = {c['name']: c for c in runsstore.disk_checks(m, self.docker)}
        self.assertTrue(checks['disk_free_floor']['ok'])
        self.assertFalse(checks['runs_volume_disk_free_floor']['ok'])
        with self.assertRaises(ToolError) as ctx:
            self.start_sim(m)
        self.assertEqual(ctx.exception.code, 'PRESTART_FAILED')
        self.backend.vm_disk_free = 500 * 1024 ** 3
        self.backend.volumes[VOL] = {'oht.qa915.namespace': 'other'}
        names = {c['name']: c for c in preflight.preflight_a(m, self.docker, http=no_remote, probe_vm=False)['checks']}
        self.assertFalse(names['runs_volume']['ok'])
        self.assertFalse(names['runs_root_consistent']['ok'])

    def test_bind_mode_never_calls_a_helper(self):
        m = prepare(make_config(self.data))
        self.assertEqual(runsstore.entries(m, None), [])
        self.assertEqual([c['name'] for c in runsstore.disk_checks(m, self.docker)], ['disk_free_floor'])
        self.assertFalse([c for c in self.backend.calls if 'oht.qa915.helper=runs-probe' in c])


class RunGuards(Base):
    def setUp(self):
        super().setUp()
        self.m = self.manifest(startBatchSize=3)
        self.start_sim(self.m)
        self.vol_dir = self.backend.volume_dir(VOL)
        self.runner = FakeRunner(self.vol_dir, 3, 'TST', self.m.devices)
        self.client = runctl.RunnerClient(self.runner.url, sleep=lambda s: None)

    def tearDown(self):
        self.runner.close()
        super().tearDown()

    def run_cmd(self, mode='file'):
        return runctl.run(self.m, self.docker, self.client, mode, sleep=lambda s: None, clock=lambda: 0.0, poll=0)

    def test_file_run_then_status_through_the_volume(self):
        record = self.run_cmd()
        self.assertEqual((record['state'], record['integrity']), ('finished', 'OK'))
        self.assertTrue(record['agentStart']['complete'])
        self.assertFalse(any((self.m.root / 'runs').iterdir()))       # nothing on the host side
        st = lifecycle.status(self.m, self.docker)
        self.assertEqual(st['runs']['entries'], [record['runId']])
        self.assertTrue(st['runs']['consistent'])
        self.assertEqual(runctl.resume(self.m, self.client, self.docker)['runId'], record['runId'])
        with self.assertRaises(ToolError) as ctx:
            runctl.resume(self.m, self.client)
        self.assertEqual(ctx.exception.code, 'DOCKER_REQUIRED')

    def test_leftover_in_volume_blocks_the_run(self):
        (self.vol_dir / 'run-old').mkdir()
        with self.assertRaises(ToolError) as ctx:
            self.run_cmd()
        self.assertEqual(ctx.exception.code, 'RUNS_ROOT_NOT_EMPTY')
        self.assertEqual(self.runner.posts, [])

    def test_extra_dir_after_generation_is_inconclusive(self):
        orig = self.runner.server.RequestHandlerClass.do_POST

        def post_and_plant(handler):
            orig(handler)
            (self.vol_dir / 'run-stray').mkdir(exist_ok=True)

        self.runner.server.RequestHandlerClass.do_POST = post_and_plant
        with self.assertRaises(ToolError) as ctx:
            self.run_cmd()
        self.assertEqual(ctx.exception.code, 'RUN_DIR_MISMATCH')


class SourceManifestAndRemoval(Base):
    def setUp(self):
        super().setUp()
        self.m = self.manifest()
        self.start_sim(self.m)
        self.run_id = 'run-20300101T000000Z-fa00'
        run_dir = self.backend.volume_dir(VOL) / self.run_id
        for d in self.m.devices:
            write_device(run_dir, d, 4)
        self.byfile = {}
        for d in self.m.devices:
            for f in (run_dir / d).rglob('*.jsonl'):
                t = source_manifest.classify(f'{self.run_id}/{f.relative_to(run_dir).as_posix()}')[1]
                self.byfile[t] = self.byfile.get(t, 0) + 4
        self.m.run_record_path.write_text(json.dumps({'runId': self.run_id, 'state': 'finished', 'integrity': 'OK',
                                                      'runner': {'progress': {'byFile': self.byfile,
                                                                              'source': 'summary'}}}), encoding='utf-8')

    def scan(self):
        out = self.m.root / f'source-manifest-{self.run_id}.jsonl'
        return runsstore.build_source_manifest(self.m, self.docker, self.run_id, out, self.byfile, 'finished',
                                               'summary', 0), out

    def test_same_jsonl_as_bind_mode(self):
        summary, out = self.scan()
        self.assertEqual(summary['summaryCheck']['status'], 'OK')
        self.assertFalse(summary['hasUnexpectedItems'])
        self.assertEqual(summary['path'], out.as_posix())
        self.assertFalse((self.m.root / runsstore.JOB_NAME).exists())
        self.assertFalse((self.m.root / runsstore.RESULT_NAME).exists())
        scan = [c for c in self.backend.calls if 'oht.qa915.helper=source-manifest' in c][0]
        self.assertIn(f'{VOL}:{runsstore.C_RUNS}:ro', scan)
        self.assertIn('none', scan)
        # bind-mode reference: the same files scanned directly
        ref = self.data / 'ref' / f'source-manifest-{self.run_id}.jsonl'
        source_manifest.build(self.backend.volume_dir(VOL) / self.run_id, self.run_id, self.m.devices, ref,
                              self.byfile, 'finished', 'summary', now='X')

        def strip(path):
            lines = path.read_text(encoding='utf-8').splitlines()
            head = json.loads(lines[0])
            head['generatedAt'] = 'X'
            return [json.dumps(head)] + lines[1:-1]   # summary carries the disk budget of each location

        self.assertEqual(strip(out), strip(ref))

    def test_scan_errors_come_back_as_tool_errors(self):
        out = self.m.root / f'source-manifest-{self.run_id}.jsonl'
        with self.assertRaises(ToolError) as ctx:
            runsstore.build_source_manifest(self.m, self.docker, 'run-other', out, self.byfile, 'finished',
                                            'summary', 0)
        self.assertEqual(ctx.exception.code, 'RUN_DIR_MISSING')
        with self.assertRaises(ToolError) as ctx:
            runsstore.build_source_manifest(self.m, self.docker, self.run_id, self.data / 'elsewhere.jsonl',
                                            self.byfile, 'finished', 'summary', 0)
        self.assertEqual(ctx.exception.code, 'INVALID_ARGS')

    def test_cli_source_manifest_uses_the_container(self):
        args = cli.build_parser().parse_args(['source-manifest', '--manifest', str(self.m.path)])
        self.assertEqual(cli.dispatch(args, self.docker), 0)
        self.assertTrue((self.m.root / f'source-manifest-{self.run_id}.jsonl').is_file())
        args = cli.build_parser().parse_args(['source-manifest', '--manifest', str(self.m.path),
                                              '--run-dir', str(self.data)])
        with self.assertRaises(ToolError) as ctx:
            cli.dispatch(args, self.docker)
        self.assertEqual(ctx.exception.code, 'INVALID_ARGS')

    def test_remove_needs_manifest_and_stopped_containers(self):
        with self.assertRaises(ToolError) as ctx:
            runsstore.remove_volume(self.m, self.docker)
        self.assertEqual(ctx.exception.code, 'SOURCE_MANIFEST_MISSING')
        self.scan()
        with self.assertRaises(ToolError) as ctx:
            runsstore.remove_volume(self.m, self.docker)
        self.assertEqual(ctx.exception.code, 'CONTAINERS_RUNNING')
        lifecycle.stop(self.m, self.docker, simulator=True)
        rec = runsstore.remove_volume(self.m, self.docker)
        self.assertTrue(rec['removed'])
        self.assertEqual(rec['containersRemoved'], 1)
        self.assertNotIn(VOL, self.backend.volumes)
        self.assertEqual(runsstore.remove_volume(self.m, self.docker)['reason'], 'ALREADY_ABSENT')

    def test_force_remove_without_manifest(self):
        lifecycle.stop(self.m, self.docker, simulator=True)
        rec = runsstore.remove_volume(self.m, self.docker, force=True)
        self.assertTrue(rec['removed'] and rec['forced'])

    def test_runs_volume_command_on_bind_namespace(self):
        bind = prepare(make_config(self.data, namespace='ut-bind'))
        args = cli.build_parser().parse_args(['runs-volume', 'status', '--manifest', str(bind.path)])
        with self.assertRaises(ToolError) as ctx:
            cli.dispatch(args, self.docker)
        self.assertEqual(ctx.exception.code, 'NOT_VOLUME_MODE')
        args = cli.build_parser().parse_args(['runs-volume', 'status', '--manifest', str(self.m.path)])
        self.assertEqual(cli.dispatch(args, self.docker), 0)


if __name__ == '__main__':
    unittest.main()
