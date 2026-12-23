"""`purge` (2026-11-12): remove one finished namespace's containers · volumes · run files, keep its records
(fake Docker only, no log data)."""
from __future__ import annotations

import contextlib
import io
import json
from pathlib import Path
import tempfile
import unittest

from bench.multi_agent import cli, purge, runctl
from bench.multi_agent._fakes import FakeDockerBackend, make_config
from bench.multi_agent.dockerctl import Docker
from bench.multi_agent.errors import ToolError
from bench.multi_agent.prepare import prepare

def container(running=False):
    return {'running': running, 'restartCount': 0, 'oomKilled': False, 'exitCode': 0, 'image': 'x', 'labels': {}}


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.data = Path(self.tmp.name) / 'data'
        self.data.mkdir()
        self.backend = FakeDockerBackend()
        self.docker = Docker(run=self.backend.run)

    def tearDown(self):
        self.tmp.cleanup()

    def leave_behind(self, m, running=()):
        """What a stopped namespace leaves: every container and volume `targets` names."""
        t = purge.targets(m)
        for name in t['containers']:
            self.backend.containers[name] = container(running=name in running)
        for name in t['volumes']:
            self.backend.volumes[name] = ({'oht.qa915.namespace': m.namespace, 'oht.qa915.role': 'runs'}
                                          if name.endswith('-runs') else {})
        return t

    def ran(self, m, run_id='run-ut-1', source_manifest=True):
        m.run_record_path.write_text(json.dumps({'runId': run_id, 'state': 'finished'}), encoding='utf-8')
        if source_manifest:
            (m.root / f'source-manifest-{run_id}.jsonl').write_text('{}\n', encoding='utf-8')


class Targets(Base):
    def test_bundled_volume_namespace_names_everything_it_created(self):
        m = prepare(make_config(self.data, vehicles=4, devicesPerAgent=2, runsStorage='volume'))
        t = purge.targets(m)
        self.assertEqual(len([c for c in t['containers'] if '-g01-agent-' in c]), 2)
        self.assertIn('qa915-a-ut-ns-obs-obs-agent-1', t['containers'])
        self.assertIn(m.simulator['container'], t['containers'])
        self.assertIn('qa915-a-ut-ns-runs', t['volumes'])
        self.assertIn('qa915-a-ut-ns-obs_wal', t['volumes'])
        self.assertEqual(len([v for v in t['volumes'] if v.endswith('-db') or v.endswith('-buffer')]), 4)


class Purge(Base):
    def setUp(self):
        super().setUp()
        self.m = prepare(make_config(self.data, vehicles=4, devicesPerAgent=2, runsStorage='volume'))

    def test_never_ran_namespace_is_removed_and_marked(self):
        t = self.leave_behind(self.m)
        rec = purge.purge(self.m, self.docker)
        self.assertTrue(rec['purged'])
        self.assertEqual(rec['containersRemoved'], len(t['containers']))
        self.assertEqual(sorted(rec['volumesRemoved']), sorted(t['volumes']))
        self.assertFalse(self.backend.containers)
        self.assertFalse(self.backend.volumes)
        self.assertTrue(purge.is_purged(self.m))
        self.assertTrue(self.m.path.exists())                      # the evidence stays
        self.assertEqual(purge.purge(self.m, self.docker)['reason'], 'ALREADY_PURGED')

    def test_ran_without_source_manifest_is_refused_unless_forced(self):
        self.leave_behind(self.m)
        self.ran(self.m, source_manifest=False)
        with self.assertRaises(ToolError) as ctx:
            purge.purge(self.m, self.docker)
        self.assertEqual(ctx.exception.code, 'SOURCE_MANIFEST_MISSING')
        self.assertTrue(self.backend.volumes)                       # nothing was touched
        rec = purge.purge(self.m, self.docker, force=True)
        self.assertTrue(rec['purged'] and rec['forced'])

    def test_ran_with_source_manifest_keeps_records(self):
        self.leave_behind(self.m)
        self.ran(self.m)
        rec = purge.purge(self.m, self.docker)
        self.assertTrue(rec['purged'])
        self.assertTrue(self.m.run_record_path.exists())
        self.assertTrue((self.m.root / 'source-manifest-run-ut-1.jsonl').exists())

    def test_continuous_run_needs_no_source_manifest(self):
        # 연속 발생은 발생기가 지난 파일을 지워 source-manifest 를 만들 수 없다.
        m = prepare(make_config(self.data, namespace='ut-cont', vehicles=4, devicesPerAgent=2, runsStorage='volume',
                                continuous=True, retainHours=1, durationSec=21600))
        self.leave_behind(m)
        self.ran(m, source_manifest=False)
        self.assertTrue(purge.purge(m, self.docker)['purged'])

    def test_running_container_refuses_and_removes_nothing(self):
        t = self.leave_behind(self.m, running={self.m.simulator['container']})
        with self.assertRaises(ToolError) as ctx:
            purge.purge(self.m, self.docker)
        self.assertEqual(ctx.exception.code, 'CONTAINERS_RUNNING')
        self.assertEqual(len(self.backend.containers), len(t['containers']))
        self.assertEqual(len(self.backend.volumes), len(t['volumes']))

    def test_foreign_runs_volume_is_not_removed(self):
        self.leave_behind(self.m)
        self.backend.volumes['qa915-a-ut-ns-runs'] = {'oht.qa915.namespace': 'other', 'oht.qa915.role': 'runs'}
        rec = purge.purge(self.m, self.docker)
        self.assertFalse(rec['purged'])
        self.assertIn('qa915-a-ut-ns-runs', self.backend.volumes)
        self.assertFalse(purge.is_purged(self.m))                   # retried next time

    def test_cli_purge(self):
        self.leave_behind(self.m)
        args = cli.build_parser().parse_args(['purge', '--manifest', str(self.m.path)])
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(cli.dispatch(args, self.docker), 0)
        self.assertTrue(purge.is_purged(self.m))


class StopGenerator(Base):
    """연속 발생의 '발생 정지': runner 에 stop 을 보낸다(가짜 runner 클라이언트)."""

    class Client:
        def __init__(self, status, body=None):
            self.status, self.body, self.posted = status, body, []

        def post(self, path, body=None):
            self.posted.append(path)
            return self.status, self.body, None

    def setUp(self):
        super().setUp()
        self.m = prepare(make_config(self.data, continuous=True, retainHours=1, durationSec=21600))

    def test_stop_needs_a_run(self):
        with self.assertRaises(ToolError) as ctx:
            runctl.stop_generator(self.m, self.Client(202))
        self.assertEqual(ctx.exception.code, 'NO_RUN_RECORD')

    def test_stop_posts_once_and_maps_409(self):
        self.ran(self.m)
        c = self.Client(202, {'runId': 'run-ut-1', 'state': 'stopping'})
        self.assertEqual(runctl.stop_generator(self.m, c)['state'], 'stopping')
        self.assertEqual(c.posted, ['/sim/v1/runs/current/stop'])
        with self.assertRaises(ToolError) as ctx:
            runctl.stop_generator(self.m, self.Client(409))
        self.assertEqual(ctx.exception.code, 'NO_ACTIVE_RUN')

    def test_config_keeps_continuous_and_retain(self):
        self.assertTrue(self.m.config['continuous'])
        self.assertEqual(self.m.config['retainHours'], 1)
        self.assertFalse(prepare(make_config(self.data, namespace='ut-plain')).config['continuous'])


class BindMode(Base):
    def test_bind_run_files_and_agent_state_are_emptied(self):
        m = prepare(make_config(self.data, namespace='ut-bind'))
        self.leave_behind(m)
        (m.runs_root / 'run-x').mkdir(parents=True)
        (m.runs_root / 'run-x' / 'TST-0001.log').write_text('fake line\n', encoding='utf-8')
        m.agent_state.mkdir(parents=True, exist_ok=True)
        (m.agent_state / 'TST-0001').mkdir()
        rec = purge.purge(m, self.docker)
        self.assertTrue(rec['purged'])
        self.assertEqual(list(m.runs_root.iterdir()), [])
        self.assertEqual(list(m.agent_state.iterdir()), [])
        self.assertEqual(sorted(rec['foldersEmptied']), sorted([m.runs_root.relative_to(m.root).as_posix(),
                                                                 m.agent_state.relative_to(m.root).as_posix()]))


if __name__ == '__main__':
    unittest.main()
