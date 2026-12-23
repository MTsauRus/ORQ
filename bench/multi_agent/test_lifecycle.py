"""AC4 · AC5 · AC6 · AC11: prestart checks, stage evidence, batch start with failure preservation, lock, stop scope,
memory gate and measure (fake Docker only)."""
from __future__ import annotations

import json
from pathlib import Path
import tempfile
import unittest

from bench.multi_agent import lifecycle, lock, resources
from bench.multi_agent._fakes import FakeDockerBackend, evidence, make_config, meminfo
from bench.multi_agent.dockerctl import Docker, parse_mem_usage, sanitized_env
from bench.multi_agent.errors import ToolError
from bench.multi_agent.prepare import prepare

GIB = 1024 ** 3
MIB = 1024 ** 2


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.data = Path(self.tmp.name) / 'data'
        self.data.mkdir()
        self.backend = FakeDockerBackend(images={'fluent/fluent-bit:5.2.0', 'python:3.12-slim'})
        self.backend.meminfo = meminfo(8 * 1024 ** 2, 6 * 1024 ** 2)      # 8 GiB VM, 25 % used
        self.docker = Docker(run=self.backend.run)
        self.clock = [0.0]

    def tearDown(self):
        self.tmp.cleanup()

    def manifest(self, **overrides):
        return prepare(make_config(self.data, **overrides))

    def sleep(self, s):
        self.clock[0] += s

    def start(self, m, **kw):
        return lifecycle.start(m, self.docker, sleep=self.sleep, clock=lambda: self.clock[0], **kw)

    def compose_ups(self):
        return [c for c in self.backend.calls if c[:2] == ['docker', 'compose'] and 'up' in c]

    def evidence_file(self, name='ev.json', **kw):
        p = self.data / name
        p.write_text(json.dumps(evidence(**kw)), encoding='utf-8')
        return p.as_posix()


class StartTest(Base):
    def test_batches_in_order_with_no_build_pull_never(self):
        m = self.manifest(vehicles=5, startBatchSize=2)
        record = self.start(m)
        self.assertTrue(record['complete'])
        ups = self.compose_ups()
        self.assertEqual(len(ups), 3)
        for call in ups:
            self.assertEqual(call[call.index('up'):call.index('up') + 5], ['up', '-d', '--no-build', '--pull', 'never'])
            self.assertEqual(call[call.index('-p') + 1], 'qa915-a-ut-ns-g01')
        self.assertEqual(ups[0][-2:], ['agent-0001', 'agent-0002'])
        self.assertEqual(ups[2][-1:], ['agent-0005'])
        self.assertEqual(len(record['started']), 5)
        self.assertEqual([c['name'] for c in record['prestart']],
                         ['agent_conf_present', 'runner_present', 'image_agentImage', 'image_simulatorImage',
                          'disk_free_floor', 'docker_linux', 'vm_usage_below_threshold'])
        # first batch has no per-agent sample (pilot); after it the in-run container peak feeds the projection
        self.assertEqual([g['reason'] for g in record['gate']], ['PILOT_NO_PER_AGENT_SAMPLE', 'OK', 'OK'])
        self.assertEqual(record['gate'][1]['perAgentBytes'], 10 * MIB)
        self.assertTrue(Path(record['recordFile']).is_file())
        self.assertFalse(m.lock_path.exists())

    def test_batches_do_not_cross_groups(self):
        m = self.manifest(vehicles=5, groupSize=3, startBatchSize=2)
        batches = lifecycle.plan_batches(m)
        self.assertEqual([(b['group'], [s['service'] for s in b['services']]) for b in batches],
                         [('g01', ['agent-0001', 'agent-0002']), ('g01', ['agent-0003']),
                          ('g02', ['agent-0004', 'agent-0005'])])

    def test_batch_size_validation(self):
        m = self.manifest(vehicles=3)
        for bad in (0, -1, 101, '5', True):
            with self.subTest(bad=bad), self.assertRaises(ToolError) as ctx:
                self.start(m, batch_size=bad)
            self.assertEqual(ctx.exception.code, 'INVALID_ARGS')
        self.assertEqual(self.compose_ups(), [])

    def test_prestart_blocks_before_any_up(self):
        m = self.manifest(vehicles=3)
        self.backend.images.discard('fluent/fluent-bit:5.2.0')
        with self.assertRaises(ToolError) as ctx:
            self.start(m)
        self.assertEqual(ctx.exception.code, 'PRESTART_FAILED')
        self.assertIn('image_agentImage', str(ctx.exception))
        self.backend.images.add('fluent/fluent-bit:5.2.0')
        self.backend.meminfo = meminfo(8 * 1024 ** 2, 1 * 1024 ** 2)       # 87 % used: pilot is blocked too
        with self.assertRaises(ToolError) as ctx:
            self.start(m)
        self.assertEqual(ctx.exception.code, 'PRESTART_FAILED')
        self.assertIn('vm_usage_below_threshold', str(ctx.exception))
        self.assertEqual(self.compose_ups(), [])

    def test_stage_evidence_required_above_pilot(self):
        m = self.manifest(vehicles=30, startBatchSize=10)
        with self.assertRaises(ToolError) as ctx:
            self.start(m)
        self.assertEqual(ctx.exception.code, 'STAGE_EVIDENCE_REQUIRED')
        self.assertEqual(self.compose_ups(), [])
        # operator-declared peak is accepted as evidence (documented as "peak incl. retry")
        record = self.start(m, per_agent=10 * MIB)
        self.assertTrue(record['complete'])
        self.assertEqual(len(self.compose_ups()), 3)
        self.assertTrue(all(g['allowed'] and g['reason'] == 'OK' for g in record['gate']))
        self.assertIn({'bytes': 10 * MIB, 'source': 'operator:--per-agent'}, record['gate'][0]['perAgentSources'])

    def test_evidence_file_feeds_projection_and_blocks(self):
        m = self.manifest(vehicles=30, startBatchSize=10)
        ev = self.evidence_file(per_agent=1 * GIB, fixed=1 * GIB)         # 1 GiB/agent × 10 + 1 GiB > 70 % of 8 GiB
        with self.assertRaises(ToolError) as ctx:
            self.start(m, evidence_paths=[ev])
        rec = ctx.exception.details['record']
        self.assertEqual(rec['stoppedReason'], 'MEMORY_GATE:PROJECTED_ABOVE_THRESHOLD')
        self.assertEqual(rec['started'], [])
        self.assertEqual(len(rec['notStarted']), 30)
        self.assertEqual(rec['gate'][0]['fixedBytes'], 2 * GIB)          # max(baseline evidence 1 GiB, current 2 GiB)
        self.assertEqual(self.compose_ups(), [])
        ev = self.evidence_file('ev2.json', per_agent=20 * MIB, fixed=2 * GIB)
        rec = self.start(m, evidence_paths=[ev])
        self.assertTrue(rec['complete'])
        self.assertEqual(rec['evidence'][0]['perAgentBytes'], 20 * MIB)
        self.assertEqual(rec['gate'][0]['perAgentBytes'], 20 * MIB)
        self.assertIsNotNone(rec['inrunPeaks']['vmIncrementPerAgent'])
        with self.assertRaises(ToolError) as ctx:
            self.start(m, evidence_paths=[self.data.joinpath('nope.json').as_posix()])
        self.assertEqual(ctx.exception.code, 'INVALID_EVIDENCE')

    def test_inrun_peak_raises_per_agent_between_batches(self):
        m = self.manifest(vehicles=20, startBatchSize=10)
        ev = self.evidence_file(per_agent=10 * MIB, fixed=2 * GIB)
        # agents of this namespace report 300 MiB each once running → second batch projection must use that
        self.backend.stats ={f'qa915-a-ut-ns-g01-agent-{i:04d}-1': '300MiB / 1GiB' for i in range(1, 21)}
        with self.assertRaises(ToolError) as ctx:
            self.start(m, evidence_paths=[ev])
        rec = ctx.exception.details['record']
        self.assertEqual(rec['stoppedReason'], 'MEMORY_GATE:PROJECTED_ABOVE_THRESHOLD')
        self.assertEqual(len(rec['started']), 10)
        self.assertEqual(rec['gate'][1]['perAgentBytes'], 300 * MIB)
        self.assertIn('inrun:containerPeak', [s['source'] for s in rec['gate'][1]['perAgentSources']])

    def test_failed_batch_stops_sequence_and_preserves_state(self):
        m = self.manifest(vehicles=6, startBatchSize=2)
        self.backend.fail_services.add('agent-0003')
        with self.assertRaises(ToolError) as ctx:
            self.start(m)
        self.assertEqual(ctx.exception.code, 'PARTIAL_START')
        record = ctx.exception.details['record']
        self.assertEqual(record['started'], ['qa915-a-ut-ns-g01-agent-0001-1', 'qa915-a-ut-ns-g01-agent-0002-1',
                                             'qa915-a-ut-ns-g01-agent-0004-1'])
        self.assertEqual([f['container'] for f in record['failed']], ['qa915-a-ut-ns-g01-agent-0003-1'])
        self.assertEqual(record['failed'][0]['reason'], 'MISSING')
        self.assertEqual(record['notStarted'], ['TST-0005', 'TST-0006'])
        self.assertEqual(record['stoppedReason'], 'BATCH_FAILED')
        self.assertIn('--devices TST-0003,TST-0005,TST-0006', record['resume'])
        self.assertEqual(len(self.compose_ups()), 2)
        self.assertTrue(self.backend.container_running('qa915-a-ut-ns-g01-agent-0001-1'))
        self.assertFalse(m.lock_path.exists())
        self.backend.fail_services.clear()
        record = self.start(m, devices=['TST-0003', 'TST-0005', 'TST-0006'])
        self.assertTrue(record['complete'])
        self.assertEqual(len(self.compose_ups()), 4)

    def test_oom_counts_as_failure(self):
        m = self.manifest(vehicles=2, startBatchSize=2)
        self.backend.oom_services.add('agent-0002')
        with self.assertRaises(ToolError) as ctx:
            self.start(m)
        self.assertEqual(ctx.exception.details['record']['failed'][0]['reason'], 'OOM_KILLED')

    def test_lock_blocks_concurrent_commands_and_unlock_is_pid_aware(self):
        m = self.manifest()
        with lock.NamespaceLock(m.lock_path, 'test'):
            with self.assertRaises(ToolError) as ctx:
                self.start(m)
            self.assertEqual(ctx.exception.code, 'LOCK_HELD')
            self.assertFalse(ctx.exception.details['stale'])
            with self.assertRaises(ToolError) as ctx:
                lock.unlock(m.lock_path)
            self.assertEqual(ctx.exception.code, 'LOCK_ACTIVE')
        self.assertFalse(m.lock_path.exists())
        m.lock_path.write_text(json.dumps({'pid': 2 ** 22 + 12345, 'command': 'crashed'}), encoding='utf-8')
        with self.assertRaises(ToolError) as ctx:
            self.start(m)
        self.assertTrue(ctx.exception.details['stale'])
        self.assertTrue(lock.unlock(m.lock_path)['removed'])
        self.assertTrue(self.start(m)['complete'])

    def test_stop_only_named_services_and_simulator(self):
        m = self.manifest(vehicles=3, startBatchSize=3)
        self.start(m)
        self.backend.containers['oht-lb-agent-1'] = {'running': True, 'restartCount': 0, 'oomKilled': False, 'exitCode': 0}
        rec = lifecycle.stop(m, self.docker, devices=['TST-0002'])
        self.assertEqual(rec['stopped'], ['agent-0002'])
        self.assertFalse(self.backend.container_running('qa915-a-ut-ns-g01-agent-0002-1'))
        self.assertTrue(self.backend.container_running('qa915-a-ut-ns-g01-agent-0001-1'))
        self.assertTrue(self.backend.container_running('oht-lb-agent-1'))
        for call in self.backend.calls:
            self.assertNotIn('down', call)
            self.assertNotIn('prune', call)
        rec = self.start(m, devices=['TST-0002'])
        self.assertEqual(rec['started'], ['qa915-a-ut-ns-g01-agent-0002-1'])
        rec = lifecycle.stop(m, self.docker, simulator=True, agents=False)
        self.assertEqual(rec['stopped'], ['simulator'])
        self.assertEqual(self.backend.calls[-1][self.backend.calls[-1].index('-p') + 1], 'qa915-a-ut-ns-sim')

    def test_start_simulator_runs_prestart(self):
        m = self.manifest()
        rec = self.start(m, simulator=True)
        self.assertTrue(rec['complete'])
        self.assertTrue(self.backend.container_running('qa915-a-ut-ns-sim-simulator-1'))
        self.backend.images.discard('python:3.12-slim')
        with self.assertRaises(ToolError) as ctx:
            self.start(m, simulator=True)
        self.assertEqual(ctx.exception.code, 'PRESTART_FAILED')

    def test_status_and_estimate(self):
        m = self.manifest(vehicles=3, startBatchSize=3)
        self.start(m)
        self.backend.containers['qa915-a-ut-ns-g01-agent-0003-1']['running'] = False
        st = lifecycle.status(m, self.docker)
        self.assertEqual((st['agents'], st['running']), (3, 2))
        self.assertEqual(st['groups'][0]['exited'], 1)
        self.assertFalse(st['simulator']['running'])
        self.assertIsNone(st['lock'])
        self.assertTrue(st['runs']['consistent'])
        st = lifecycle.status(m, self.docker, estimate=100, evidence_paths=[self.evidence_file(per_agent=20 * MIB)])
        self.assertEqual(st['estimate']['perAgentBytes'], 20 * MIB)
        self.assertEqual(st['estimate']['nextTotalAgents'], 100)
        self.assertTrue(st['estimate']['allowed'])                      # 2 GiB fixed + 100 × 20 MiB ≈ 49 %
        st = lifecycle.status(m, self.docker, estimate=100, evidence_paths=[self.evidence_file(per_agent=40 * MIB)])
        self.assertFalse(st['estimate']['allowed'])                     # 2 GiB + 100 × 40 MiB ≈ 74 % > 70 %
        st = lifecycle.status(m, self.docker, estimate=2000, per_agent=48 * MIB)
        self.assertEqual((st['estimate']['allowed'], st['estimate']['reason']), (False, 'PROJECTED_ABOVE_THRESHOLD'))
        st = lifecycle.status(m, self.docker, estimate=100)
        self.assertEqual(st['estimate']['reason'], 'PER_AGENT_NOT_MEASURED')
        with self.assertRaises(ToolError):
            lifecycle.status(m, self.docker, estimate=0)


class MeasureTest(Base):
    def test_baseline_then_normal(self):
        m = self.manifest(vehicles=3, startBatchSize=3)
        with self.assertRaises(ToolError) as ctx:
            lifecycle.measure(m, self.docker, 'normal', samples=2, interval=0, sleep=self.sleep)
        self.assertEqual(ctx.exception.code, 'AGENTS_NOT_RUNNING')
        base = lifecycle.measure(m, self.docker, 'baseline', samples=3, interval=1, sleep=self.sleep)
        self.assertEqual((base['label'], base['runningAgents'], base['fixedBaseline']), ('baseline', 0, 2 * GIB))
        self.assertIsNone(base['perAgentBytes'])
        self.assertEqual(self.clock[0], 2)
        self.start(m)
        with self.assertRaises(ToolError) as ctx:
            lifecycle.measure(m, self.docker, 'baseline', samples=1, sleep=self.sleep)
        self.assertEqual(ctx.exception.code, 'AGENTS_RUNNING')
        self.backend.stats = {f'qa915-a-ut-ns-g01-agent-{i:04d}-1': '30MiB / 64MiB' for i in range(1, 4)}
        self.backend.meminfo = meminfo(8 * 1024 ** 2, 6 * 1024 ** 2 - 300 * 1024)   # VM grew 300 MiB for 3 agents
        rec = lifecycle.measure(m, self.docker, 'retry', samples=2, interval=0, baseline_path=base['recordFile'],
                                sleep=self.sleep)
        self.assertEqual(rec['runningAgents'], 3)
        self.assertEqual(rec['containerMaxPeak'], 30 * MIB)
        self.assertEqual(rec['vmIncrementPerAgent'], 100 * MIB)         # (VM − baseline) / 3 includes the shim gap
        self.assertEqual(rec['perAgentBytes'], 100 * MIB)               # larger of the two
        self.assertEqual(rec['fixedBasis'], 'baselineRecord')
        loaded = lifecycle.load_evidence([rec['recordFile']])[0]
        self.assertEqual(loaded['perAgentBytes'], 100 * MIB)
        with self.assertRaises(ToolError):
            lifecycle.measure(m, self.docker, 'weird', sleep=self.sleep)


class ResourcesTest(unittest.TestCase):
    def test_meminfo_and_gate(self):
        mem = resources.parse_meminfo('MemTotal:       16121920 kB\nMemFree: 1 kB\nMemAvailable:    8060960 kB\n')
        self.assertEqual(mem['total'], 16121920 * 1024)
        self.assertEqual(mem['used'], mem['total'] - 8060960 * 1024)
        self.assertEqual(resources.parse_meminfo('garbage')['used'], 'NOT_MEASURED')
        g = resources.gate(100, 50, 0, None, 5)
        self.assertEqual((g['allowed'], g['reason']), (True, 'PILOT_NO_PER_AGENT_SAMPLE'))
        g = resources.gate(100, 50, 0, None, 11)
        self.assertEqual((g['allowed'], g['reason']), (False, 'PER_AGENT_NOT_MEASURED'))
        g = resources.gate(100, 71, 1, 1, 2)
        self.assertEqual(g['reason'], 'CURRENT_ABOVE_THRESHOLD')
        g = resources.gate(100, 50, 22, 12, 4)                    # fixed 28 + 12×4 = 76 > 70
        self.assertEqual((g['allowed'], g['reason'], g['fixedBytes'], g['projectedBytes']),
                         (False, 'PROJECTED_ABOVE_THRESHOLD', 28, 76))
        g = resources.gate(100, 50, 22, 12, 3)                    # 28 + 36 = 64
        self.assertEqual((g['allowed'], g['projectedRatio']), (True, 0.64))
        g = resources.gate(100, 50, 22, 12, 3, fixed_floor_bytes=40)   # baseline says fixed is 40 → 76
        self.assertEqual((g['allowed'], g['fixedBytes']), (False, 40))
        g = resources.gate('NOT_MEASURED', 1, 0, None, 1)
        self.assertEqual(g['reason'], 'VM_NOT_MEASURED')
        self.assertEqual(resources.limit_sum(64 * MIB, 2000, 16 * GIB)['limitSumRatio'], 7.8125)

    def test_per_agent_estimate_takes_the_largest(self):
        value, sources = resources.per_agent_estimate([evidence(per_agent=10), evidence('retry', per_agent=30)], 20,
                                                      {'containerPeak': 25, 'vmIncrementPerAgent': 28})
        self.assertEqual(value, 30)
        self.assertEqual(len(sources), 5)
        self.assertEqual(resources.per_agent_estimate([], None, None), (None, []))
        with self.assertRaises(ValueError):
            resources.validate_evidence({'record': 'x'})
        with self.assertRaises(ValueError):
            resources.validate_evidence({**evidence(), 'perAgentBytes': None})

    def test_evidence_from_samples(self):
        samples = [{'vmTotal': 100, 'vmUsed': 60, 'containerSum': 20, 'containerMax': 5, 'running': 4},
                   {'vmTotal': 100, 'vmUsed': 70, 'containerSum': 24, 'containerMax': 7, 'running': 4}]
        rec = resources.evidence_from_samples('normal', samples, 1.0, 30, 'ns', 't')
        self.assertEqual((rec['vmUsedPeak'], rec['containerMaxPeak'], rec['fixedBaseline']), (70, 7, 30))
        self.assertEqual(rec['vmIncrementPerAgent'], 10)      # (70 − 30) / 4
        self.assertEqual(rec['perAgentBytes'], 10)
        rec = resources.evidence_from_samples('normal', samples, 1.0, None, 'ns', 't')
        self.assertEqual(rec['fixedBaseline'], 40)            # min observed gap
        self.assertIn('less conservative', rec['fixedBasis'])
        with self.assertRaises(ValueError):
            resources.evidence_from_samples('baseline', samples, 1.0, None, 'ns', 't')
        with self.assertRaises(ValueError):
            resources.evidence_from_samples('normal', [samples[0], {**samples[1], 'running': 5}], 1.0, None, 'ns', 't')

    def test_docker_helpers(self):
        self.assertEqual(parse_mem_usage('12.5MiB / 64MiB'), int(12.5 * MIB))
        self.assertEqual(parse_mem_usage('1.2GiB / 15.4GiB'), int(1.2 * GIB))
        self.assertIsNone(parse_mem_usage('--'))
        env = sanitized_env({'PATH': 'x', 'OHT_LB_CLICKHOUSE_DATA': 'bad', 'SRV208_SCRATCH': 'bad', 'HOME': 'h'})
        self.assertEqual(env, {'PATH': 'x', 'HOME': 'h'})


if __name__ == '__main__':
    unittest.main()
