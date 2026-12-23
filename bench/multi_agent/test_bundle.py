"""Bundled agents (devicesPerAgent > 1): rendered Fluent Bit config, layout, manifest guards, start and evidence."""
from __future__ import annotations

import json
from pathlib import Path
import re
import tempfile
import unittest

from bench.multi_agent import bundle, lifecycle
from bench.multi_agent._fakes import REPO_ROOT, FakeDockerBackend, evidence, make_config, meminfo
from bench.multi_agent.dockerctl import Docker
from bench.multi_agent.errors import ToolError
from bench.multi_agent.manifest import Manifest
from bench.multi_agent.prepare import AGENT_CONF_REL, prepare

MIB = 1024 ** 2
TEMPLATE = (REPO_ROOT / AGENT_CONF_REL).read_text(encoding='utf-8')


def sections(text: str) -> list[tuple[str, dict]]:
    """[(SECTION, {key.lower(): value})] of a rendered config (comments and blanks skipped)."""
    out = []
    for line in text.splitlines():
        s = line.strip()
        if not s or s.startswith('#'):
            continue
        if m := re.fullmatch(r'\[([A-Z_]+)\]', s):
            out.append((m.group(1), {}))
        else:
            k, _, v = s.partition(' ')
            out[-1][1][k.lower()] = v.strip()
    return out


class RenderTest(unittest.TestCase):
    def test_each_device_gets_own_input_filter_output_and_db(self):
        devices = ['TST-0001', 'TST-0002', 'TST-0003']
        secs = sections(bundle.render(TEMPLATE, devices))
        self.assertEqual([n for n, _ in secs].count('SERVICE'), 1)
        inputs = [kv for n, kv in secs if n == 'INPUT']
        outputs = [kv for n, kv in secs if n == 'OUTPUT']
        filters = [kv for n, kv in secs if n == 'FILTER']
        self.assertEqual(len(inputs), 3)
        self.assertEqual(len(outputs), 3)
        for d, i, f, o in zip(devices, inputs, filters, outputs):
            self.assertEqual(i['tag'], f'oht.dev.{d}')
            self.assertEqual(i['alias'], f'tail.{d}')       # 지표 name 라벨로 장비를 구분한다
            self.assertEqual(o['alias'], f'http.{d}')
            self.assertEqual(f['match'], f'oht.dev.{d}')
            self.assertEqual(o['match'], f'oht.dev.{d}')
            self.assertEqual(i['db'], f'/fluent-bit/db/{d}.db')
            self.assertIn(f'/{d}/', i['path'])
            self.assertEqual(f['record'], f'device_id {d}')
            # output settings stay those of the repo agent (env-driven host/port/compress, retry, buffer limit)
            self.assertEqual(o['compress'], '${OHT_AGENT_COMPRESS}')
            self.assertEqual(o['host'], '${OHT_INGEST_HOST}')
            self.assertEqual(o['retry_limit'], 'no_limits')
        self.assertNotIn('${OHT_DEVICE_ID}', bundle.render(TEMPLATE, devices))
        tags = [i['tag'] for i in inputs]
        self.assertEqual(len(set(tags)), 3)

    def test_service_extra_goes_into_service_only_and_replaces_existing_key(self):
        devices = ['TST-0001', 'TST-0002']
        text = bundle.render(TEMPLATE, devices, service_extra={'storage.max_chunks_up': '512'})
        secs = sections(text)
        service = [kv for n, kv in secs if n == 'SERVICE']
        self.assertEqual(len(service), 1)
        self.assertEqual(service[0]['storage.max_chunks_up'], '512')
        self.assertEqual(text.count('storage.max_chunks_up'), 1)                  # not repeated per device
        again = bundle.render(TEMPLATE.replace('[SERVICE]', '[SERVICE]\n    storage.max_chunks_up 128', 1), devices,
                              service_extra={'storage.max_chunks_up': '64'})
        self.assertEqual(again.count('storage.max_chunks_up'), 1)
        self.assertRegex(again, r'storage\.max_chunks_up\s+64')
        self.assertEqual(bundle.render(TEMPLATE, devices, service_extra=None), bundle.render(TEMPLATE, devices))

    def test_chunk_limits_scale_with_bundle_size(self):
        # [SERVICE] storage.max_chunks_up is per process: the default 128 starved 100 devices (QA-916 rt1000-1103).
        secs = sections(bundle.render(TEMPLATE, [f'TST-{i:04d}' for i in range(1, 101)]))
        service = next(kv for n, kv in secs if n == 'SERVICE')
        self.assertEqual(service['storage.max_chunks_up'], '400')
        self.assertEqual(service['storage.backlog.mem_limit'], '16M')    # other SERVICE keys untouched
        for kv in (kv for n, kv in secs if n == 'INPUT'):
            self.assertEqual(kv['mem_buf_limit'], '4M')                   # replaced in place, not duplicated
            self.assertEqual(kv['storage.type'], 'filesystem')
        text = bundle.render(TEMPLATE, ['TST-0001'])
        self.assertEqual(text.lower().count('mem_buf_limit'), 1)
        self.assertEqual(text.count('storage.max_chunks_up'), 1)
        # a template that already sets the key is overridden, not duplicated
        tpl = TEMPLATE.replace('[SERVICE]', '[SERVICE]' + chr(10) + '    storage.max_chunks_up 7')
        text = bundle.render(tpl, ['TST-0001', 'TST-0002'])
        self.assertEqual(text.count('storage.max_chunks_up'), 1)
        self.assertEqual(next(kv for n, kv in sections(text) if n == 'SERVICE')['storage.max_chunks_up'], '8')

    def test_template_without_match_is_refused(self):
        bad = '[SERVICE]\n    Flush 1\n[INPUT]\n    Name tail\n    Tag oht.log\n[OUTPUT]\n    Name http\n'
        with self.assertRaises(ToolError) as ctx:
            bundle.render(bad, ['A-0001'])
        self.assertEqual(ctx.exception.code, 'AGENT_TEMPLATE')


class Tmp(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.data = Path(self.tmp.name) / 'data'
        self.data.mkdir()

    def tearDown(self):
        self.tmp.cleanup()


class LayoutTest(Tmp):
    def test_one_service_per_bundle_and_last_bundle_short(self):
        m = prepare(make_config(self.data, vehicles=250, devicesPerAgent=100, groupSize=2, agentCompress='gzip'))
        services = m.services()
        self.assertEqual([s['service'] for s in services], ['agent-0001', 'agent-0101', 'agent-0201'])
        self.assertEqual([len(s['devices']) for s in services], [100, 100, 50])
        self.assertEqual([g['id'] for g in m.groups], ['g01', 'g02'])
        self.assertEqual(services[2]['devices'][-1], 'TST-0250')
        # bundled tail DB / buffer live in project named volumes, not on the data/ bind mount
        self.assertNotIn('db', services[0])
        self.assertEqual(services[0]['dbVolume'], 'qa915-a-ut-ns-g01_agent-0001-db')
        self.assertEqual(services[2]['bufferVolume'], 'qa915-a-ut-ns-g02_agent-0201-buffer')
        conf = m.rel(services[0]['agentConf'])
        self.assertTrue(conf.is_file())
        self.assertEqual(sum(1 for n, _ in sections(conf.read_text(encoding='utf-8')) if n == 'INPUT'), 100)
        compose = m.rel(m.groups[0]['composeFile']).read_text(encoding='utf-8')
        self.assertIn('OHT_AGENT_COMPRESS: "gzip"', compose)
        self.assertNotIn('OHT_DEVICE_ID', compose)
        self.assertIn(conf.as_posix(), compose)
        self.assertIn('source: "agent-0001-db"', compose)
        self.assertIn('agent-0101-buffer: {}', compose)
        self.assertNotIn('state/agents', compose)
        # device filter selects the bundle that holds the device
        self.assertEqual([s['service'] for s in m.services(['TST-0150'])], ['agent-0101'])
        with self.assertRaises(ToolError):
            m.services(['TST-0251'])
        Manifest.load(m.path)

    def test_bundled_conf_is_hashed(self):
        m = prepare(make_config(self.data, vehicles=4, devicesPerAgent=2))
        conf = m.rel(m.services()[1]['agentConf'])
        conf.write_text(conf.read_text(encoding='utf-8') + '# edit\n', encoding='utf-8')
        with self.assertRaises(ToolError) as ctx:
            Manifest.load(m.path)
        self.assertEqual(ctx.exception.code, 'MANIFEST_TAMPERED')

    def test_vehicle_limits(self):
        make_config(self.data, vehicles=5000, devicesPerAgent=100)
        for kw in ({'vehicles': 2001}, {'vehicles': 10000, 'devicesPerAgent': 100}, {'devicesPerAgent': 0},
                   {'devicesPerAgent': 501}, {'agentCompress': 'zstd'}):
            with self.subTest(kw=kw), self.assertRaises(ToolError) as ctx:
                make_config(self.data, **kw)
            self.assertEqual(ctx.exception.code, 'INVALID_CONFIG')

    def test_sim_workers_reach_the_runner(self):
        m = prepare(make_config(self.data, vehicles=3, simWorkers=0))
        sim = m.rel(m.simulator['composeFile']).read_text(encoding='utf-8')
        self.assertIn('OHT_SIM_WORKERS: "0"', sim)
        self.assertEqual(make_config(self.data)['simWorkers'], 1)
        for bad in (-1, 65, True, '4'):
            with self.subTest(bad=bad), self.assertRaises(ToolError):
                make_config(self.data, simWorkers=bad)

    def test_per_device_layout_unchanged(self):
        m = prepare(make_config(self.data, vehicles=3))
        s = m.services()[0]
        self.assertNotIn('devices', s)
        self.assertNotIn('agentConf', s)
        self.assertEqual(s['db'], 'state/agents/TST-0001/db')
        compose = m.rel(m.groups[0]['composeFile']).read_text(encoding='utf-8')
        self.assertIn((REPO_ROOT / AGENT_CONF_REL).as_posix(), compose)
        self.assertIn('OHT_DEVICE_ID: "TST-0001"', compose)


class StartTest(Tmp):
    def setUp(self):
        super().setUp()
        self.backend = FakeDockerBackend(images={'fluent/fluent-bit:5.2.0', 'python:3.12-slim'})
        self.backend.meminfo = meminfo(8 * 1024 ** 2, 6 * 1024 ** 2)
        self.docker = Docker(run=self.backend.run)
        self.clock = [0.0]

    def start(self, m, **kw):
        def sleep(s):
            self.clock[0] += s
        return lifecycle.start(m, self.docker, sleep=sleep, clock=lambda: self.clock[0], **kw)

    def ev(self, name, per_agent_count):
        rec = evidence(per_agent=50 * MIB, fixed=2 * 1024 ** 3)
        if per_agent_count is not None:
            rec['devicesPerAgent'] = per_agent_count
        p = self.data / name
        p.write_text(json.dumps(rec), encoding='utf-8')
        return p.as_posix()

    def test_bundles_start_and_report_devices(self):
        m = prepare(make_config(self.data, vehicles=300, devicesPerAgent=100, startBatchSize=2))
        rec = self.start(m)
        self.assertTrue(rec['complete'])
        self.assertEqual(len(rec['started']), 3)          # 3 containers, below the pilot size

    def test_evidence_must_match_bundle_size(self):
        m = prepare(make_config(self.data, vehicles=300, devicesPerAgent=100))
        for name, count in (('old.json', None), ('one.json', 1), ('fifty.json', 50)):
            with self.subTest(count=count), self.assertRaises(ToolError) as ctx:
                self.start(m, evidence_paths=[self.ev(name, count)])
            self.assertEqual(ctx.exception.code, 'EVIDENCE_MISMATCH')
        rec = self.start(m, evidence_paths=[self.ev('same.json', 100)])
        self.assertTrue(rec['complete'])

    def test_per_device_namespace_still_accepts_old_evidence(self):
        m = prepare(make_config(self.data, vehicles=3))
        rec = self.start(m, evidence_paths=[self.ev('old.json', None)])
        self.assertTrue(rec['complete'])


if __name__ == '__main__':
    unittest.main()
