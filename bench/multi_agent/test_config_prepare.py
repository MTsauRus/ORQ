"""AC1 · AC2 · AC5 · AC6: config validation, 1/3/100/2000 generation, manifest immutability.

OPS-806: role a/both 는 관측 compose(compose/obs.yml)와 file_sd 대상 파일(obs/targets/*.yml)도 만든다.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import re
import tempfile
import unittest

from bench.multi_agent import yamlout
from bench.multi_agent._fakes import REPO_ROOT, make_config
from bench.multi_agent.config import device_ids, normalize, parse_size
from bench.multi_agent.errors import ToolError
from bench.multi_agent.manifest import Manifest
from bench.multi_agent.prepare import prepare


OBS_JOBS = ('fluentbit', 'runner', 'oht-backend', 'lb', 'clickhouse', 'kafka')


def parse_file_sd(text: str) -> list[dict]:
    """yamlout 이 쓴 file_sd 목록(문자열은 JSON 따옴표)을 [{'targets': [...], 'labels': {...}}] 로 읽는다."""
    if text == '[]\n':
        return []
    groups, section = [], None
    for line in text.splitlines():
        if line.startswith('- targets:'):
            groups.append({'targets': [], 'labels': {}})
            section = 'targets'
        elif line == '  labels:':
            section = 'labels'
        elif section == 'targets' and (m := re.fullmatch(r'    - (".*")', line)):
            groups[-1]['targets'].append(json.loads(m.group(1)))
        elif section == 'labels' and (m := re.fullmatch(r'    ([A-Za-z_]+): (".*")', line)):
            groups[-1]['labels'][m.group(1)] = json.loads(m.group(2))
        else:
            raise AssertionError(f'unexpected file_sd line: {line!r}')
    return groups


class Tmp(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.data = Path(self.tmp.name) / 'data'
        self.data.mkdir()

    def tearDown(self):
        self.tmp.cleanup()


class ConfigTest(Tmp):
    def bad(self, code, **overrides):
        with self.assertRaises(ToolError) as ctx:
            make_config(self.data, **overrides)
        self.assertEqual(ctx.exception.code, code, str(ctx.exception))

    def test_defaults_and_derived(self):
        cfg = make_config(self.data)
        self.assertEqual((cfg['vehicles'], cfg['groupSize'], cfg['agentMemoryLimit'], cfg['agentMemoryLimitBytes']),
                         (3, 200, '64m', 64 * 1024 ** 2))
        # QA-916: default generator is the Rust build in data/ohtsim-rs; python keeps the old home
        self.assertEqual((cfg['generator'], cfg['ohtsimHome'], cfg['agentMaxChunksUp']),
                         ('rust', (self.data / 'ohtsim-rs').as_posix(), 0))
        py = make_config(self.data, generator='python')
        self.assertEqual((py['generator'], py['ohtsimHome']), ('python', (self.data / 'oht-log-simulator').as_posix()))
        self.assertEqual(make_config(self.data, agentMaxChunksUp=512)['agentMaxChunksUp'], 512)
        self.bad('INVALID_CONFIG', generator='go')
        self.bad('INVALID_CONFIG', agentMaxChunksUp=-1)
        self.assertEqual(device_ids('OHT', 3), ['OHT-0001', 'OHT-0002', 'OHT-0003'])
        self.assertEqual(device_ids('OHT', 2000)[-1], 'OHT-2000')

    def test_sizes(self):
        self.assertEqual(parse_size('512m', 'x'), 512 * 1024 ** 2)
        self.assertEqual(parse_size('2g', 'x'), 2 * 1024 ** 3)
        self.assertEqual(parse_size('20GiB', 'x'), 20 * 1024 ** 3)
        self.assertEqual(parse_size(1048576, 'x'), 1048576)
        with self.assertRaises(ToolError):
            parse_size('lots', 'x')

    def test_vehicle_range_and_names(self):
        self.bad('INVALID_CONFIG', vehicles=0)
        self.bad('INVALID_CONFIG', vehicles=2001)
        self.bad('INVALID_CONFIG', vehicles='3')
        self.bad('INVALID_CONFIG', namespace='Bad_NS')
        self.bad('INVALID_CONFIG', namespace='a' * 30)
        self.bad('INVALID_CONFIG', devicePrefix='../x')
        self.bad('INVALID_CONFIG', devicePrefix='OHT.1')
        self.bad('INVALID_CONFIG', groupSize=201)
        self.bad('INVALID_CONFIG', startBatchSize=0)
        self.bad('INVALID_CONFIG', unknownKey=1)
        self.bad('INVALID_CONFIG', schemaVersion=2)

    def test_required_budget_fields(self):
        base = make_config(self.data)
        for key in ('agentMemoryLimit', 'diskFreeFloor', 'durationSec', 'drainTimeoutSec'):
            raw = {'schemaVersion': 1, 'namespace': 'x1', 'vehicles': 1, 'targetHost': '10.0.0.5', 'targetPort': 18100,
                   'localDataRoot': str(self.data), 'repoRoot': base['repoRoot'], 'agentMemoryLimit': '64m',
                   'diskFreeFloor': '1g', 'durationSec': 60, 'drainTimeoutSec': 60}
            del raw[key]
            with self.assertRaises(ToolError, msg=key):
                normalize(raw)
        self.bad('INVALID_CONFIG', agentMemoryLimit='8m')

    def test_target_rules(self):
        for host in ('127.0.0.1', '0.0.0.0', 'localhost', 'lb', 'host.docker.internal', '224.0.0.1',
                     '255.255.255.255', '169.254.1.1', '::1'):
            with self.subTest(host=host):
                self.bad('INVALID_TARGET', targetHost=host)
                self.bad('INVALID_TARGET', targetHost=host, targetNetworkConfirmed='lab')   # never confirmable
        self.assertEqual(make_config(self.data, targetHost=' 10.1.2.3 ')['targetHost'], '10.1.2.3')
        # a real NIC address outside RFC 1918 (campus Wi-Fi 70.12.x.x) needs the operator's confirmation note
        self.bad('INVALID_TARGET', targetHost='70.12.247.158')
        self.bad('INVALID_CONFIG', targetHost='70.12.247.158', targetNetworkConfirmed='   ')
        cfg = make_config(self.data, targetHost='70.12.247.158', targetNetworkConfirmed='wifi test lab 70.12/16, KSR')
        self.assertEqual((cfg['targetHost'], cfg['targetNetworkConfirmed']), ('70.12.247.158', 'wifi test lab 70.12/16, KSR'))
        cfg = make_config(self.data, role='b', targetHost='70.12.247.158', targetNetworkConfirmed='lab',
                          serverB={'bindIp': '70.12.247.158'})
        self.assertEqual(cfg['serverB']['bindIp'], '70.12.247.158')
        self.bad('INVALID_TARGET', role='b', serverB={'bindIp': '70.12.247.158'})
        # local mode: explicit, and still no loopback
        self.assertEqual(make_config(self.data, targetMode='local', targetHost='host.docker.internal')['targetHost'],
                         'host.docker.internal')
        self.bad('INVALID_TARGET', targetMode='local', targetHost='127.0.0.1')
        self.bad('INVALID_CONFIG', targetPort=0)

    def test_data_root_and_repo(self):
        self.bad('INVALID_CONFIG', localDataRoot=str(self.data.parent))        # not named data
        self.bad('INVALID_CONFIG', localDataRoot='data')                      # relative
        self.bad('INVALID_CONFIG', repoRoot=str(self.data))                   # markers missing
        self.bad('INVALID_CONFIG', ohtsimHome=str(Path(self.tmp.name) / 'elsewhere'))

    def test_server_b(self):
        self.bad('INVALID_CONFIG', role='b')                                   # bindIp required
        self.bad('INVALID_TARGET', role='b', serverB={'bindIp': '127.0.0.1'})
        self.bad('INVALID_CONFIG', role='a', serverB={'bindIp': '10.0.0.2'})   # serverB without role b
        self.bad('INVALID_CONFIG', role='b', serverB={'bindIp': '10.0.0.2', 'kafkaHostPort': 18100})  # port clash
        cfg = make_config(self.data, role='both', serverB={'bindIp': '192.168.50.21'})
        self.assertEqual(cfg['serverB']['lbPort'], 18100)
        self.assertEqual(cfg['serverB']['kafkaHostPort'], 19392)


class PrepareTest(Tmp):
    def prepare(self, **overrides):
        return prepare(make_config(self.data, **overrides), now='2026-10-27T00:00:00Z')

    def test_layout_and_manifest(self):
        m = self.prepare(role='both', serverB={'bindIp': '192.168.50.21'})
        root = self.data / 'scratch' / 'QA-915' / 'ut-ns'
        self.assertEqual(m.root, root.resolve())
        for sub in ('compose/agents-g01.yml', 'compose/simulator.yml', 'server-b/server-b.env', 'manifest.json',
                    'compose/obs.yml', *(f'obs/targets/{job}.yml' for job in OBS_JOBS)):
            self.assertTrue((root / sub).is_file(), sub)
        for sub in ('runs', 'state/sim', 'state/agents', 'records', 'server-b/scratch'):
            self.assertTrue((root / sub).is_dir(), sub)
        self.assertEqual(sorted(p.name for p in (root / 'runs').iterdir()), [])  # runner creates run dirs
        reloaded = Manifest.load(root / 'manifest.json')
        self.assertEqual(reloaded.devices, ['TST-0001', 'TST-0002', 'TST-0003'])
        self.assertEqual(reloaded.server_b['project'], 'qa915-b-ut-ns')
        self.assertEqual(reloaded.server_b['expectedVolume'], 'qa915-b-ut-ns_clickhouse-data')
        self.assertEqual(reloaded.server_b['expectedKafkaVolume'], 'qa915-b-ut-ns_kafka-data')   # BUF-306
        self.assertEqual(reloaded.server_b['expectedLbImage'], 'qa915-b-ut-ns-lb')
        self.assertEqual(reloaded.simulator['project'], 'qa915-a-ut-ns-sim')

    def test_agent_compose_contract(self):
        m = self.prepare()
        text = (m.root / 'compose/agents-g01.yml').read_text(encoding='utf-8')
        self.assertIn('name: "qa915-a-ut-ns-g01"', text)
        self.assertEqual(text.count('image: "fluent/fluent-bit:5.2.0"'), 3)
        self.assertEqual(text.count('restart: "no"'), 3)
        self.assertEqual(text.count('mem_limit: "64m"'), 3)
        self.assertEqual(text.count('OHT_INGEST_HOST: "192.168.50.20"'), 3)
        self.assertEqual(text.count('OHT_INGEST_PORT: "18100"'), 3)
        self.assertEqual(text.count('target: "/logs"'), 3)
        self.assertEqual(text.count('read_only: true'), 6)     # /logs and fluent-bit.conf per agent
        self.assertNotIn('ports:', text)                        # no host metrics ports for agents
        self.assertNotIn('depends_on', text)
        for svc in ('lb', 'ingest', 'kafka', 'clickhouse', 'store', 'api'):
            self.assertNotIn(f'\n  {svc}:', text)              # no server services on PC A
        for dev in ('TST-0001', 'TST-0002', 'TST-0003'):
            self.assertIn(f'OHT_DEVICE_ID: "{dev}"', text)
            self.assertIn(f'state/agents/{dev}/db"', text)
            self.assertIn(f'state/agents/{dev}/buffer"', text)
        self.assertIn((REPO_ROOT / 'agent/fluent-bit/fluent-bit.conf').as_posix(), text)

    def test_simulator_compose_contract(self):
        m = self.prepare()
        text = (m.root / 'compose/simulator.yml').read_text(encoding='utf-8')
        self.assertIn('"127.0.0.1:18190:8090"', text)
        self.assertIn('OHT_SIM_MAX_VEHICLES: "3"', text)
        self.assertIn('OHT_SIM_DEVICE_PREFIX: "TST"', text)
        self.assertIn('OHT_SIM_BIN: "/opt/ohtsim/bin/ohtsim-linux"', text)      # rust (default)
        self.assertIn((self.data / 'ohtsim-rs').as_posix(), text)
        self.assertIn((REPO_ROOT / 'bench/sim/runner.py').as_posix(), text)
        self.assertIn('restart: "no"', text)
        self.assertNotIn('depends_on', text)
        py = (self.prepare(namespace='ut-py', generator='python').root / 'compose/simulator.yml').read_text(encoding='utf-8')
        self.assertNotIn('OHT_SIM_BIN', py)
        self.assertIn('OHT_SIM_PYZ: "/opt/ohtsim/ohtsim.pyz"', py)

    def test_agent_max_chunks_up_reaches_bundled_service(self):
        m = self.prepare(devicesPerAgent=3, agentMaxChunksUp=512)
        conf = next((m.root / 'compose/agent-conf').glob('*.conf')).read_text(encoding='utf-8')
        service = conf.split('[INPUT]')[0]
        self.assertIn('storage.max_chunks_up', service)
        self.assertRegex(service, r'storage\.max_chunks_up\s+512')
        m0 = self.prepare(namespace='ut-ns0', devicesPerAgent=3)
        auto = next((m0.root / 'compose/agent-conf').glob('*.conf')).read_text(encoding='utf-8')
        self.assertRegex(auto, r'storage\.max_chunks_up\s+12')     # 0 = automatic value (3 devices x 4, 5th phase)
        self.assertEqual(auto.count('storage.max_chunks_up'), 1)

    def test_server_b_env_contract(self):
        m = self.prepare(role='b', serverB={'bindIp': '192.168.50.21'})
        env = (m.root / 'server-b/server-b.env').read_text(encoding='utf-8')
        self.assertIn('OHT_LB_BIND_IP=192.168.50.21\n', env)
        self.assertIn('OHT_LB_PORT=18100\n', env)
        self.assertIn('OHT_LB_PULL_POLICY=never\n', env)
        self.assertIn(f'SRV208_SCRATCH={(m.root / "server-b/scratch").as_posix()}\n', env)
        self.assertNotIn('OHT_LB_CLICKHOUSE_DATA', env)
        self.assertNotIn('OHT_LB_KAFKA_DATA', env)         # BUF-306: Kafka stays in the project named volume
        self.assertEqual(m.groups, [])      # role b: no agents generated
        self.assertIsNone(m.data['simulator'])

    def test_scales_1_3_100_2000(self):
        for n, groups, batch in ((1, 1, 1), (3, 1, 2), (100, 1, 25), (2000, 10, 25)):
            with self.subTest(n=n):
                m = prepare(make_config(self.data, namespace=f'scale-{n}', vehicles=n, startBatchSize=batch))
                self.assertEqual(len(m.devices), n)
                self.assertEqual(len(m.groups), groups)
                self.assertTrue(all(len(g['services']) <= 200 for g in m.groups))
                services = m.services()
                self.assertEqual(len(services), n)
                self.assertEqual(len({s['device'] for s in services}), n)
                self.assertEqual(len({s['db'] for s in services} | {s['buffer'] for s in services}), 2 * n)
                self.assertEqual(len({s['container'] for s in services}), n)
                self.assertEqual(len({g['project'] for g in m.groups}), groups)
                fb = parse_file_sd((m.root / 'obs/targets/fluentbit.yml').read_text(encoding='utf-8'))
                self.assertEqual(len(fb), n)
                self.assertEqual(len({t for e in fb for t in e['targets']}), n)
                self.assertEqual(sorted(e['labels']['device'] for e in fb), m.devices)
                self.assertEqual(len(m.obs['networks']), groups + 1)
                Manifest.load(m.path)   # validates hashes and path ownership
        self.assertEqual(m.devices[-1], 'TST-2000')
        self.assertEqual(m.groups[-1]['id'], 'g10')

    def test_refuses_overwrite_and_duplicate_namespace(self):
        self.prepare()
        with self.assertRaises(ToolError) as ctx:
            self.prepare()
        self.assertEqual(ctx.exception.code, 'NAMESPACE_EXISTS')

    def test_manifest_tamper_and_move_detection(self):
        m = self.prepare()
        compose = m.root / 'compose/agents-g01.yml'
        compose.write_text(compose.read_text(encoding='utf-8').replace('192.168.50.20', '192.168.50.99'),
                           encoding='utf-8')
        with self.assertRaises(ToolError) as ctx:
            Manifest.load(m.path)
        self.assertEqual(ctx.exception.code, 'MANIFEST_TAMPERED')
        moved = Path(self.tmp.name) / 'copy'
        moved.mkdir()
        (moved / 'manifest.json').write_text(m.path.read_text(encoding='utf-8'), encoding='utf-8')
        with self.assertRaises(ToolError) as ctx:
            Manifest.load(moved / 'manifest.json')
        self.assertEqual(ctx.exception.code, 'MANIFEST_PATH')
        renamed = m.root / 'other.json'
        renamed.write_text(m.path.read_text(encoding='utf-8'), encoding='utf-8')
        with self.assertRaises(ToolError):
            Manifest.load(renamed)

    def test_manifest_rejects_escaping_paths(self):
        m = self.prepare()
        data = json.loads(m.path.read_text(encoding='utf-8'))
        data['paths']['runs'] = '../../other'
        m.path.write_text(json.dumps(data), encoding='utf-8')
        with self.assertRaises(ToolError) as ctx:
            Manifest.load(m.path)
        self.assertIn(ctx.exception.code, ('MANIFEST_PATH', 'MANIFEST_TAMPERED'))

    def edited(self, m, mutate):
        data = json.loads(m.path.read_text(encoding='utf-8'))
        mutate(data)
        m.path.write_text(json.dumps(data), encoding='utf-8')
        with self.assertRaises(ToolError) as ctx:
            Manifest.load(m.path)
        return ctx.exception.code

    def test_manifest_field_edits_are_refused_even_with_valid_hashes(self):
        # Every file hash still matches; only the structural fields change. Docker must never see these names.
        m = self.prepare(role='both', serverB={'bindIp': '192.168.50.21'})
        cases = {
            'group project': lambda d: d['groups'][0].__setitem__('project', 'unrelated-live-project'),
            'group id': lambda d: d['groups'][0].__setitem__('id', 'g99'),
            'service name': lambda d: d['groups'][0]['services'][0].__setitem__('service', 'lb'),
            'container': lambda d: d['groups'][0]['services'][1].__setitem__('container', 'oht-lb-agent-1'),
            'device': lambda d: d['groups'][0]['services'][2].__setitem__('device', 'OHT-0001'),
            'db path': lambda d: d['groups'][0]['services'][0].__setitem__('db', 'state/agents/TST-0002/db'),
            'extra service': lambda d: d['groups'][0]['services'].append(dict(d['groups'][0]['services'][0], device='TST-0004')),
            'devices list': lambda d: d['devices'].append('TST-0004'),
            'paths': lambda d: d['paths'].__setitem__('runs', 'state'),
            'sim project': lambda d: d['simulator'].__setitem__('project', 'oht-lb'),
            'sim container': lambda d: d['simulator'].__setitem__('container', 'oht-lb-backend-1'),
            'b project': lambda d: d['serverB'].__setitem__('project', 'oht-lb-scale'),
            'b services': lambda d: d['serverB'].__setitem__('services', ['agent']),
            'b volume': lambda d: d['serverB'].__setitem__('expectedVolume', 'oht-lb-scale_clickhouse-data'),
            'b kafka volume': lambda d: d['serverB'].__setitem__('expectedKafkaVolume', 'oht-lb-scale_kafka-data'),
            'b forbidden env': lambda d: d['serverB'].__setitem__('forbiddenEnv', ['OHT_LB_CLICKHOUSE_DATA']),
            'b compose': lambda d: d['serverB'].__setitem__('composeFile', '/tmp/other.yml'),
            'b env file': lambda d: d['serverB'].__setitem__('envFile', 'compose/simulator.yml'),
            'obs project': lambda d: d['obs'].__setitem__('project', 'oht-obs-agent'),
            'obs networks': lambda d: d['obs']['networks'].append('oht-lb_default'),
            'obs targets dir': lambda d: d['obs'].__setitem__('targetsDir', 'state'),
            'obs target file': lambda d: d['obs']['targets'][0].__setitem__('file', 'compose/simulator.yml'),
            'obs removed': lambda d: d.__setitem__('obs', None),
            'config vehicles': lambda d: d['config'].__setitem__('vehicles', 4),
            'config groupSize': lambda d: d['config'].__setitem__('groupSize', 1),
            'config role': lambda d: d['config'].__setitem__('role', 'a'),
            'config namespace': lambda d: d['config'].__setitem__('namespace', 'other-ns'),
            'namespace field': lambda d: d.__setitem__('namespace', 'other-ns'),
            'root field': lambda d: d.__setitem__('root', str(Path(self.tmp.name))),
        }
        for name, mutate in cases.items():
            with self.subTest(case=name):
                code = self.edited(m, mutate)
                self.assertIn(code, ('MANIFEST_TAMPERED', 'MANIFEST_PATH', 'MANIFEST_INVALID'), name)
            m.write()                                   # restore the genuine manifest for the next case
        Manifest.load(m.path)

    def test_server_b_namespace_from_before_buf306_is_outdated(self):
        # Prepared when PC B Kafka data was a scratch bind mount: resuming it would start Kafka on an empty volume.
        m = self.prepare(role='both', serverB={'bindIp': '192.168.50.21'})
        code = self.edited(m, lambda d: (d['serverB'].pop('expectedKafkaVolume'),
                                         d['serverB'].__setitem__('forbiddenEnv', ['OHT_LB_CLICKHOUSE_DATA'])))
        self.assertEqual(code, 'MANIFEST_OUTDATED')
        m.write()
        a_only = self.prepare(role='a', namespace='ut-ns-a')       # PC A namespaces have no serverB: unaffected
        Manifest.load(a_only.path)

    def test_link_escape_is_resolved(self):
        m = self.prepare()
        outside = Path(self.tmp.name) / 'outside'
        outside.mkdir()
        runs = m.root / 'runs'
        runs.rmdir()
        try:
            if os.name == 'nt':
                import _winapi
                _winapi.CreateJunction(str(outside), str(runs))
            else:
                os.symlink(outside, runs, target_is_directory=True)
        except OSError as e:
            self.skipTest(f'cannot create link: {e}')
        with self.assertRaises(ToolError) as ctx:        # layout/hashes still fine, but load refuses the escape
            Manifest.load(m.path)
        self.assertEqual(ctx.exception.code, 'MANIFEST_PATH')

    def _link(self, target: Path, link: Path) -> None:
        try:
            if os.name == 'nt':
                import _winapi
                _winapi.CreateJunction(str(target), str(link))
            else:
                os.symlink(target, link, target_is_directory=True)
        except OSError as e:
            self.skipTest(f'cannot create link: {e}')

    def test_agent_db_link_escape_refused_at_load(self):
        # Regression (Codex verification 2026-10-27): a junction at state/agents/<device>/db pointing outside
        # the namespace was accepted by Manifest.load because service db/buffer paths were only compared as
        # strings. The directory does not exist after prepare, so create the parent first like Docker would.
        m = self.prepare()
        outside = Path(self.tmp.name) / 'outside-db'
        outside.mkdir()
        db_rel = m.services()[0]['db']
        db = m.root / db_rel
        db.parent.mkdir(parents=True, exist_ok=True)
        self._link(outside, db)
        with self.assertRaises(ToolError) as ctx:
            Manifest.load(m.path)
        self.assertEqual(ctx.exception.code, 'MANIFEST_PATH')
        self.assertIn(db_rel, str(ctx.exception))
        # a link that stays inside the namespace is not an escape
        db.rmdir() if not db.is_symlink() else db.unlink()
        inside = m.root / 'state' / 'elsewhere'
        inside.mkdir(parents=True)
        self._link(inside, db)
        Manifest.load(m.path)

    # OPS-806 관측 compose · 대상 파일

    def test_obs_targets_contract(self):
        m = self.prepare(vehicles=5, groupSize=2)                   # g1 g2 g3
        fb = parse_file_sd((m.root / 'obs/targets/fluentbit.yml').read_text(encoding='utf-8'))
        expected = [{'targets': [f'{s["service"]}:2020'], 'labels': {'device': s['device'], 'group': s['group']}}
                    for s in m.services()]
        self.assertEqual(fb, expected)
        self.assertEqual(fb[0], {'targets': ['agent-0001:2020'], 'labels': {'device': 'TST-0001', 'group': 'g01'}})
        self.assertEqual(fb[-1], {'targets': ['agent-0005:2020'], 'labels': {'device': 'TST-0005', 'group': 'g03'}})
        self.assertEqual(len({e['targets'][0] for e in fb}), 5)
        self.assertEqual(parse_file_sd((m.root / 'obs/targets/runner.yml').read_text(encoding='utf-8')),
                         [{'targets': ['runner-exporter:9187'], 'labels': {}}])
        for job in ('oht-backend', 'lb', 'clickhouse', 'kafka'):
            self.assertEqual((m.root / f'obs/targets/{job}.yml').read_text(encoding='utf-8'), '[]\n', job)
        self.assertEqual([t['job'] for t in m.obs['targets']], list(OBS_JOBS))
        self.assertTrue(all(isinstance(t['sha256'], str) for t in m.obs['targets']))

    def test_obs_compose_contract(self):
        m = self.prepare(vehicles=5, groupSize=2)
        self.assertEqual(m.obs['project'], 'qa915-a-ut-ns-obs')
        self.assertEqual(m.obs['networks'], ['qa915-a-ut-ns-g01_default', 'qa915-a-ut-ns-g02_default',
                                             'qa915-a-ut-ns-g03_default', 'qa915-a-ut-ns-sim_default'])
        text = (m.root / 'compose/obs.yml').read_text(encoding='utf-8')
        self.assertTrue(text.startswith('name: "qa915-a-ut-ns-obs"\n'))
        # obs-agent: 기본 네트워크 + 모든 그룹 + simulator. runner-exporter: 기본 + simulator
        self.assertIn('    networks:\n      - "default"\n      - "agents-g01"\n      - "agents-g02"\n'
                      '      - "agents-g03"\n      - "sim"\n', text)
        self.assertIn('    networks:\n      - "default"\n      - "sim"\n', text)
        for gid in ('g01', 'g02', 'g03'):
            self.assertIn(f'  agents-{gid}:\n    external: true\n    name: "qa915-a-ut-ns-{gid}_default"\n', text)
        self.assertIn('  sim:\n    external: true\n    name: "qa915-a-ut-ns-sim_default"\n', text)
        self.assertEqual(text.count('restart: "no"'), 5)
        self.assertEqual(text.count('pull_policy: "never"'), 2)
        self.assertEqual(text.count('oht.qa915.namespace: "ut-ns"'), 5)
        # QA-916: 자원 수집 3종은 resources profile 일 때만 뜬다(OHT_OBS_RESOURCES=on 과 함께)
        self.assertEqual(text.count('      - "resources"\n'), 3)
        for svc in ('cadvisor', 'node-exporter', 'container-info'):
            self.assertIn(f'  {svc}:\n', text)
        self.assertIn(f'source: "{(REPO_ROOT / "infra/observability/exporters/container_info.py").as_posix()}"', text)
        self.assertNotIn('ports:', text)                                    # 호스트 포트 없음
        for env in ('OHT_OBS_REMOTE_URL: "${OHT_OBS_REMOTE_URL:?', 'OHT_OBS_HOST_LABEL: "${OHT_OBS_HOST_LABEL:?',
                    'OHT_OBS_AGENT_USER: "${OHT_OBS_AGENT_USER:-agent}"', '${OHT_OBS_SECRETS_DIR:-'):
            self.assertIn(env, text)
        self.assertIn(f'source: "{(REPO_ROOT / "infra/observability/prometheus/agent.yml").as_posix()}"', text)
        self.assertIn(f'source: "{(m.root / "obs/targets").as_posix()}"\n        target: "/etc/prometheus/targets"\n'
                      '        read_only: true', text)
        self.assertIn('/infra/observability/prometheus/targets-resources/${OHT_OBS_RESOURCES:-off}"\n'
                      '        target: "/etc/prometheus/targets-resources"\n        read_only: true', text)
        self.assertIn(f'source: "{(REPO_ROOT / "bench/obs/runner_exporter.py").as_posix()}"\n'
                      '        target: "/app/runner_exporter.py"\n        read_only: true', text)
        self.assertIn('- "http://simulator:8090"\n      - "--port"\n      - "9187"', text)
        self.assertIn('exec /bin/prometheus --agent', text)
        self.assertIn('$$OHT_OBS_REMOTE_URL', text)                         # Compose 보간을 피한 셸 변수

    def test_obs_files_tamper_refused(self):
        for rel in ('compose/obs.yml', 'obs/targets/fluentbit.yml', 'obs/targets/kafka.yml'):
            with self.subTest(rel=rel):
                m = self.prepare(namespace='tamper-' + rel.split('/')[-1].split('.')[0])
                path = m.root / rel
                path.write_text(path.read_text(encoding='utf-8') + '- targets: ["10.0.0.9:2020"]\n', encoding='utf-8')
                with self.assertRaises(ToolError) as ctx:
                    Manifest.load(m.path)
                self.assertEqual(ctx.exception.code, 'MANIFEST_TAMPERED')
                path.unlink()
                with self.assertRaises(ToolError) as ctx:
                    Manifest.load(m.path)
                self.assertEqual(ctx.exception.code, 'MANIFEST_TAMPERED')

    def test_obs_targets_link_escape_refused(self):
        m = self.prepare()
        outside = Path(self.tmp.name) / 'outside-obs'
        outside.mkdir()
        targets = m.root / 'obs/targets'
        for f in targets.iterdir():
            (outside / f.name).write_bytes(f.read_bytes())               # 같은 내용이라 hash 는 맞는다
            f.unlink()
        targets.rmdir()
        self._link(outside, targets)
        with self.assertRaises(ToolError) as ctx:
            Manifest.load(m.path)
        self.assertEqual(ctx.exception.code, 'MANIFEST_PATH')

    def test_obs_absent_for_role_b(self):
        m = self.prepare(role='b', serverB={'bindIp': '192.168.50.21'})
        self.assertIsNone(m.data['obs'])
        self.assertEqual(m.obs, {})
        self.assertFalse((m.root / 'compose/obs.yml').exists())
        self.assertFalse((m.root / 'obs').exists())
        both = self.prepare(namespace='both-ns', role='both', serverB={'bindIp': '192.168.50.21'})
        self.assertEqual(both.obs['project'], 'qa915-a-both-ns-obs')

    def test_unknown_device_filter(self):
        m = self.prepare()
        with self.assertRaises(ToolError) as ctx:
            m.services(['TST-0009'])
        self.assertEqual(ctx.exception.code, 'UNKNOWN_DEVICE')
        self.assertEqual([s['device'] for s in m.services(['TST-0002'])], ['TST-0002'])


class YamlTest(unittest.TestCase):
    def test_quoting_and_structure(self):
        text = yamlout.dumps({'name': 'p', 'services': {'a-1': {'restart': 'no', 'mem_limit': '64m', 'n': 3,
                                                                  'flag': True, 'none': None, 'empty': {},
                                                                  'list': ['x', {'k': 'v', 'k2': 2}],
                                                                  'weird key': 'v'}}})
        self.assertEqual(text, '\n'.join([
            'name: "p"', 'services:', '  a-1:', '    restart: "no"', '    mem_limit: "64m"', '    n: 3',
            '    flag: true', '    none: null', '    empty: {}', '    list:', '      - "x"', '      - k: "v"',
            '        k2: 2', '    "weird key": "v"', '']))
        self.assertEqual(json.loads(yamlout.dumps({'s': 'a"b\\c\n'}).split(': ', 1)[1]), 'a"b\\c\n')


if __name__ == '__main__':
    unittest.main()
