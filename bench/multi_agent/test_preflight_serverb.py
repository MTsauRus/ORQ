"""AC2 · AC5 · AC11: remote probe semantics, Docker subnet conflict, PC B rendering contract and env hygiene."""
from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import tempfile
import threading
import unittest

from bench.multi_agent import preflight, server_b
from bench.multi_agent._fakes import FakeDockerBackend, make_config
from bench.multi_agent.dockerctl import Docker
from bench.multi_agent.errors import ToolError
from bench.multi_agent.prepare import prepare


class FakeLB:
    """healthz + /api/v1/logs behaving like nginx → Spring (mode switches the ingest answer)."""

    def __init__(self):
        self.mode = 'ingest'
        self.bodies = []
        self.probe_headers = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def reply(self, status, payload, ctype='application/json'):
                data = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
                self.send_response(status)
                self.send_header('Content-Type', ctype)
                self.send_header('Content-Length', str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def do_GET(self):
                if self.path == '/healthz':
                    return self.reply(200, b'ok\n', 'text/plain')
                self.reply(404, {'error': 'not_found', 'source': 'lb'})

            def do_POST(self):
                length = int(self.headers.get('Content-Length') or 0)
                outer.bodies.append(self.rfile.read(length))
                outer.probe_headers.append(self.headers.get('X-OHT-Probe'))
                if self.path != '/api/v1/logs':
                    return self.reply(404, {'error': 'not_found', 'source': 'lb'})
                if outer.mode == 'ingest':
                    return self.reply(400, {'error': 'EMPTY_BODY', 'message': 'request has no envelope lines'})
                if outer.mode == 'down':
                    return self.reply(502, {'error': 'bad_gateway', 'source': 'lb'})
                return self.reply(200, {'accepted': 1})

        self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.port = self.server.server_port

    def close(self):
        self.server.shutdown()
        self.server.server_close()


class ProbeTest(unittest.TestCase):
    def setUp(self):
        self.lb = FakeLB()

    def tearDown(self):
        self.lb.close()

    def test_probe_distinguishes_ingest_from_lb_only(self):
        r = preflight.probe_remote('127.0.0.1', self.lb.port)
        self.assertEqual((r['lbAlive'], r['ingestReached'], r['verdict']), (True, True, 'INGEST_REACHED'))
        self.assertEqual(self.lb.bodies, [b'\n'])                   # one LF, nothing stored anywhere
        self.assertEqual(self.lb.probe_headers, ['preflight'])      # LB metrics keep it out of the ingest route
        self.lb.mode = 'down'
        r = preflight.probe_remote('127.0.0.1', self.lb.port)
        self.assertEqual((r['lbAlive'], r['ingestReached'], r['verdict'], r['probeStatus']), (True, False, 'LB_UP_INGEST_DOWN', 502))
        self.lb.mode = 'accept'
        r = preflight.probe_remote('127.0.0.1', self.lb.port)
        self.assertEqual(r['verdict'], 'UNEXPECTED_RESPONSE')      # a 200 for an empty body is not our ingest
        r = preflight.probe_remote('127.0.0.1', 1)
        self.assertEqual((r['lbAlive'], r['verdict']), (False, 'UNREACHABLE'))

    def test_check_helper_survives_name_and_ok_details(self):
        # regression: check('x', True, name=…) used to raise TypeError and abort server-b preflight
        c = preflight.check('clickhouse_volume_name', False, name='vol', ok='x', expected='y')
        self.assertEqual((c['name'], c['ok'], c['detailName'], c['detailOk'], c['expected']),
                         ('clickhouse_volume_name', False, 'vol', 'x', 'y'))

    def test_docker_subnet_conflict(self):
        nets = [{'name': 'bridge', 'subnets': ['172.17.0.0/16']}, {'name': 'x', 'subnets': ['192.168.50.0/24']}]
        self.assertEqual(preflight.target_in_docker_subnet('192.168.50.20', nets), ['x 192.168.50.0/24'])
        self.assertEqual(preflight.target_in_docker_subnet('10.0.0.5', nets), [])


class PreflightATest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.data = Path(self.tmp.name) / 'data'
        self.data.mkdir()
        (self.data / 'oht-log-simulator').mkdir()
        (self.data / 'oht-log-simulator' / 'ohtsim.pyz').write_bytes(b'fake generator placeholder, never executed')
        (self.data / 'ohtsim-rs' / 'bin').mkdir(parents=True)
        (self.data / 'ohtsim-rs' / 'bin' / 'ohtsim-linux').write_bytes(b'fake rust generator placeholder, never executed')
        self.lb = FakeLB()
        self.backend = FakeDockerBackend(images={'fluent/fluent-bit:5.2.0', 'python:3.12-slim'})
        self.backend.networks = [{'name': 'bridge', 'subnets': ['172.17.0.0/16']}]
        self.docker = Docker(run=self.backend.run)

    def tearDown(self):
        self.lb.close()
        self.tmp.cleanup()

    def http(self, method, url, body=None, headers=None, timeout=10):
        from bench.multi_agent import httpx
        return httpx.request(method, url.replace('192.168.50.20:18100', f'127.0.0.1:{self.lb.port}'), body, headers, timeout)

    def names(self, report, ok):
        return sorted(c['name'] for c in report['checks'] if c['ok'] is ok)

    def test_all_green_then_specific_failures(self):
        m = prepare(make_config(self.data))
        report = preflight.preflight_a(m, self.docker, http=self.http)
        self.assertEqual(self.names(report, False), [], report)
        self.assertTrue(report['ok'])
        self.assertEqual(report['scope'], 'TWO_PC')
        self.assertIn('vm_memory_now', self.names(report, True))
        self.backend.images.discard('fluent/fluent-bit:5.2.0')
        (self.data / 'ohtsim-rs' / 'bin' / 'ohtsim-linux').unlink()       # default generator is rust
        (m.runs_root / 'run-stale').mkdir()
        self.lb.mode = 'down'
        report = preflight.preflight_a(m, self.docker, http=self.http)
        self.assertEqual(self.names(report, False), ['generator_present', 'image_agentImage', 'remote_ingest_reached',
                                                     'runs_root_consistent'])
        self.assertFalse(report['ok'])
        self.assertEqual(len(self.lb.bodies), 2)

    def test_local_mode_is_marked(self):
        m = prepare(make_config(self.data, targetMode='local', targetHost='host.docker.internal'))
        report = preflight.preflight_a(m, self.docker, http=self.http, probe_vm=False)
        self.assertEqual(report['scope'], 'LOCAL_FUNCTIONAL_ONLY')


def rendered_b(project, bind_ip='192.168.50.21', scratch='/x/server-b/scratch', with_agent=False, kafka_bind=False):
    """`docker compose config --format json` of compose.lb.scale.yml as rendered for PC B.

    kafka_bind=True renders the pre-BUF-306 layout (or an OHT_LB_KAFKA_DATA override): Kafka data on a scratch bind
    mount, and Compose then drops the unused `kafka-data` entry from the top-level volumes."""
    kafka_data = ({'type': 'bind', 'source': f'{scratch}/state/kafka', 'target': '/var/lib/kafka/data'} if kafka_bind
                  else {'type': 'volume', 'source': 'kafka-data', 'target': '/var/lib/kafka/data'})
    volumes = {'clickhouse-data': {'name': f'{project}_clickhouse-data'}}
    if not kafka_bind:
        volumes['kafka-data'] = {'name': f'{project}_kafka-data'}

    def backend(name):
        return {'image': 'oht-srv208-backend:local', 'pull_policy': 'never', 'volumes': [
            {'type': 'bind', 'source': f'{scratch}/state/store', 'target': '/var/lib/oht-backend'}] if name == 'store' else []}
    services = {
        'lb': {'pull_policy': 'never', 'ports': [{'host_ip': bind_ip, 'published': '18100', 'target': 80}],
               'volumes': [{'type': 'bind', 'source': f'{scratch}/state/lb-cache', 'target': '/var/cache/nginx'}],
               'depends_on': {'ingest-1': {}, 'api': {}}},
        'kafka': {'image': 'apache/kafka:4.3.1', 'pull_policy': 'never',
                  'ports': [{'host_ip': '127.0.0.1', 'published': '19392', 'target': 19092}],
                  'volumes': [kafka_data]},
        'clickhouse': {'image': 'clickhouse/clickhouse-server:26.3.55.2', 'pull_policy': 'never',
                       'ports': [{'host_ip': '127.0.0.1', 'published': '18423', 'target': 8123}],
                       'volumes': [{'type': 'volume', 'source': 'clickhouse-data', 'target': '/var/lib/clickhouse'},
                                   {'type': 'bind', 'source': f'{scratch}/state/clickhouse-log',
                                    'target': '/var/log/clickhouse-server'}]},
        'ingest-1': backend('ingest-1'), 'store': backend('store'), 'api': backend('api'),
    }
    if with_agent:
        services['agent'] = {'image': 'fluent/fluent-bit:5.2.0'}
    return {'name': project, 'services': services, 'volumes': volumes}


class ServerBTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.data = Path(self.tmp.name) / 'data'
        self.data.mkdir()
        self.m = prepare(make_config(self.data, role='b', serverB={'bindIp': '192.168.50.21'}))
        self.b = dict(self.m.server_b, scratchAbs=self.m.rel(self.m.server_b['scratch']).as_posix())
        self.backend = FakeDockerBackend(images={'oht-srv208-backend:local', 'apache/kafka:4.3.1',
                                                 'clickhouse/clickhouse-server:26.3.55.2', 'qa915-b-ut-ns-lb'})
        self.docker = Docker(run=self.backend.run)

    def tearDown(self):
        self.tmp.cleanup()

    def failures(self, checks):
        return sorted(c['name'] for c in checks if not c['ok'])

    def test_rendered_contract(self):
        good = rendered_b('qa915-b-ut-ns', scratch=self.b['scratchAbs'])
        self.assertEqual(self.failures(server_b.check_rendered(good, self.b)), [])
        bad = rendered_b('qa915-b-ut-ns', bind_ip='127.0.0.1', scratch='/elsewhere', with_agent=True)
        bad['volumes']['clickhouse-data']['name'] = 'oht-lb-scale_clickhouse-data'
        bad['volumes']['kafka-data']['name'] = 'oht-lb-scale_kafka-data'
        bad['services']['kafka']['ports'][0]['host_ip'] = '0.0.0.0'
        names = self.failures(server_b.check_rendered(bad, self.b))
        self.assertEqual(names, ['clickhouse_volume_name', 'kafka_loopback_only', 'kafka_volume_name',
                                 'lb_bound_to_lan_ip', 'no_agent_service', 'services_exact',
                                 'state_under_namespace_scratch'])
        self.assertEqual(server_b.expected_images(good, self.b)['lb'], 'qa915-b-ut-ns-lb')

    def test_kafka_data_must_be_the_project_named_volume(self):
        # BUF-306: a Kafka bind mount fails even when it sits inside this namespace's scratch (it used to be required).
        old = rendered_b('qa915-b-ut-ns', scratch=self.b['scratchAbs'], kafka_bind=True)
        self.assertEqual(self.failures(server_b.check_rendered(old, self.b)),
                         ['kafka_data_is_named_volume', 'kafka_volume_name'])
        other = rendered_b('qa915-b-ut-ns', scratch=self.b['scratchAbs'])
        other['services']['kafka']['volumes'][0]['source'] = 'clickhouse-data'      # wrong volume for Kafka
        self.assertEqual(self.failures(server_b.check_rendered(other, self.b)), ['kafka_data_is_named_volume'])

    def test_env_hygiene(self):
        for var in ('OHT_LB_CLICKHOUSE_DATA', 'OHT_LB_KAFKA_DATA'):
            checks = server_b.env_file_checks(self.m, self.b, {var: 'other'})
            self.assertEqual(self.failures(checks), ['process_env_has_no_override'], var)
        self.assertEqual(self.failures(server_b.env_file_checks(self.m, self.b, {})), [])
        env_path = self.m.rel(self.b['envFile'])
        env_path.write_text(env_path.read_text(encoding='utf-8') + 'OHT_LB_KAFKA_DATA=x\n', encoding='utf-8')
        self.assertEqual(self.failures(server_b.env_file_checks(self.m, self.b, {})),
                         ['env_file_has_no_data_override'])
        with self.assertRaises(ToolError) as ctx:          # and the manifest refuses the edited env file anyway
            from bench.multi_agent.manifest import Manifest
            Manifest.load(self.m.path)
        self.assertEqual(ctx.exception.code, 'MANIFEST_TAMPERED')

    def test_compose_invocation_uses_env_file_and_project(self):
        project, files, env_file = server_b.compose_invocation(self.m)
        self.assertEqual(project, 'qa915-b-ut-ns')
        self.assertTrue(files[0].endswith('infra/compose.lb.scale.yml'))
        self.assertTrue(env_file.endswith('server-b/server-b.env'))
        args = self.docker.compose_args(project, files, env_file)
        self.assertEqual(args[:4], ['docker', 'compose', '--env-file', env_file])
        self.assertNotIn('--profile', args)

    def test_preflight_b_images_and_volume_ownership(self):
        self.backend.compose_configs['qa915-b-ut-ns'] = rendered_b('qa915-b-ut-ns', scratch=self.b['scratchAbs'])
        report = server_b.preflight_b(self.m, self.docker, process_env={})
        failing = self.failures(report['checks'])
        # bind_ip_is_local_interface (and the port check behind it) depend on the test host; the rest must pass
        self.assertTrue(set(failing) <= {'bind_ip_is_local_interface', 'lb_port_available'}, failing)
        self.backend.images.discard('qa915-b-ut-ns-lb')
        self.backend.volumes['qa915-b-ut-ns_clickhouse-data'] = {'com.docker.compose.project': 'oht-lb-scale'}
        self.backend.volumes['qa915-b-ut-ns_kafka-data'] = {'com.docker.compose.project': 'oht-lb-scale'}
        report = server_b.preflight_b(self.m, self.docker, process_env={})
        self.assertTrue({'image_lb', 'clickhouse_volume_ownership', 'kafka_volume_ownership'}
                        <= set(self.failures(report['checks'])))
        self.backend.volumes['qa915-b-ut-ns_clickhouse-data'] = {'com.docker.compose.project': 'qa915-b-ut-ns'}
        self.backend.volumes['qa915-b-ut-ns_kafka-data'] = {'com.docker.compose.project': 'qa915-b-ut-ns'}
        report = server_b.preflight_b(self.m, self.docker, process_env={})
        self.assertFalse({'clickhouse_volume_ownership', 'kafka_volume_ownership'} & set(self.failures(report['checks'])))
        self.backend.compose_configs['qa915-b-ut-ns'] = rendered_b('qa915-b-ut-ns', scratch=self.b['scratchAbs'],
                                                                   kafka_bind=True)
        report = server_b.preflight_b(self.m, self.docker, process_env={})       # pre-BUF-306 rendering is refused
        self.assertTrue({'kafka_data_is_named_volume', 'kafka_volume_name'} <= set(self.failures(report['checks'])))
        self.assertFalse(report['ok'])

    def test_up_refuses_when_preflight_fails_and_stop_is_scoped(self):
        self.backend.compose_configs['qa915-b-ut-ns'] = rendered_b('qa915-b-ut-ns', scratch=self.b['scratchAbs'])
        self.backend.images.discard('oht-srv208-backend:local')
        with self.assertRaises(ToolError) as ctx:
            server_b.up(self.m, self.docker)
        self.assertEqual(ctx.exception.code, 'PREFLIGHT_FAILED')
        self.assertFalse(any('up' in c for c in self.backend.calls if c[:2] == ['docker', 'compose']))
        with self.assertRaises(ToolError):
            server_b.stop(self.m, self.docker, ['agent'])
        rec = server_b.stop(self.m, self.docker, ['ingest-1'])        # AC10: pause only ingest
        self.assertEqual(rec['stopped'], ['ingest-1'])
        call = self.backend.calls[-1]
        self.assertEqual(call[call.index('-p') + 1], 'qa915-b-ut-ns')
        self.assertEqual(call[-2:], ['stop', 'ingest-1'])


if __name__ == '__main__':
    unittest.main()
