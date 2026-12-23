"""check_links 단위 검사 — 합성 입력과 가짜 환경만. Docker · 네트워크 불필요."""
from __future__ import annotations

import io
import json
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import check_links as cl  # noqa: E402

BROKER_OUT = """192.168.0.12:19692 (id: 1 rack: null isFenced: false) -> (
\tProduce(0): 0 to 12 [usable: 12],
\tFetch(1): 4 to 17 [usable: 17]
)
"""
WRONG_ADV_OUT = "127.0.0.1:19692 (id: 1 rack: null isFenced: false) -> (\n\tProduce(0): 0 to 12 [usable: 12]\n)\n"


class FakeEnv(cl.Env):
    def __init__(self, *, tcp_ok=True, broker_out=BROKER_OUT, broker_code=0, running=('kafka', 'clickhouse'),
                 http_map=None, local=('192.168.0.11', '192.168.0.12', '192.168.0.13')):
        super().__init__(timeout=1)
        self.tcp_ok, self.broker_out, self.broker_code, self.running = tcp_ok, broker_out, broker_code, set(running)
        self.http_map = http_map or {}
        self.local = set(local)
        self.calls = []

    def tcp(self, host, port):
        self.calls.append(('tcp', host, port))
        return (True, 'connected') if self.tcp_ok else (False, 'ConnectionRefusedError')

    def http(self, method, url, body=None, headers=None):
        self.calls.append(('http', method, url))
        return self.http_map.get((method, url), (None, 'URLError: refused', {}))

    def docker_run(self, args, timeout=None):
        self.calls.append(('docker', *args[:2]))
        if args[0] == 'ps':
            svc = [a for a in args if a.startswith('label=com.docker.compose.service=')][0].split('=')[-1]
            return 0, f'oht-dist-{svc}-1\n' if svc in self.running else ''
        if args[0] == 'run':
            return self.broker_code, self.broker_out
        return 1, 'unexpected'

    def local_address(self, ip):
        return ip in self.local


def write_env(tmp: Path, **kv) -> Path:
    p = tmp / 'x.env'
    p.write_text('# comment\n\n' + ''.join(f'{k}={v}\n' for k, v in kv.items()), encoding='utf-8')
    return p


class PureFunctions(unittest.TestCase):
    def test_load_env_defaults_and_quotes(self):
        with tempfile.TemporaryDirectory() as d:
            p = write_env(Path(d), OHT_LB_BIND_IP='"192.168.0.11"', OHT_DIST_KAFKA_BOOTSTRAP="'192.168.0.12:19692'")
            v = cl.load_env(p)
        self.assertEqual(v['OHT_LB_BIND_IP'], '192.168.0.11')
        self.assertEqual(v['OHT_DIST_KAFKA_BOOTSTRAP'], '192.168.0.12:19692')
        self.assertEqual(v['OHT_DIST_CLICKHOUSE_URL'], 'http://clickhouse:8123')  # default kept

    def test_load_env_rejects_malformed(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / 'bad.env'
            p.write_text('NOT A PAIR\n', encoding='utf-8')
            with self.assertRaises(cl.UsageError):
                cl.load_env(p)

    def test_split_hostport_and_url(self):
        self.assertEqual(cl.split_hostport('kafka:9092', 1), ('kafka', 9092))
        self.assertEqual(cl.split_hostport('kafka', 9092), ('kafka', 9092))
        self.assertEqual(cl.parse_url('http://192.168.0.13:18623'), ('http', '192.168.0.13', 18623))
        self.assertEqual(cl.parse_url('http://clickhouse:8123/')[1:], ('clickhouse', 8123))
        with self.assertRaises(cl.UsageError):
            cl.parse_url('clickhouse:8123')

    def test_parse_broker_lines(self):
        self.assertEqual(cl.parse_broker_lines(BROKER_OUT), [('192.168.0.12', 19692)])
        self.assertEqual(cl.parse_broker_lines('garbage'), [])

    def test_clock_offset(self):
        now = datetime(2026, 10, 28, 9, 0, 0, tzinfo=timezone.utc)
        self.assertEqual(cl.clock_offset_seconds('Wed, 28 Oct 2026 09:00:03 GMT', now), 3.0)
        self.assertIsNone(cl.clock_offset_seconds(None, now))
        self.assertIsNone(cl.clock_offset_seconds('not a date', now))

    def test_host_side_maps_rehearsal_name_only(self):
        self.assertEqual(cl.host_side('host.docker.internal'), '127.0.0.1')
        self.assertEqual(cl.host_side('192.168.0.12'), '192.168.0.12')

    def test_rehearsal_name_probes_loopback_but_metadata_uses_name(self):
        env = FakeEnv(broker_out='host.docker.internal:19710 (id: 1 rack: null isFenced: false) -> (\n)\n',
                      http_map={('GET', 'http://127.0.0.1:18633/ping'): (200, 'Ok.', {}),
                                ('GET', 'http://127.0.0.1:18633/?query=SELECT%201'): (200, '1', {})})
        values = dict(cl.DEFAULTS, OHT_DIST_KAFKA_BOOTSTRAP='host.docker.internal:19710', OHT_DIST_CLICKHOUSE_URL='http://host.docker.internal:18633')
        r = cl.check_app(env, values, 'oht-dist-s')
        self.assertEqual(r.failed, [], r.to_dict())
        self.assertIn(('tcp', '127.0.0.1', 19710), env.calls)
        run_call = [c for c in env.calls if c[0] == 'docker' and c[1] == 'run']
        self.assertTrue(run_call)

    def test_is_local_address_loopback_and_wildcard(self):
        self.assertTrue(cl.is_local_address('127.0.0.1'))
        self.assertFalse(cl.is_local_address('0.0.0.0'))
        self.assertFalse(cl.is_local_address('203.0.113.9'))


class AppRole(unittest.TestCase):
    def values(self, **over):
        v = dict(cl.DEFAULTS)
        v.update(over)
        return v

    def test_internal_names_check_containers(self):
        env = FakeEnv()
        r = cl.check_app(env, self.values(), 'oht-dist')
        names = {c['name']: c['ok'] for c in r.checks}
        self.assertTrue(names['kafka_internal_container_running'])
        self.assertTrue(names['clickhouse_internal_container_running'])
        self.assertTrue(r.to_dict()['ok'])
        self.assertFalse(any(c[0] == 'tcp' for c in env.calls))

    def test_internal_name_without_container_fails(self):
        env = FakeEnv(running=('clickhouse',))
        r = cl.check_app(env, self.values(), 'oht-dist')
        self.assertIn('kafka_internal_container_running', r.failed)

    def test_remote_ok(self):
        base = 'http://192.168.0.13:18623'
        env = FakeEnv(http_map={('GET', base + '/ping'): (200, 'Ok.\n', {'Date': datetime.now(timezone.utc).strftime('%a, %d %b %Y %H:%M:%S GMT')}),
                                ('GET', base + '/?query=SELECT%201'): (200, '1\n', {})})
        r = cl.check_app(env, self.values(OHT_LB_BIND_IP='192.168.0.11', OHT_DIST_KAFKA_BOOTSTRAP='192.168.0.12:19692',
                                          OHT_DIST_CLICKHOUSE_URL=base), 'oht-dist')
        self.assertEqual(r.failed, [], r.to_dict())
        names = {c['name'] for c in r.checks}
        self.assertIn('kafka_advertised_matches_bootstrap', names)
        self.assertIn('clickhouse_credentials', names)
        self.assertEqual(r.warned, [])

    def test_wrong_advertised_address_is_caught(self):
        env = FakeEnv(broker_out=WRONG_ADV_OUT)
        r = cl.check_app(env, self.values(OHT_DIST_KAFKA_BOOTSTRAP='192.168.0.12:19692'), 'oht-dist')
        self.assertIn('kafka_advertised_matches_bootstrap', r.failed)
        bad = [c for c in r.checks if c['name'] == 'kafka_advertised_matches_bootstrap'][0]
        self.assertEqual(bad['advertised'], ['127.0.0.1:19692'])

    def test_closed_port_is_caught_and_metadata_skipped(self):
        env = FakeEnv(tcp_ok=False)
        r = cl.check_app(env, self.values(OHT_DIST_KAFKA_BOOTSTRAP='192.168.0.12:19692'), 'oht-dist')
        self.assertIn('kafka_tcp', r.failed)
        self.assertFalse(any(c[0] == 'docker' and c[1] == 'run' for c in env.calls))

    def test_non_local_lb_bind_fails(self):
        env = FakeEnv()
        r = cl.check_app(env, self.values(OHT_LB_BIND_IP='192.168.0.99'), 'oht-dist')
        self.assertIn('lb_bind_ip_is_local', r.failed)
        r2 = cl.check_app(env, self.values(OHT_LB_BIND_IP='0.0.0.0'), 'oht-dist')
        self.assertIn('lb_bind_ip_not_wildcard', r2.failed)

    def test_clickhouse_bad_credentials_and_clock_warning(self):
        base = 'http://192.168.0.13:18623'
        env = FakeEnv(http_map={('GET', base + '/ping'): (200, 'Ok.', {'Date': 'Wed, 28 Oct 2026 00:00:00 GMT'}),
                                ('GET', base + '/?query=SELECT%201'): (403, 'Authentication failed', {})})
        r = cl.check_app(env, self.values(OHT_DIST_CLICKHOUSE_URL=base), 'oht-dist')
        self.assertIn('clickhouse_credentials', r.failed)
        self.assertIn('clock_offset_vs_clickhouse_host', r.warned)


class ServerRoles(unittest.TestCase):
    def values(self, **over):
        v = dict(cl.DEFAULTS)
        v.update(over)
        return v

    def test_kafka_host_ok_with_metadata(self):
        env = FakeEnv()
        r = cl.check_kafka_host(env, self.values(OHT_DIST_KAFKA_BIND_IP='192.168.0.12', OHT_DIST_KAFKA_ADVERTISED_HOST='192.168.0.12'), 'oht-dist')
        self.assertEqual(r.failed, [], r.to_dict())
        self.assertIn('kafka_metadata_via_advertised_address', {c['name'] for c in r.checks})

    def test_kafka_host_advertised_mismatch(self):
        env = FakeEnv()
        r = cl.check_kafka_host(env, self.values(OHT_DIST_KAFKA_BIND_IP='192.168.0.12'), 'oht-dist')  # advertised default 127.0.0.1
        self.assertIn('kafka_advertised_matches_bind', r.failed)

    def test_kafka_host_non_local_bind(self):
        env = FakeEnv()
        r = cl.check_kafka_host(env, self.values(OHT_DIST_KAFKA_BIND_IP='10.9.9.9', OHT_DIST_KAFKA_ADVERTISED_HOST='10.9.9.9'), 'oht-dist')
        self.assertIn('kafka_bind_ip_is_local', r.failed)

    def test_kafka_host_loopback_only_warns(self):
        env = FakeEnv(running=())
        r = cl.check_kafka_host(env, self.values(), 'oht-dist')
        self.assertEqual(r.failed, [])
        self.assertIn('kafka_container_running', r.warned)

    def test_clickhouse_host(self):
        env = FakeEnv(http_map={('GET', 'http://192.168.0.13:18623/ping'): (200, 'Ok.', {})})
        r = cl.check_clickhouse_host(env, self.values(OHT_DIST_CLICKHOUSE_BIND_IP='192.168.0.13'), 'oht-dist')
        self.assertEqual(r.failed, [], r.to_dict())
        r2 = cl.check_clickhouse_host(FakeEnv(), self.values(OHT_DIST_CLICKHOUSE_BIND_IP='0.0.0.0'), 'oht-dist')
        self.assertIn('clickhouse_bind_ip_not_wildcard', r2.failed)


class GeneratorRole(unittest.TestCase):
    def test_generator_ok(self):
        base = 'http://192.168.0.11:18600'
        env = FakeEnv(http_map={('GET', base + '/healthz'): (200, 'ok\n', {'Date': datetime.now(timezone.utc).strftime('%a, %d %b %Y %H:%M:%S GMT')}),
                                ('POST', base + '/api/v1/logs'): (400, '{"error":"EMPTY_BODY"}', {})})
        r = cl.check_generator(env, base)
        self.assertEqual(r.failed, [], r.to_dict())

    def test_generator_lb_only(self):
        base = 'http://192.168.0.11:18600'
        env = FakeEnv(http_map={('GET', base + '/healthz'): (200, 'ok', {}),
                                ('POST', base + '/api/v1/logs'): (502, '{"error":"bad_gateway","source":"lb"}', {})})
        r = cl.check_generator(env, base)
        self.assertIn('ingest_reachable_empty_post_400', r.failed)


class Cli(unittest.TestCase):
    def test_exit_codes_and_json(self):
        with tempfile.TemporaryDirectory() as d:
            p = write_env(Path(d), OHT_LB_BIND_IP='0.0.0.0')
            buf = io.StringIO()
            with redirect_stdout(buf):
                code = cl.run(['--role', 'app', '--env', str(p)], env=FakeEnv())
            self.assertEqual(code, 1)
            doc = json.loads(buf.getvalue())
            self.assertFalse(doc['ok'])
            self.assertIn('lb_bind_ip_not_wildcard', doc['failed'])
            buf = io.StringIO()
            with redirect_stdout(buf):
                code = cl.run(['--role', 'generator'], env=FakeEnv())
            self.assertEqual(code, 2)
            self.assertEqual(json.loads(buf.getvalue())['error'], 'USAGE')
            self.assertNotIn('oht_local_dev', buf.getvalue())


if __name__ == '__main__':
    unittest.main()
