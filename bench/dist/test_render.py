"""OPS-814 · infra/compose.dist.yml 토폴로지별 렌더링 검사.

예시 env(infra/dist/examples/*.env.example) × profile 조합을 `docker compose config --format json`으로 렌더링해
서비스 집합 · 호스트 바인딩 · 호스트 간 주소 env · Kafka 광고 주소 · volume 종류를 확인한다.
Docker CLI(compose v2.20 이상)만 필요하고 데몬 · 네트워크 · 컨테이너는 쓰지 않는다. 합성 값만 다룬다.

    python -m unittest discover -s bench/dist -p "test_*.py" -v
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = ROOT / 'infra' / 'compose.dist.yml'
EXAMPLES = ROOT / 'infra' / 'dist' / 'examples'
SCRATCH_MARK = os.path.join('data', 'scratch', 'OPS-814')

# OPS-806 관측 서비스도 각 profile과 함께 실행된다.
APP = {'lb', 'ingest-1', 'store', 'api', 'lb-metrics'}


def render(env_name: str | list[str], profiles: list[str], project: str = 'oht-dist', files: tuple[str, ...] = ()) -> dict:
    env_names = [env_name] if isinstance(env_name, str) else env_name
    docker = shutil.which('docker')
    if not docker:
        raise unittest.SkipTest('docker CLI not found (compose config needs it; no daemon is used)')
    cmd = [docker, 'compose', '-p', project]
    for name in env_names:
        cmd += ['--env-file', str(EXAMPLES / name)]
    for path in [ROOT / 'infra' / f for f in files] or [COMPOSE]:
        cmd += ['-f', str(path)]
    for p in profiles:
        cmd += ['--profile', p]
    cmd += ['config', '--format', 'json']
    env = {k: v for k, v in os.environ.items() if not k.startswith(('OHT_', 'SRV208_', 'OPS804_'))}
    proc = subprocess.run(cmd, capture_output=True, text=True, encoding='utf-8', env=env, cwd=str(ROOT), timeout=120)
    if proc.returncode != 0:
        raise AssertionError(f'compose config failed ({env_name} {profiles}): {proc.stderr.strip()[:800]}')
    return json.loads(proc.stdout)


def ports(svc: dict) -> list[tuple[str, str]]:
    return [(str(p.get('host_ip', '')), str(p.get('published', ''))) for p in svc.get('ports') or []]


def env_of(svc: dict) -> dict:
    return {k: ('' if v is None else str(v)) for k, v in (svc.get('environment') or {}).items()}


class RenderBase(unittest.TestCase):
    def assert_common(self, cfg: dict):
        services = cfg.get('services') or {}
        self.assertTrue(services, 'no services rendered')
        for name, svc in services.items():
            for host_ip, published in ports(svc):
                self.assertNotIn(host_ip, ('', '0.0.0.0', '::'), f'{name} publishes on all interfaces: {host_ip}:{published}')
            for vol in svc.get('volumes') or []:
                if vol.get('type') == 'bind':
                    src = str(vol.get('source', ''))
                    # 저장소 안 설정 파일(ro) 또는 data/scratch/OPS-814 아래만 허용. 그 밖의 경로는 대외비 규칙 위반 가능.
                    inside_repo_ro = vol.get('read_only') and Path(src).resolve().is_relative_to(ROOT) and SCRATCH_MARK not in src
                    self.assertTrue(inside_repo_ro or SCRATCH_MARK in src, f'{name} binds outside scratch: {src}')
                    self.assertNotIn('.jsonl', src)
            for key, dep in (svc.get('depends_on') or {}).items():
                # profile 이 꺼진 의존은 렌더링에 남지만 required:false 여야 up 이 건너뛴다.
                if key not in services:
                    self.assertFalse(dep.get('required', True), f'{name} requires {key} which is not rendered')
        return services


class OneHost(RenderBase):
    def test_all_profiles_equals_single_host_shape(self):
        cfg = render('1host.env.example', ['app', 'kafka', 'clickhouse', 'agent'])
        services = self.assert_common(cfg)
        self.assertEqual(set(services), APP | {'kafka', 'kafka-exporter', 'clickhouse', 'agent'})
        self.assertEqual(ports(services['lb']), [('127.0.0.1', '18600')])
        self.assertEqual(ports(services['kafka']), [('127.0.0.1', '19692')])
        self.assertEqual(ports(services['clickhouse']), [('127.0.0.1', '18623')])
        self.assertEqual(ports(services['agent']), [('127.0.0.1', '12620')])
        self.assertEqual(env_of(services['ingest-1'])['SPRING_KAFKA_BOOTSTRAP_SERVERS'], 'kafka:9092')
        self.assertEqual(env_of(services['store'])['OHT_STORE_CLICKHOUSE_URL'], 'http://clickhouse:8123')
        self.assertEqual(env_of(services['api'])['OHT_STORE_CLICKHOUSE_URL'], 'http://clickhouse:8123')
        adv = env_of(services['kafka'])['KAFKA_ADVERTISED_LISTENERS']
        self.assertIn('INTERNAL://kafka:9092', adv)
        self.assertIn('HOST://127.0.0.1:19692', adv)
        # 기본 자원값 = compose.lb.scale.yml 과 같다(회귀 기준).
        self.assertEqual(env_of(services['ingest-1'])['JAVA_TOOL_OPTIONS'], '-Xms128m -Xmx384m')
        self.assertEqual(env_of(services['ingest-1'])['OHT_INGEST_MAX_CONCURRENT_REQUESTS'], '64')
        self.assertEqual(env_of(services['ingest-1'])['OHT_INGEST_MAX_IN_FLIGHT_BYTES'], '67108864')
        self.assertEqual(env_of(services['store'])['JAVA_TOOL_OPTIONS'], '-Xms128m -Xmx512m')
        self.assertEqual(env_of(services['store'])['OHT_PIPELINE_CONCURRENCY'], '12')
        self.assertEqual(env_of(services['kafka'])['KAFKA_HEAP_OPTS'], '-Xms256m -Xmx512m')
        # Kafka · ClickHouse 데이터는 named volume(QA-904).
        kafka_data = [v for v in services['kafka']['volumes'] if v.get('target') == '/var/lib/kafka/data']
        self.assertEqual(kafka_data[0]['type'], 'volume')
        self.assertEqual(kafka_data[0]['source'], 'kafka-data')
        ch_data = [v for v in services['clickhouse']['volumes'] if v.get('target') == '/var/lib/clickhouse']
        self.assertEqual(ch_data[0]['type'], 'volume')
        self.assertIn('clickhouse/clickhouse-server:26.10.3.7', services['clickhouse']['image'])
        logs = [v for v in services['agent']['volumes'] if v.get('target') == '/logs']
        self.assertTrue(logs and logs[0].get('read_only'))
        self.assertEqual(set(cfg.get('volumes') or {}), {'kafka-data', 'clickhouse-data'})

    def test_no_profile_renders_nothing(self):
        cfg = render('1host.env.example', [])
        self.assertFalse(cfg.get('services'), 'services should be empty without profiles')


class ThreeWay(RenderBase):
    def test_app_host(self):
        cfg = render('3way-app.env.example', ['app'])
        services = self.assert_common(cfg)
        self.assertEqual(set(services), APP)
        self.assertEqual(ports(services['lb']), [('192.168.0.11', '18600')])
        for name in ('ingest-1', 'store'):
            self.assertEqual(env_of(services[name])['SPRING_KAFKA_BOOTSTRAP_SERVERS'], '192.168.0.12:19692')
        for name in ('store', 'api'):
            self.assertEqual(env_of(services[name])['OHT_STORE_CLICKHOUSE_URL'], 'http://192.168.0.13:18623')
        self.assertEqual(env_of(services['ingest-1'])['JAVA_TOOL_OPTIONS'], '-Xms512m -Xmx1g')
        self.assertEqual(env_of(services['ingest-1'])['OHT_INGEST_MAX_CONCURRENT_REQUESTS'], '64')
        self.assertEqual(env_of(services['ingest-1'])['OHT_INGEST_MAX_IN_FLIGHT_BYTES'], '134217728')
        self.assertEqual(env_of(services['store'])['OHT_PIPELINE_CONCURRENCY'], '12')
        # LB upstream 은 같은 노트북의 서비스 이름.
        self.assertEqual(env_of(services['lb'])['OHT_LB_INGEST_UPSTREAM'], 'ingest:8080')
        self.assertEqual(env_of(services['lb'])['OHT_LB_API_UPSTREAM'], 'api:8080')
        aliases = services['ingest-1']['networks']['default']['aliases']
        self.assertIn('ingest', aliases)

    def test_app_host_with_scale2(self):
        cfg = render('3way-app.env.example', ['app', 'scale2'])
        services = self.assert_common(cfg)
        self.assertEqual(set(services), APP | {'ingest-2'})
        self.assertIn('ingest', services['ingest-2']['networks']['default']['aliases'])
        self.assertEqual(env_of(services['ingest-2'])['SPRING_KAFKA_BOOTSTRAP_SERVERS'], '192.168.0.12:19692')

    def test_kafka_host(self):
        cfg = render('3way-kafka.env.example', ['kafka'])
        services = self.assert_common(cfg)
        self.assertEqual(set(services), {'kafka', 'kafka-exporter'})
        self.assertEqual(ports(services['kafka']), [('192.168.0.12', '19692')])
        adv = env_of(services['kafka'])['KAFKA_ADVERTISED_LISTENERS']
        self.assertIn('HOST://192.168.0.12:19692', adv)
        self.assertIn('INTERNAL://kafka:9092', adv)
        self.assertEqual(env_of(services['kafka'])['KAFKA_HEAP_OPTS'], '-Xms1g -Xmx2g')
        # 안 쓰는 volume 정의는 Compose 가 렌더링에서 뺀다.
        self.assertEqual(set(cfg.get('volumes') or {}), {'kafka-data'})

    def test_clickhouse_host(self):
        cfg = render('3way-clickhouse.env.example', ['clickhouse'])
        services = self.assert_common(cfg)
        self.assertEqual(set(services), {'clickhouse'})
        self.assertEqual(ports(services['clickhouse']), [('192.168.0.13', '18623')])
        self.assertEqual(services['clickhouse']['image'], 'clickhouse/clickhouse-server:26.10.3.7')


class TwoWay(RenderBase):
    def test_app_plus_kafka_host(self):
        cfg = render('2way-appkafka.env.example', ['app', 'kafka'])
        services = self.assert_common(cfg)
        self.assertEqual(set(services), APP | {'kafka', 'kafka-exporter'})
        self.assertEqual(ports(services['lb']), [('192.168.0.11', '18600')])
        self.assertEqual(ports(services['kafka']), [('127.0.0.1', '19692')])
        self.assertEqual(env_of(services['ingest-1'])['SPRING_KAFKA_BOOTSTRAP_SERVERS'], 'kafka:9092')
        self.assertEqual(env_of(services['store'])['OHT_STORE_CLICKHOUSE_URL'], 'http://192.168.0.13:18623')
        self.assertEqual(env_of(services['kafka'])['KAFKA_HEAP_OPTS'], '-Xms512m -Xmx1g')
        # app 과 kafka 가 같은 project 라 depends_on 이 살아 있어야 한다.
        self.assertIn('kafka', services['store'].get('depends_on') or {})
        self.assertEqual(services['store']['depends_on']['kafka']['condition'], 'service_healthy')

    def test_clickhouse_host(self):
        cfg = render('2way-clickhouse.env.example', ['clickhouse'])
        services = self.assert_common(cfg)
        self.assertEqual(set(services), {'clickhouse'})
        self.assertEqual(ports(services['clickhouse']), [('192.168.0.13', '18623')])


class Dashboard(RenderBase):
    def test_dash_host(self):
        cfg = render('dash.env.example', [], project='oht-dash', files=('compose.dash.yml',))
        services = self.assert_common(cfg)
        self.assertEqual(set(services), {'web'})
        self.assertEqual(ports(services['web']), [('127.0.0.1', '18700')])
        self.assertEqual(env_of(services['web'])['OHT_DASH_API_UPSTREAMS'], '192.168.0.15:18081 192.168.0.13:18081')


class KafkaCluster(RenderBase):
    def test_s1_broker_of_two(self):
        # kafka-cluster.env.example 은 s.env 에 더하는 값이라 4pc-server.env.example 위에 겹쳐 렌더링한다.
        cfg = render(['4pc-server.env.example', 'kafka-cluster.env.example'], ['app', 'kafka', 'api-on-this-s'],
                     files=('compose.dist.yml', 'compose.dist.split-s2.yml', 'compose.dist.rust.yml',
                            'compose.dist.kafka-cluster.yml'))
        services = self.assert_common(cfg)
        self.assertNotIn('lb', services)
        self.assertLessEqual({'ingest-1', 'store', 'api', 'kafka'}, set(services))
        self.assertEqual(env_of(services['kafka'])['KAFKA_NODE_ID'], '1')
        adv = env_of(services['kafka'])['KAFKA_ADVERTISED_LISTENERS']
        self.assertIn('kafka-1:', adv)


class ExamplesCoverage(unittest.TestCase):
    def test_every_example_is_covered(self):
        names = sorted(p.name for p in EXAMPLES.glob('*.env.example'))
        self.assertEqual(names, ['1host.env.example', '2way-appkafka.env.example', '2way-clickhouse.env.example',
                                 '3way-app.env.example', '3way-clickhouse.env.example', '3way-kafka.env.example',
                                 '4pc-db.env.example', '4pc-server.env.example', 'dash.env.example',
                                 'kafka-cluster.env.example', 'standalone-db.env.example'])

    def test_4pc_server_points_at_the_db_pc(self):
        cfg = render('4pc-server.env.example', ['app', 'kafka'])
        self.assertNotIn('clickhouse', cfg['services'])
        for name in ('store', 'api'):
            self.assertEqual(cfg['services'][name]['environment']['OHT_STORE_CLICKHOUSE_URL'], 'http://192.168.0.11:18623')


if __name__ == '__main__':
    unittest.main()
