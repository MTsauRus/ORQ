"""독립 DB의 데이터 연결·프로젝트 간 의존·기존 실행 방식 회귀 검사. 데몬 불필요."""
import json
import os
import subprocess
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def render(files, profiles=(), values=None, project='render-check', ok=True):
    env = {k: v for k, v in os.environ.items() if not k.startswith(('OHT_', 'COMPOSE_'))}
    env.update(values or {})
    cmd = ['docker', 'compose', '--env-file', os.devnull, '-p', project]
    for name in files:
        cmd += ['-f', str(ROOT / 'infra' / name)]
    for profile in profiles:
        cmd += ['--profile', profile]
    proc = subprocess.run(cmd + ['config', '--format', 'json'], env=env,
                          cwd=ROOT, capture_output=True, text=True, encoding='utf-8', timeout=60)
    if not ok:
        return proc
    if proc.returncode:
        raise AssertionError(proc.stderr)
    return json.loads(proc.stdout)


class StandaloneDB(unittest.TestCase):
    values = {'OHT_DB_VOLUME': 'original-project_clickhouse-data',
              'OHT_DB_IMAGE': 'clickhouse/clickhouse-server:26.10.3.7'}

    def test_example_renders_independent_db(self):
        lines = (ROOT / 'infra/dist/examples/standalone-db.env.example').read_text(encoding='utf-8').splitlines()
        values = dict(line.split('=', 1) for line in lines if line and not line.startswith('#'))
        cfg = render(['compose.db.yml'], values=values)
        self.assertEqual(set(cfg['services']), {'clickhouse'})
        self.assertEqual(cfg['volumes']['clickhouse-data']['name'], values['OHT_DB_VOLUME'])

    def test_requires_volume_and_image(self):
        for missing in self.values:
            values = dict(self.values)
            del values[missing]
            proc = render(['compose.db.yml'], values=values, ok=False)
            self.assertNotEqual(proc.returncode, 0)
            self.assertIn(missing, proc.stderr)

    def test_project_rename_keeps_external_volume(self):
        for project in ('oht-db', 'renamed-db'):
            cfg = render(['compose.db.yml'], values=self.values, project=project)
            self.assertEqual(set(cfg['services']), {'clickhouse'})
            volume = cfg['volumes']['clickhouse-data']
            self.assertEqual(volume['name'], self.values['OHT_DB_VOLUME'])
            self.assertTrue(volume['external'])
            self.assertTrue(cfg['networks']['default']['external'])
            svc = cfg['services']['clickhouse']
            self.assertFalse(svc.get('depends_on'))
            self.assertFalse(svc.get('profiles'))
            self.assertEqual(svc['ports'][0]['host_ip'], '127.0.0.1')
            self.assertEqual(svc['ports'][0]['published'], '18623')

    def test_preserves_base_db_configuration(self):
        base = render(['compose.dist.yml'], ['clickhouse'])['services']['clickhouse']
        db = render(['compose.db.yml'], values=self.values)['services']['clickhouse']
        for key in ('image', 'environment', 'healthcheck', 'ulimits', 'logging', 'restart', 'volumes', 'ports'):
            self.assertEqual(db[key], base[key], key)

    def test_external_db_removes_cross_project_dependencies(self):
        base = render(['compose.dist.yml'], ['app', 'kafka'])
        cfg = render(['compose.dist.yml', 'compose.dist.external-db.yml'], ['app', 'kafka'],
                     {'OHT_DB_NETWORK': 'test-db-net'})
        self.assertNotIn('clickhouse', cfg['services'])
        self.assertEqual(cfg['services']['kafka'], base['services']['kafka'])
        for name in ('store', 'api'):
            svc = cfg['services'][name]
            self.assertNotIn('clickhouse', svc.get('depends_on', {}))
            self.assertEqual(set(svc['networks']), {'default', 'db'})
            self.assertEqual(svc['environment']['OHT_STORE_CLICKHOUSE_URL'], 'http://oht-db:8123')
        self.assertEqual(cfg['networks']['db']['name'], 'test-db-net')
        self.assertTrue(cfg['networks']['db']['external'])
        self.assertIn('kafka', cfg['services']['store']['depends_on'])
        all_profiles = render(['compose.dist.yml', 'compose.dist.external-db.yml'], ['*'])
        self.assertEqual(all_profiles['services']['clickhouse']['scale'], 0)

    def test_lan_overrides_and_credentials(self):
        values = dict(self.values, OHT_DIST_CLICKHOUSE_BIND_IP='192.168.0.13',
                      OHT_DIST_CLICKHOUSE_HOST_PORT='28623', OHT_CLICKHOUSE_USER='sample-user',
                      OHT_CLICKHOUSE_PASSWORD='sample-only', OHT_DB_NETWORK='isolated-db')
        cfg = render(['compose.db.yml'], values=values)
        svc = cfg['services']['clickhouse']
        self.assertEqual(svc['ports'][0]['host_ip'], '192.168.0.13')
        self.assertEqual(svc['ports'][0]['published'], '28623')
        self.assertEqual(svc['environment']['CLICKHOUSE_USER'], 'sample-user')
        self.assertEqual(svc['environment']['CLICKHOUSE_PASSWORD'], 'sample-only')
        self.assertEqual(cfg['networks']['default']['name'], 'isolated-db')


if __name__ == '__main__':
    unittest.main()
