"""`prepare`: generate PC A Compose files (agents + simulator), PC B env, and the manifest.

Pure generation: no Docker call, no host measurement. Producing 2,000 service definitions is
not permission to start 2,000 containers; `preflight`/`start` gate that separately.

Layout under <localDataRoot>/scratch/QA-915/<namespace>/:
  manifest.json              immutable description (hashes of generated files + layout derived from config)
  compose/agents-gNN.yml     one Compose project per group (≤ groupSize agents, own network)
  compose/simulator.yml      QA-911 runner on 127.0.0.1:<simHostPort>, writes runs/<runId>/
  runs/                      the single run of this namespace (created by the runner, not here). With
                             runsStorage=volume (QA-916) the run lives in the external Docker volume
                             qa915-a-<namespace>-runs instead and this folder stays empty (runsstore.py)
  state/sim/                 runner records + generator stdout
  state/agents/<device>/{db,buffer}   per-agent tail DB and filesystem buffer (persist across restarts)
  compose/agent-conf/agent-NNNN.conf  devicesPerAgent > 1 only: one Fluent Bit config per bundle, rendered from
                             the repo agent config (bundle.py). Its tail DB and buffer live in the group project's
                             named volumes <project>_agent-NNNN-{db,buffer} (never removed by this tool).
  server-b/server-b.env      env for infra/compose.lb.scale.yml under project qa915-b-<namespace>
  server-b/scratch/          SRV208_SCRATCH for that project (LB cache/store state/ClickHouse log).
                             Kafka and ClickHouse data live in the project's named volumes (BUF-306).
  records/                   start/stop/measure/verify records written by later commands
  compose/obs.yml            OPS-806 observability project qa915-a-<ns>-obs (Prometheus agent + runner exporter)
  obs/targets/<job>.yml      file_sd target lists that obs.yml mounts at /etc/prometheus/targets

`expected_layout(cfg, root)` is the single source of every name (projects, services, containers,
state paths, PC B project/volumes/image). `prepare` writes it and `Manifest.load` re-derives it, so a
manifest whose project/service/path fields were edited is refused even when the file hashes match.
"""
from __future__ import annotations

import datetime as dt
from pathlib import Path

from . import __version__, TOOL_NAME, bundle, yamlout
from .config import GENERATOR_BIN, agent_max_chunks_up, device_ids, devices_per_agent, generator, runs_storage
from .errors import ToolError
from .manifest import (LOCK_NAME, MANIFEST_NAME, MANIFEST_SCHEMA, RUN_RECORD_NAME, Manifest, namespace_root,
                       sha256_file)

AGENT_CONF_REL = 'agent/fluent-bit/fluent-bit.conf'
AGENT_CONF_DIR = 'compose/agent-conf'    # 묶음 agent 별 생성 설정(bundle.render). manifest 가 sha256 을 갖는다
RUNNER_REL = 'bench/sim/runner.py'
SERVER_COMPOSE_REL = 'infra/compose.lb.scale.yml'
OBS_TEMPLATE_REL = 'infra/observability/prometheus/agent.yml'
OBS_RESOURCES_REL = 'infra/observability/prometheus/targets-resources'
CONTAINER_INFO_REL = 'infra/observability/exporters/container_info.py'
OBS_SECRETS_REL = 'infra/observability/secrets.example'
RUNNER_EXPORTER_REL = 'bench/obs/runner_exporter.py'
OBS_TARGETS_DIR = 'obs/targets'
# OPS-806 계약: agent.yml 의 job 이 /etc/prometheus/targets/<job>.yml 을 읽는다. 발생 노트북에서 파이프라인 job 은 빈 목록.
OBS_TARGET_JOBS = ('fluentbit', 'runner', 'oht-backend', 'lb', 'clickhouse', 'kafka')
OBS_SERVICES = ['obs-agent', 'runner-exporter']
FLUENTBIT_METRICS_PORT = 2020          # agent/fluent-bit/fluent-bit.conf HTTP_Port
RUNNER_EXPORTER_PORT = 9187
SERVER_SERVICES = ['kafka', 'clickhouse', 'ingest-1', 'store', 'api', 'lb']
SERVER_VOLUME = 'clickhouse-data'
SERVER_KAFKA_VOLUME = 'kafka-data'
# Shell/env-file overrides that would turn a named volume into a bind mount (or another project's volume).
FORBIDDEN_SERVER_ENV = ('OHT_LB_CLICKHOUSE_DATA', 'OHT_LB_KAFKA_DATA')
PATHS = {'runs': 'runs', 'simState': 'state/sim', 'agentState': 'state/agents', 'lock': LOCK_NAME,
         'runRecord': RUN_RECORD_NAME, 'records': 'records', 'compose': 'compose'}


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec='seconds').replace('+00:00', 'Z')


def project_a(namespace: str, group_id: str) -> str:
    return f'qa915-a-{namespace}-{group_id}'


def project_sim(namespace: str) -> str:
    return f'qa915-a-{namespace}-sim'


def project_obs(namespace: str) -> str:
    return f'qa915-a-{namespace}-obs'


def runs_volume_name(namespace: str) -> str:
    return f'qa915-a-{namespace}-runs'


def project_b(namespace: str) -> str:
    return f'qa915-b-{namespace}'


def chunked(items: list, size: int) -> list[list]:
    return [items[i:i + size] for i in range(0, len(items), size)]


def expected_layout(cfg: dict, root: Path) -> dict:
    """Everything in the manifest that follows from the config alone (no hashes, no timestamps)."""
    ns = cfg['namespace']
    devices = device_ids(cfg['devicePrefix'], cfg['vehicles'])
    layout = {'namespace': ns, 'root': Path(root).as_posix(), 'devices': devices, 'paths': dict(PATHS),
              'groups': [], 'simulator': None, 'obs': None, 'serverB': None}
    if cfg['role'] in ('a', 'both'):
        per_agent = devices_per_agent(cfg)
        # 묶음이면 agent(=컨테이너) 하나가 장비 per_agent 대를 맡고, groupSize 는 그룹당 agent 수다.
        bundles = chunked(devices, per_agent)
        groups = chunked(bundles, cfg['groupSize'])
        width = max(2, len(str(len(groups))))
        for n, members in enumerate(groups, 1):
            gid = f'g{n:0{width}d}'
            project = project_a(ns, gid)
            entries = []
            for bundle in members:
                device = bundle[0]
                service = f'agent-{device.rsplit("-", 1)[1]}'
                entry = {'service': service, 'device': device, 'container': f'{project}-{service}-1'}
                if per_agent == 1:
                    entry.update({'db': f'state/agents/{device}/db', 'buffer': f'state/agents/{device}/buffer'})
                else:
                    # 묶음 agent 의 tail DB(SQLite 100개)·파일 버퍼를 Windows bind mount 에 두면 파일 연산마다 VM 경계를
                    # 넘어 읽기가 발생 속도를 못 따라간다. project 전용 named volume 에 둔다.
                    entry.update({'devices': bundle, 'agentConf': f'{AGENT_CONF_DIR}/{service}.conf',
                                  'dbVolume': f'{project}_{service}-db', 'bufferVolume': f'{project}_{service}-buffer'})
                entries.append(entry)
            layout['groups'].append({'id': gid, 'project': project, 'composeFile': f'compose/agents-{gid}.yml',
                                     'services': entries})
        sim = project_sim(ns)
        layout['simulator'] = {'project': sim, 'service': 'simulator', 'container': f'{sim}-simulator-1',
                               'composeFile': 'compose/simulator.yml', 'hostPort': cfg['simHostPort'],
                               'url': f'http://127.0.0.1:{cfg["simHostPort"]}'}
        if runs_storage(cfg) == 'volume':
            # 발생기 project 와 agent 그룹 project 들이 같이 붙으므로 project 전용이 아닌 external 볼륨(start 가 만든다)
            layout['simulator']['runsVolume'] = runs_volume_name(ns)
        # 관측 에이전트는 모든 그룹 네트워크와 simulator 네트워크에 external 로 붙는다(서비스 이름으로 긁는다).
        layout['obs'] = {
            'project': project_obs(ns), 'composeFile': 'compose/obs.yml', 'targetsDir': OBS_TARGETS_DIR,
            'services': list(OBS_SERVICES),
            'targets': [{'job': job, 'file': f'{OBS_TARGETS_DIR}/{job}.yml'} for job in OBS_TARGET_JOBS],
            'networks': [f'{g["project"]}_default' for g in layout['groups']] + [f'{sim}_default'],
        }
    if cfg['role'] in ('b', 'both'):
        project = project_b(ns)
        s = cfg['serverB']
        layout['serverB'] = {
            'project': project, 'envFile': 'server-b/server-b.env',
            'composeFile': (Path(cfg['repoRoot']) / SERVER_COMPOSE_REL).as_posix(),
            'services': list(SERVER_SERVICES), 'expectedVolume': f'{project}_{SERVER_VOLUME}',
            'expectedKafkaVolume': f'{project}_{SERVER_KAFKA_VOLUME}',
            'expectedLbImage': f'{project}-lb', 'scratch': 'server-b/scratch', 'bindIp': s['bindIp'],
            'lbPort': s['lbPort'], 'kafkaHostPort': s['kafkaHostPort'], 'clickhouseHostPort': s['clickhouseHostPort'],
            'clickhouseUrl': f'http://127.0.0.1:{s["clickhouseHostPort"]}', 'forbiddenEnv': list(FORBIDDEN_SERVER_ENV),
        }
    return layout


RUNS_VOLUME_KEY = 'runs'     # compose 안 볼륨 키(실제 이름은 external name)


def runs_mount(cfg: dict, root: Path) -> dict:
    """runs/ 의 출처. 컨테이너 안 경로(/runs · /logs)는 두 방식이 같아 tail 경로 · source · identity 가 바뀌지 않는다."""
    if runs_storage(cfg) == 'volume':
        return {'type': 'volume', 'source': RUNS_VOLUME_KEY}
    return {'type': 'bind', 'source': (root / 'runs').as_posix()}


def runs_volume_section(cfg: dict) -> dict:
    return ({RUNS_VOLUME_KEY: {'external': True, 'name': runs_volume_name(cfg['namespace'])}}
            if runs_storage(cfg) == 'volume' else {})


def agent_service(cfg: dict, root: Path, device: str, db_rel: str | None, buffer_rel: str | None,
                  conf_rel: str | None = None, devices: list[str] | None = None, service: str | None = None) -> dict:
    repo = Path(cfg['repoRoot'])
    env = {
        'OHT_DEVICE_ID': device,
        'OHT_INGEST_HOST': cfg['targetHost'],
        'OHT_INGEST_PORT': str(cfg['targetPort']),
        'OHT_AGENT_LOG_LEVEL': cfg['agentLogLevel'],
    }
    if 'agentCompress' in cfg:
        # 비우면 identity. 이 키가 없던 manifest 는 env 를 넣지 않았다(그때 compose 그대로 유지).
        env['OHT_AGENT_COMPRESS'] = cfg['agentCompress']
    labels = {'oht.qa915.namespace': cfg['namespace'], 'oht.qa915.device': device}
    if devices:
        del env['OHT_DEVICE_ID']             # 묶음 설정은 장비 ID 를 섹션마다 박아 넣는다(bundle.render)
        labels['oht.qa915.devices'] = str(len(devices))
    conf_source = (root / conf_rel) if conf_rel else (repo / AGENT_CONF_REL)
    if devices:
        state = [{'type': 'volume', 'source': f'{service}-db', 'target': '/fluent-bit/db'},
                 {'type': 'volume', 'source': f'{service}-buffer', 'target': '/fluent-bit/buffer'}]
    else:
        state = [{'type': 'bind', 'source': (root / db_rel).as_posix(), 'target': '/fluent-bit/db',
                  'bind': {'create_host_path': True}},
                 {'type': 'bind', 'source': (root / buffer_rel).as_posix(), 'target': '/fluent-bit/buffer',
                  'bind': {'create_host_path': True}}]
    return {
        'image': cfg['agentImage'],
        'pull_policy': 'never',
        'environment': env,
        'volumes': [
            {**runs_mount(cfg, root), 'target': '/logs', 'read_only': True},
            *state,
            {'type': 'bind', 'source': conf_source.as_posix(),
             'target': '/fluent-bit/etc/fluent-bit.conf', 'read_only': True},
        ],
        'mem_limit': cfg['agentMemoryLimit'],
        # 시험용: PC 재시작 때 전체가 동시에 되살아나지 않게 한다. 재개는 start 명령으로.
        'restart': 'no',
        'logging': {'driver': 'json-file', 'options': {'max-size': '5m', 'max-file': '2'}},
        'labels': labels,
    }


def simulator_compose(cfg: dict, root: Path, layout: dict) -> dict:
    repo = Path(cfg['repoRoot'])
    doc = {
        'name': layout['simulator']['project'],
        'services': {
            'simulator': {
                'image': cfg['simulatorImage'],
                'pull_policy': 'never',
                'command': ['python', '-I', '/app/runner.py'],
                'environment': {
                    'TZ': 'UTC',
                    'PYTHONDONTWRITEBYTECODE': '1',
                    'OHT_SIM_PORT': '8090',
                    'OHT_SIM_PYZ': '/opt/ohtsim/ohtsim.pyz',
                    # QA-916: Rust 이식판이면 runner 가 python 대신 이 실행 파일을 띄운다(같은 옵션 · 같은 출력 · 같은 콘솔 형식).
                    **({'OHT_SIM_BIN': '/opt/ohtsim/' + GENERATOR_BIN['rust']} if generator(cfg) == 'rust' else {}),
                    'OHT_SIM_MAP_DIR': '/opt/ohtsim/map',
                    'OHT_SIM_RUNS': '/runs',
                    'OHT_SIM_STATE': '/state',
                    'OHT_SIM_DEVICE_PREFIX': cfg['devicePrefix'],
                    'OHT_SIM_MAX_VEHICLES': str(cfg['vehicles']),
                    **({'OHT_SIM_WORKERS': str(cfg['simWorkers'])} if 'simWorkers' in cfg else {}),
                },
                'volumes': [
                    {'type': 'bind', 'source': (repo / RUNNER_REL).as_posix(), 'target': '/app/runner.py',
                     'read_only': True},
                    {'type': 'bind', 'source': cfg['ohtsimHome'], 'target': '/opt/ohtsim', 'read_only': True},
                    {**runs_mount(cfg, root), 'target': '/runs',
                     **({'bind': {'create_host_path': True}} if runs_storage(cfg) == 'bind' else {})},
                    {'type': 'bind', 'source': (root / 'state' / 'sim').as_posix(), 'target': '/state',
                     'bind': {'create_host_path': True}},
                ],
                'ports': [f'127.0.0.1:{cfg["simHostPort"]}:8090'],
                'logging': {'driver': 'json-file', 'options': {'max-size': '10m', 'max-file': '3'}},
                'healthcheck': {
                    'test': ['CMD', 'python', '-c',
                             "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8090/sim/v1/health', timeout=10)"],
                    'interval': '10s', 'timeout': '15s', 'retries': 6, 'start_period': '5s',
                },
                'restart': 'no',
                'labels': {'oht.qa915.namespace': cfg['namespace']},
            }
        },
    }
    if runs_volume_section(cfg):
        doc['volumes'] = runs_volume_section(cfg)
    return doc


def obs_targets(layout: dict) -> dict[str, list]:
    """job → Prometheus file_sd list. fluentbit 는 장비마다 한 항목(서비스 이름은 장비별이라 그룹을 넘어 유일)."""
    lists = {job: [] for job in OBS_TARGET_JOBS}
    lists['fluentbit'] = [{'targets': [f'{s["service"]}:{FLUENTBIT_METRICS_PORT}'],
                           'labels': ({'device': s['device'], 'group': g['id']} if 'devices' not in s else
                                      {'device': f'{s["devices"][0]}..{s["devices"][-1]}', 'group': g['id'],
                                       'bundle': s['service'], 'devices': str(len(s['devices']))})}
                          for g in layout['groups'] for s in g['services']]
    lists['runner'] = [{'targets': [f'runner-exporter:{RUNNER_EXPORTER_PORT}']}]
    return lists


# infra/compose.obs-agent.yml 과 같은 렌더링: 공식 이미지 entrypoint 는 셸이 아니어서 /bin/sh 로 템플릿을 채운 뒤 exec 한다.
# `$$` 는 Compose 보간을 피해 컨테이너 셸에 `$` 로 넘긴다. 필수 env 가 비면 바로 실패한다.
OBS_AGENT_SCRIPT = '\n'.join([
    'set -eu',
    '[ -n "$$OHT_OBS_REMOTE_URL" ] && [ -n "$$OHT_OBS_HOST_LABEL" ] && [ -n "$$OHT_OBS_AGENT_USER" ]',
    '[ -r /etc/prometheus/secrets/agent.password ] || { echo "agent.password missing in secrets dir" >&2; exit 1; }',
    'sed -e "s|__REMOTE_URL__|$$OHT_OBS_REMOTE_URL|" -e "s|__HOST_LABEL__|$$OHT_OBS_HOST_LABEL|" '
    '-e "s|__AGENT_USER__|$$OHT_OBS_AGENT_USER|" /etc/prometheus/agent.template.yml > /tmp/agent.yml',
    'exec /bin/prometheus --agent --config.file=/tmp/agent.yml --storage.agent.path=/prometheus '
    '--storage.agent.retention.min-time=5m --storage.agent.retention.max-time=4h --web.listen-address=:9090',
]) + '\n'


def resource_services(repo: Path, labels: dict) -> dict:
    """QA-916 · 발생 노트북 자원 수집(--profile resources). infra/compose.obs-agent.yml 의 같은 이름 서비스와 맞춘다.
    obs-agent 가 default 네트워크에서 이름으로 긁고, targets-resources/on 이 대상을 연다(OHT_OBS_RESOURCES=on)."""
    common = {'pull_policy': '${OHT_OBS_PULL_POLICY:-missing}', 'profiles': ['resources'], 'restart': 'no',
              'logging': {'driver': 'json-file', 'options': {'max-size': '5m', 'max-file': '2'}}, 'labels': dict(labels)}
    return {
        'cadvisor': {
            'image': '${OHT_OBS_CADVISOR_IMAGE:-gcr.io/cadvisor/cadvisor:v0.52.1}', **common,
            'privileged': True, 'cgroup': 'host',
            'command': ['--docker_only=false', '--containerd=/var/run/containerd/containerd.sock', '--containerd-namespace=moby',
                        '--raw_cgroup_prefix_whitelist=/docker/', '--store_container_labels=false', '--housekeeping_interval=15s',
                        '--disable_metrics=advtcp,cpu_topology,cpuset,hugetlb,memory_numa,percpu,process,referenced_memory,'
                        'resctrl,sched,tcp,udp,disk,diskIO'],
            'volumes': ['/:/rootfs:ro', '/var/run/containerd:/var/run/containerd:ro', '/sys:/sys:ro',
                        '/var/lib/docker/:/var/lib/docker:ro'],
        },
        'node-exporter': {
            'image': '${OHT_OBS_NODE_EXPORTER_IMAGE:-prom/node-exporter:v1.8.2}', **common,
            'pid': 'host', 'command': ['--path.rootfs=/host'], 'volumes': ['/:/host:ro'],
        },
        'container-info': {
            'image': '${OHT_OBS_PYTHON_IMAGE:-python:3.12-slim}', **common,
            'command': ['python', '-I', '/app/container_info.py', '--port', '9188', '--docker-socket', '/var/run/docker.sock'],
            'environment': {'PYTHONDONTWRITEBYTECODE': '1'},
            'volumes': [
                {'type': 'bind', 'source': (repo / CONTAINER_INFO_REL).as_posix(), 'target': '/app/container_info.py',
                 'read_only': True},
                '/var/run/docker.sock:/var/run/docker.sock:ro',
            ],
        },
    }


def obs_compose(cfg: dict, root: Path, layout: dict) -> dict:
    """OPS-806 발생 노트북 관측 project. 기동은 사용자가 env 파일과 함께 `docker compose up` 으로 한다(이 도구는 띄우지 않음)."""
    repo = Path(cfg['repoRoot'])
    obs = layout['obs']
    labels = {'oht.qa915.namespace': cfg['namespace']}
    external = {f'agents-{g["id"]}': f'{g["project"]}_default' for g in layout['groups']}
    external['sim'] = f'{layout["simulator"]["project"]}_default'
    return {
        'name': obs['project'],
        'services': {
            'obs-agent': {
                'image': '${OHT_OBS_PROMETHEUS_IMAGE:-prom/prometheus:v3.13.5}',
                'pull_policy': 'never',
                'environment': {
                    'OHT_OBS_REMOTE_URL': '${OHT_OBS_REMOTE_URL:?set OHT_OBS_REMOTE_URL}',
                    'OHT_OBS_HOST_LABEL': '${OHT_OBS_HOST_LABEL:?set OHT_OBS_HOST_LABEL}',
                    'OHT_OBS_AGENT_USER': '${OHT_OBS_AGENT_USER:-agent}',
                },
                'entrypoint': ['/bin/sh', '-c'],
                'command': [OBS_AGENT_SCRIPT],
                'volumes': [
                    {'type': 'bind', 'source': (repo / OBS_TEMPLATE_REL).as_posix(),
                     'target': '/etc/prometheus/agent.template.yml', 'read_only': True},
                    {'type': 'bind', 'source': (root / obs['targetsDir']).as_posix(),
                     'target': '/etc/prometheus/targets', 'read_only': True},
                    {'type': 'bind', 'source': (repo / OBS_RESOURCES_REL).as_posix() + '/${OHT_OBS_RESOURCES:-off}',
                     'target': '/etc/prometheus/targets-resources', 'read_only': True},
                    # 이 compose 파일은 data/ 아래에 있어 상대 경로가 그 폴더 기준이 된다. 기본값도 절대 경로로 둔다.
                    {'type': 'bind', 'source': '${OHT_OBS_SECRETS_DIR:-' + (repo / OBS_SECRETS_REL).as_posix() + '}',
                     'target': '/etc/prometheus/secrets', 'read_only': True},
                    {'type': 'volume', 'source': 'wal', 'target': '/prometheus'},
                ],
                'extra_hosts': ['host.docker.internal:host-gateway'],
                'networks': ['default', *external],
                'logging': {'driver': 'json-file', 'options': {'max-size': '20m', 'max-file': '5'}},
                'restart': 'no',
                'labels': dict(labels),
            },
            'runner-exporter': {
                'image': cfg['simulatorImage'],
                'pull_policy': 'never',
                'command': ['python', '-I', '/app/runner_exporter.py', '--runner', 'http://simulator:8090',
                            '--port', str(RUNNER_EXPORTER_PORT)],
                'environment': {'PYTHONDONTWRITEBYTECODE': '1'},
                'volumes': [
                    {'type': 'bind', 'source': (repo / RUNNER_EXPORTER_REL).as_posix(),
                     'target': '/app/runner_exporter.py', 'read_only': True},
                ],
                'networks': ['default', 'sim'],
                'logging': {'driver': 'json-file', 'options': {'max-size': '5m', 'max-file': '2'}},
                'restart': 'no',
                'labels': dict(labels),
            },
            **resource_services(repo, labels),
        },
        'volumes': {'wal': {}},
        'networks': {key: {'external': True, 'name': name} for key, name in external.items()},
    }


def server_b_env(cfg: dict, root: Path, layout: dict) -> str:
    s = cfg['serverB']
    scratch = (root / layout['serverB']['scratch']).as_posix()
    lines = [
        f'# QA-915 PC B env for {SERVER_COMPOSE_REL}, project {layout["serverB"]["project"]}. Generated; do not edit.',
        '# Kafka and ClickHouse data stay in the project named volumes: on a Windows bind mount ClickHouse part rename',
        '# fails (OPS-809) and every Kafka write crosses the VM/Windows file share, slowing ACKs (BUF-306).',
        f'OHT_LB_BIND_IP={s["bindIp"]}',
        f'OHT_LB_PORT={s["lbPort"]}',
        f'OHT_LB_NGINX_IMAGE={s["nginxImage"]}',
        'OHT_LB_PULL_POLICY=never',
        'OHT_LB_RESOLVER=127.0.0.11',
        f'OHT_LB_KAFKA_HOST_PORT={s["kafkaHostPort"]}',
        f'OHT_LB_CLICKHOUSE_HOST_PORT={s["clickhouseHostPort"]}',
        f'SRV208_SCRATCH={scratch}',
        f'OHT_CLICKHOUSE_USER={s["clickhouseUser"]}',
        f'OHT_CLICKHOUSE_PASSWORD={s["clickhousePassword"]}',
    ]
    return '\n'.join(lines) + '\n'


def prepare(cfg: dict, now: str | None = None) -> Manifest:
    root = namespace_root(Path(cfg['localDataRoot']), cfg['namespace'])
    if root.exists() and any(root.iterdir()):
        raise ToolError('NAMESPACE_EXISTS', f'{root} already exists and is not empty; '
                        'use a new namespace instead of overwriting another test', root=root.as_posix())
    root.mkdir(parents=True, exist_ok=True)
    root = root.resolve()
    for sub in ('compose', 'runs', 'state/sim', 'state/agents', 'records'):
        (root / sub).mkdir(parents=True, exist_ok=True)

    layout = expected_layout(cfg, root)
    data = {
        'schemaVersion': MANIFEST_SCHEMA,
        'tool': TOOL_NAME,
        'toolVersion': __version__,
        'generatedAt': now or utc_now(),
        'config': cfg,
        **layout,
        'notes': [
            'Generating N service definitions is not a capacity result; start is gated by prestart checks and the memory gate.',
            'targetMode=local results are LOCAL_FUNCTIONAL_ONLY and never count as the two-PC check.',
        ],
    }

    template = None
    for group in data['groups']:
        for s in group['services']:
            if 'agentConf' in s:
                if template is None:
                    template = (Path(cfg['repoRoot']) / AGENT_CONF_REL).read_text(encoding='utf-8')
                conf = root / s['agentConf']
                conf.parent.mkdir(parents=True, exist_ok=True)
                extra = {'storage.max_chunks_up': str(agent_max_chunks_up(cfg))} if agent_max_chunks_up(cfg) else None
                conf.write_text(bundle.render(template, s['devices'], service_extra=extra), encoding='utf-8', newline='\n')
                s['sha256'] = sha256_file(conf)
        services = {s['service']: agent_service(cfg, root, s['device'], s.get('db'), s.get('buffer'),
                                                s.get('agentConf'), s.get('devices'), s['service'])
                    for s in group['services']}
        doc = {'name': group['project'], 'services': services}
        volumes = {f'{s["service"]}-{kind}': {} for s in group['services'] if 'devices' in s for kind in ('db', 'buffer')}
        volumes.update(runs_volume_section(cfg))
        if volumes:
            doc['volumes'] = volumes
        path = root / group['composeFile']
        path.write_text(yamlout.dumps(doc), encoding='utf-8', newline='\n')
        group['sha256'] = sha256_file(path)
    if data['simulator']:
        sim_path = root / data['simulator']['composeFile']
        sim_path.write_text(yamlout.dumps(simulator_compose(cfg, root, layout)), encoding='utf-8', newline='\n')
        data['simulator']['sha256'] = sha256_file(sim_path)
    if data['obs']:
        obs = data['obs']
        (root / obs['targetsDir']).mkdir(parents=True, exist_ok=True)
        lists = obs_targets(layout)
        for entry in obs['targets']:
            path = root / entry['file']
            path.write_text(yamlout.dumps(lists[entry['job']]), encoding='utf-8', newline='\n')
            entry['sha256'] = sha256_file(path)
        obs_path = root / obs['composeFile']
        obs_path.write_text(yamlout.dumps(obs_compose(cfg, root, layout)), encoding='utf-8', newline='\n')
        obs['sha256'] = sha256_file(obs_path)
    if data['serverB']:
        (root / data['serverB']['scratch']).mkdir(parents=True, exist_ok=True)
        env_path = root / data['serverB']['envFile']
        env_path.write_text(server_b_env(cfg, root, layout), encoding='utf-8', newline='\n')
        data['serverB']['sha256'] = sha256_file(env_path)

    manifest = Manifest(data, root / MANIFEST_NAME)
    manifest.validate(verify_hashes=True)
    manifest.write()
    return manifest
