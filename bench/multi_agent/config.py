"""`prepare --config` input: validation and derived names.

Everything a namespace needs is decided here once; later commands only read the manifest.
Unknown keys are rejected so a typo cannot silently fall back to a default.
"""
from __future__ import annotations

import json
from pathlib import Path
import re

from .errors import ToolError
from .netaddr import validate_port, validate_target

SCHEMA_VERSION = 1
VEHICLES_MIN, VEHICLES_MAX = 1, 2000
# 묶음 agent(devicesPerAgent > 1, COL-108 시험 호스트 묶음)는 컨테이너 수가 대수/묶음이라 더 큰 대수를 허용한다.
# 장비 ID 가 4자리(PREFIX-0001)라 9999 가 상한이다.
BUNDLED_VEHICLES_MAX = 9999
DEVICES_PER_AGENT_MAX = 500
SIM_WORKERS_MAX = 64            # bench/sim/runner.py WORKERS_MAX. 0 = ohtsim 자동(코어 수)
COMPRESS_MODES = ('', 'gzip')     # agent http output compress (agent/fluent-bit/fluent-bit.conf ${OHT_AGENT_COMPRESS})
# QA-916: runs/ 위치. bind = data/scratch 폴더(기본), volume = Docker named volume(대수가 많을 때). runsstore.py 참고
RUNS_STORAGE = ('bind', 'volume')
GROUP_SIZE_MAX = 200          # design initial value (Docker bridge guidance), not a verified optimum
BATCH_SIZE_MAX = 100
MEM_LIMIT_MIN = 16 * 1024 * 1024
DURATION_MIN, DURATION_MAX = 10, 6 * 3600   # same bounds as bench/sim/runner.py
PROFILES = ('peak', 'daily', 'idle')
LOG_LEVELS = ('error', 'warn', 'info', 'debug')
ROLES = ('a', 'b', 'both')
MODES = ('lan', 'local')
NAMESPACE_RE = re.compile(r'^[a-z0-9][a-z0-9-]{1,23}$')
PREFIX_RE = re.compile(r'^[A-Za-z0-9][A-Za-z0-9_-]{0,11}$')
SIZE_RE = re.compile(r'^\s*(\d+)\s*([kmgt]?)(i?b?)\s*$', re.IGNORECASE)
DEFAULT_AGENT_IMAGE = 'fluent/fluent-bit:5.2.0'
DEFAULT_SIM_IMAGE = 'python:3.12-slim'
DEFAULT_NGINX_IMAGE = 'nginx:1.28.0-alpine'
REPO_MARKERS = ('agent/fluent-bit/fluent-bit.conf', 'bench/sim/runner.py', 'infra/compose.lb.scale.yml',
                # OPS-806: 관측 compose(compose/obs.yml)가 읽기 전용으로 마운트하는 파일
                'infra/observability/prometheus/agent.yml', 'bench/obs/runner_exporter.py')

DEFAULT_OHTSIM_DIR = 'oht-log-simulator'   # data/oht-log-simulator/{ohtsim.pyz, map/}  (generator python)
# QA-916 2026-11-03: Rust 이식판 ohtsim-rs(Python 판과 같은 옵션). 묶음 zip 안 폴더 이름 그대로
# data/ohtsim-rs/{bin/ohtsim-linux, bin/ohtsim.exe, map/}. 컨테이너(Linux)에서는 bin/ohtsim-linux 를 쓴다(exe 는 Windows 수동 실행용).
DEFAULT_OHTSIM_RS_DIR = 'ohtsim-rs'
GENERATORS = ('rust', 'python')
GENERATOR_BIN = {'rust': 'bin/ohtsim-linux', 'python': 'ohtsim.pyz'}   # ohtsimHome 기준 상대 경로(존재 검사 · 컨테이너 마운트)
# Fluent Bit [SERVICE] storage.max_chunks_up(프로세스 전체의 메모리 청크 상한, 기본 128). 묶음 agent 에서 장비가 많으면 보낼
# 청크를 못 올려 장비가 하나씩 송신에서 빠진다(docs/known-issues/fluent-bit-max-chunks-up.md). 0 = 설정하지 않음(Fluent Bit 기본).
MAX_CHUNKS_UP_MAX = 100_000

TOP_KEYS = {
    'schemaVersion', 'namespace', 'role', 'vehicles', 'devicePrefix', 'targetMode', 'targetHost', 'targetPort',
    'targetNetworkConfirmed', 'localDataRoot', 'repoRoot', 'groupSize', 'startBatchSize', 'batchTimeoutSec',
    'agentMemoryLimit', 'diskFreeFloor', 'durationSec', 'drainTimeoutSec', 'seed', 'profile', 'extraEvents',
    'useMap', 'continuous', 'retainHours', 'agentImage', 'simulatorImage', 'agentLogLevel', 'simHostPort', 'ohtsimHome', 'serverB',
    'devicesPerAgent', 'agentCompress', 'simWorkers', 'runsStorage', 'generator', 'agentMaxChunksUp',
}
SERVER_B_KEYS = {'bindIp', 'kafkaHostPort', 'clickhouseHostPort', 'clickhouseUser', 'clickhousePassword', 'nginxImage'}


def parse_size(value, name: str) -> int:
    """'64m' → 67108864. Docker style: k/m/g/t are powers of 1024."""
    if isinstance(value, bool):
        raise ToolError('INVALID_CONFIG', f'{name}: size must be a string like 64m or an integer byte count')
    if isinstance(value, int):
        if value < 0:
            raise ToolError('INVALID_CONFIG', f'{name}: size must not be negative')
        return value
    m = SIZE_RE.match(str(value))
    if not m:
        raise ToolError('INVALID_CONFIG', f'{name}: size must look like 512m, 2g or 1048576')
    units = {'': 1, 'k': 1024, 'm': 1024 ** 2, 'g': 1024 ** 3, 't': 1024 ** 4}
    return int(m.group(1)) * units[m.group(2).lower()]


def format_size(num: int) -> str:
    for unit in ('b', 'k', 'm', 'g', 't'):
        if num % 1024 or unit == 't':
            return f'{num}{unit if unit != "b" else ""}'
        num //= 1024
    return str(num)


def device_ids(prefix: str, vehicles: int) -> list[str]:
    """Same rule as the generator / runner: PREFIX-0001 … PREFIX-NNNN (4 digits, 1-based)."""
    return [f'{prefix}-{i:04d}' for i in range(1, vehicles + 1)]


def _int(cfg, name, low, high, default=None):
    value = cfg.get(name, default)
    if isinstance(value, bool) or not isinstance(value, int) or not low <= value <= high:
        raise ToolError('INVALID_CONFIG', f'{name}: integer {low}..{high} required')
    return value


def _bool(cfg, name, default):
    value = cfg.get(name, default)
    if not isinstance(value, bool):
        raise ToolError('INVALID_CONFIG', f'{name}: true or false')
    return value


def _str(cfg, name, default=None, choices=None):
    value = cfg.get(name, default)
    if not isinstance(value, str) or not value:
        raise ToolError('INVALID_CONFIG', f'{name}: non-empty string required')
    if choices and value not in choices:
        raise ToolError('INVALID_CONFIG', f'{name}: one of {" · ".join(choices)}')
    return value


def default_repo_root() -> Path:
    return Path(__file__).resolve().parents[2]


def devices_per_agent(cfg: dict) -> int:
    """1 for manifests prepared before bundling existed (the key is absent there)."""
    return cfg.get('devicesPerAgent', 1)


def runs_storage(cfg: dict) -> str:
    """'bind' for manifests prepared before QA-916 (the key is absent there)."""
    return cfg.get('runsStorage', 'bind')


def generator(cfg: dict) -> str:
    """'python' for manifests prepared before the Rust generator existed (the key is absent there)."""
    return cfg.get('generator', 'python')


def generator_path(cfg: dict) -> Path:
    """Executable the runner container starts: <ohtsimHome>/bin/ohtsim-linux (rust) or <ohtsimHome>/ohtsim.pyz (python)."""
    return Path(cfg['ohtsimHome']) / GENERATOR_BIN[generator(cfg)]


def agent_max_chunks_up(cfg: dict) -> int:
    """0 = leave the Fluent Bit default (128) alone."""
    return cfg.get('agentMaxChunksUp', 0)


def vehicles_max(per_agent: int) -> int:
    return VEHICLES_MAX if per_agent == 1 else BUNDLED_VEHICLES_MAX


def recheck(cfg: dict) -> None:
    """Cheap re-validation of a normalized config read back from a manifest (tamper guard)."""
    try:
        per_agent = devices_per_agent(cfg)
        if isinstance(per_agent, bool) or not isinstance(per_agent, int) \
                or not 1 <= per_agent <= DEVICES_PER_AGENT_MAX or cfg.get('agentCompress', '') not in COMPRESS_MODES \
                or isinstance(cfg.get('simWorkers', 1), bool) or not isinstance(cfg.get('simWorkers', 1), int) \
                or not 0 <= cfg.get('simWorkers', 1) <= SIM_WORKERS_MAX or runs_storage(cfg) not in RUNS_STORAGE                 or (runs_storage(cfg) == 'volume' and cfg.get('role') == 'b'):
            raise ToolError('MANIFEST_INVALID', 'manifest config violates the prepare rules')
        if cfg['schemaVersion'] != SCHEMA_VERSION or not NAMESPACE_RE.match(cfg['namespace']) \
                or cfg['role'] not in ROLES or not VEHICLES_MIN <= cfg['vehicles'] <= vehicles_max(per_agent) \
                or not PREFIX_RE.match(cfg['devicePrefix']) or not 1 <= cfg['groupSize'] <= GROUP_SIZE_MAX \
                or not 1 <= cfg['startBatchSize'] <= BATCH_SIZE_MAX or cfg['targetMode'] not in MODES \
                or not Path(cfg['localDataRoot']).is_absolute() or Path(cfg['localDataRoot']).name != 'data' \
                or not isinstance(cfg['agentMemoryLimitBytes'], int) or cfg['agentMemoryLimitBytes'] < MEM_LIMIT_MIN:
            raise ToolError('MANIFEST_INVALID', 'manifest config violates the prepare rules')
        validate_target(cfg['targetHost'], cfg['targetMode'], cfg.get('targetNetworkConfirmed'))
        validate_port(cfg['targetPort'], 'targetPort')
        if (cfg['serverB'] is None) != (cfg['role'] == 'a'):
            raise ToolError('MANIFEST_INVALID', 'manifest serverB section does not match role')
    except (KeyError, TypeError):
        raise ToolError('MANIFEST_INVALID', 'manifest config is missing fields') from None


def load_config(path: Path) -> dict:
    try:
        raw = json.loads(Path(path).read_text(encoding='utf-8'))
    except OSError as e:
        raise ToolError('CONFIG_UNREADABLE', f'cannot read config: {e}') from None
    except ValueError as e:
        raise ToolError('INVALID_CONFIG', f'config is not JSON: {e}') from None
    return normalize(raw)


def normalize(raw) -> dict:
    """Validate and fill defaults. Returns a plain dict that is stored verbatim in the manifest."""
    if not isinstance(raw, dict):
        raise ToolError('INVALID_CONFIG', 'config must be a JSON object')
    unknown = sorted(set(raw) - TOP_KEYS)
    if unknown:
        raise ToolError('INVALID_CONFIG', 'unknown keys: ' + ', '.join(unknown))
    if raw.get('schemaVersion') != SCHEMA_VERSION:
        raise ToolError('INVALID_CONFIG', f'schemaVersion must be {SCHEMA_VERSION}')

    namespace = _str(raw, 'namespace')
    if not NAMESPACE_RE.match(namespace):
        raise ToolError('INVALID_CONFIG', 'namespace: 2..24 chars of a-z 0-9 - starting with a letter or digit')
    role = _str(raw, 'role', 'a', ROLES)
    per_agent = _int(raw, 'devicesPerAgent', 1, DEVICES_PER_AGENT_MAX, 1)
    vehicles = _int(raw, 'vehicles', VEHICLES_MIN, vehicles_max(per_agent))
    compress = raw.get('agentCompress', '')
    sim_workers = _int(raw, 'simWorkers', 0, SIM_WORKERS_MAX, 1)
    if compress not in COMPRESS_MODES:
        raise ToolError('INVALID_CONFIG', 'agentCompress: "" (identity) or "gzip"')
    storage = _str(raw, 'runsStorage', 'bind', RUNS_STORAGE)
    if storage == 'volume' and role == 'b':
        raise ToolError('INVALID_CONFIG', 'runsStorage volume is a PC A setting (role a or both)')
    gen = _str(raw, 'generator', 'rust', GENERATORS)
    max_chunks_up = _int(raw, 'agentMaxChunksUp', 0, MAX_CHUNKS_UP_MAX, 0)
    prefix = _str(raw, 'devicePrefix', 'OHT')
    if not PREFIX_RE.match(prefix):
        raise ToolError('INVALID_CONFIG', 'devicePrefix: 1..12 chars of A-Z a-z 0-9 _ - starting alphanumeric')
    mode = _str(raw, 'targetMode', 'lan', MODES)
    confirmed = raw.get('targetNetworkConfirmed')
    if confirmed is not None and (not isinstance(confirmed, str) or not confirmed.strip()):
        raise ToolError('INVALID_CONFIG', 'targetNetworkConfirmed must be a non-empty note when given')
    target_host = validate_target(_str(raw, 'targetHost'), mode, confirmed)
    target_port = validate_port(raw.get('targetPort'), 'targetPort')

    data_root = Path(_str(raw, 'localDataRoot'))
    if not data_root.is_absolute():
        raise ToolError('INVALID_CONFIG', 'localDataRoot must be an absolute path')
    data_root = data_root.resolve()
    if data_root.name != 'data' or not data_root.is_dir():
        raise ToolError('INVALID_CONFIG', f'localDataRoot must be an existing directory named data: {data_root}')

    repo_root = Path(raw['repoRoot']).resolve() if raw.get('repoRoot') else default_repo_root()
    missing = [m for m in REPO_MARKERS if not (repo_root / m).is_file()]
    if missing:
        raise ToolError('INVALID_CONFIG', f'repoRoot {repo_root} lacks: {", ".join(missing)}')

    default_home = DEFAULT_OHTSIM_RS_DIR if gen == 'rust' else DEFAULT_OHTSIM_DIR
    ohtsim_home = Path(raw['ohtsimHome']).resolve() if raw.get('ohtsimHome') else data_root / default_home
    if data_root not in ohtsim_home.parents and ohtsim_home != data_root:
        raise ToolError('INVALID_CONFIG', 'ohtsimHome must be under localDataRoot (confidential generator stays in data/)')

    group_size = _int(raw, 'groupSize', 1, GROUP_SIZE_MAX, 200)
    batch_size = _int(raw, 'startBatchSize', 1, BATCH_SIZE_MAX, 25)
    batch_timeout = _int(raw, 'batchTimeoutSec', 5, 600, 60)
    if 'agentMemoryLimit' not in raw:
        raise ToolError('INVALID_CONFIG', 'agentMemoryLimit is required (per-agent mem_limit, e.g. 64m)')
    mem_limit = parse_size(raw['agentMemoryLimit'], 'agentMemoryLimit')
    if mem_limit < MEM_LIMIT_MIN:
        raise ToolError('INVALID_CONFIG', 'agentMemoryLimit must be at least 16m')
    if 'diskFreeFloor' not in raw:
        raise ToolError('INVALID_CONFIG', 'diskFreeFloor is required (minimum free bytes before start, e.g. 20g)')
    disk_floor = parse_size(raw['diskFreeFloor'], 'diskFreeFloor')
    if 'durationSec' not in raw:
        raise ToolError('INVALID_CONFIG', 'durationSec is required')
    duration = _int(raw, 'durationSec', DURATION_MIN, DURATION_MAX)
    if 'drainTimeoutSec' not in raw:
        raise ToolError('INVALID_CONFIG', 'drainTimeoutSec is required')
    drain = _int(raw, 'drainTimeoutSec', 1, 86400)
    seed = _int(raw, 'seed', 0, 2 ** 31 - 1, 1)
    profile = _str(raw, 'profile', 'peak', PROFILES)
    sim_port = _int(raw, 'simHostPort', 1024, 65535, 18190)

    server_raw = raw.get('serverB') or {}
    if not isinstance(server_raw, dict):
        raise ToolError('INVALID_CONFIG', 'serverB must be an object')
    unknown = sorted(set(server_raw) - SERVER_B_KEYS)
    if unknown:
        raise ToolError('INVALID_CONFIG', 'serverB unknown keys: ' + ', '.join(unknown))
    server = None
    if role in ('b', 'both'):
        # The bind address must also be a real local NIC address; `server-b preflight` proves it can be bound.
        bind_ip = validate_target(_str(server_raw, 'bindIp'), 'lan', confirmed, what='serverB.bindIp')
        kafka_port = _int(server_raw, 'kafkaHostPort', 1024, 65535, 19392)
        ch_port = _int(server_raw, 'clickhouseHostPort', 1024, 65535, 18423)
        ports = {'targetPort': target_port, 'serverB.kafkaHostPort': kafka_port, 'serverB.clickhouseHostPort': ch_port}
        if role == 'both':
            ports['simHostPort'] = sim_port
        if len(set(ports.values())) != len(ports):
            raise ToolError('INVALID_CONFIG', f'host ports must differ: {ports}')
        server = {
            'bindIp': bind_ip,
            'lbPort': target_port,
            'kafkaHostPort': kafka_port,
            'clickhouseHostPort': ch_port,
            'clickhouseUser': _str(server_raw, 'clickhouseUser', 'oht'),
            'clickhousePassword': _str(server_raw, 'clickhousePassword', 'oht_local_dev'),
            'nginxImage': _str(server_raw, 'nginxImage', DEFAULT_NGINX_IMAGE),
        }
    elif server_raw:
        raise ToolError('INVALID_CONFIG', 'serverB is only used with role b or both')

    return {
        'schemaVersion': SCHEMA_VERSION,
        'namespace': namespace,
        'role': role,
        'vehicles': vehicles,
        'devicesPerAgent': per_agent,
        'agentCompress': compress,
        'simWorkers': sim_workers,
        'runsStorage': storage,
        'generator': gen,
        'agentMaxChunksUp': max_chunks_up,
        'devicePrefix': prefix,
        'targetMode': mode,
        'targetHost': target_host,
        'targetPort': target_port,
        'targetNetworkConfirmed': confirmed.strip() if isinstance(confirmed, str) else None,
        'localDataRoot': data_root.as_posix(),
        'repoRoot': repo_root.as_posix(),
        'ohtsimHome': ohtsim_home.as_posix(),
        'groupSize': group_size,
        'startBatchSize': batch_size,
        'batchTimeoutSec': batch_timeout,
        'agentMemoryLimit': format_size(mem_limit),
        'agentMemoryLimitBytes': mem_limit,
        'diskFreeFloorBytes': disk_floor,
        'durationSec': duration,
        'drainTimeoutSec': drain,
        'seed': seed,
        'profile': profile,
        'extraEvents': _bool(raw, 'extraEvents', True),
        'useMap': _bool(raw, 'useMap', False),
        # 2026-11-12 연속 발생: 정지할 때까지(최대 durationSec) 발생하고 retainHours 보다 오래된 파일을 지운다.
        # 파일이 지워지므로 source-manifest · verify 대상이 아니다(purge 는 source-manifest 없이 지운다).
        'continuous': _bool(raw, 'continuous', False),
        'retainHours': _int(raw, 'retainHours', 0, 24, 0),
        'agentImage': _str(raw, 'agentImage', DEFAULT_AGENT_IMAGE),
        'simulatorImage': _str(raw, 'simulatorImage', DEFAULT_SIM_IMAGE),
        'agentLogLevel': _str(raw, 'agentLogLevel', 'info', LOG_LEVELS),
        'simHostPort': sim_port,
        'serverB': server,
    }
