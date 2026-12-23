#!/usr/bin/env python3
"""CHORE-1114 · ② 실험의 "실제 구성"을 보관본에서 복원한다. 표준 라이브러리만 쓴다.

왜: 실험 계획은 사람이 자유롭게 쓰는 문서라 형식이 없다. 대신 기계가 "실제로 무엇이 어디에 떠 있었고, 설정값이 얼마였는지"를
    Prometheus 가 이미 알고 있는 것에서 꺼내 둔다. AI 는 계획(의도)과 이 스냅샷(실제)을 대조한다.

무엇을 복원하나:
- hosts      host 라벨 → 수집 job 별 대상 수 · backend 역할(ingest · store · api)
- services   host → 서비스 이름별 컨테이너 수 (oht_container_info, 구간의 절반 이상 떠 있던 것만. 끝 번호는 떼고 센다)
- knobs      지표로 노출된 설정값(store 소비자 수 · poll 크기 · INSERT 자리 · ingest 유입 상한 · 토픽 파티션 수 …)
- generator  발생기 PC 별 장비 수 · agent 수 · 실행 구간
- env        (선택) --env-file 로 준 env 파일의 OHT_* 키. 비밀번호 · 토큰 · 계정 이름이 들어간 키는 뺀다.

한계: 지표로 노출되지 않은 설정(예: store 묶음 행 수 · linger)은 여기서 알 수 없다. 그런 값은 계획 문서와 --env-file 이 근거다.
"""
from __future__ import annotations

import json
import re
from pathlib import Path

import series as sx

KNOBS = [   # (이름, 설명, spec, 쓸 통계)
    ('store_workers', 'store 소비자(워커) 수', {'metric': 'oht_pipeline_workers', 'by': ['host']}, 'last'),
    ('store_max_poll_records', '소비자 하나가 한 번에 가져오는 최대 행', {'metric': 'oht_pipeline_max_poll_records', 'by': ['host']}, 'last'),
    ('store_insert_capacity', 'store 동시 INSERT 자리(writer) 수', {'metric': 'oht_store_insert_capacity', 'by': ['host']}, 'last'),
    ('ingest_inflight_limit_requests', 'ingest 동시 요청 상한', {'metric': 'oht_ingest_inflight_limit_requests', 'by': ['host']}, 'last'),
    ('ingest_inflight_limit_bytes', 'ingest 처리 중 바이트 상한', {'metric': 'oht_ingest_inflight_limit_bytes', 'by': ['host']}, 'last'),
    ('query_inflight_limit', '조회 API 동시 질의 상한', {'metric': 'oht_query_inflight_limit', 'by': ['host']}, 'last'),
    ('kafka_topic_partitions', 'Kafka 토픽 파티션 수', {'metric': 'kafka_topic_partitions', 'by': ['host', 'topic'], 'combine': 'max'}, 'last'),
    ('kafka_brokers', 'Kafka 브로커 수', {'metric': 'kafka_brokers', 'by': ['host'], 'combine': 'max'}, 'last'),
    ('db_merge_pool_size', 'ClickHouse 병합 풀 크기', {'metric': 'ClickHouseMetrics_BackgroundMergesAndMutationsPoolSize', 'by': ['host']}, 'last'),
    ('host_cpu_cores', 'PC 논리 코어 수', {'metric': 'node_cpu_seconds_total', 'by': ['host'], 'where': {'mode': 'idle'}, 'combine': 'count'}, 'max'),
    ('host_mem_total_gib', 'PC(VM) 메모리 GiB', {'metric': 'node_memory_MemTotal_bytes', 'by': ['host'], 'scale': 1 / 2 ** 30}, 'last'),
]
SECRET_KEY_RE = re.compile(r'PASS|SECRET|TOKEN|KEY|USER|CRED', re.I)
ENV_KEY_RE = re.compile(r'^OHT_[A-Z0-9_]+$')


def _try(archive: Path, spec: dict, window) -> list[dict]:
    try:
        return sx.group_stats(archive, spec, window)
    except sx.SeriesError:
        return []


def read_env(path: Path) -> dict[str, str]:
    """env 파일에서 OHT_* 키만. 비밀로 보이는 키 이름은 값째로 버린다."""
    out = {}
    for raw in Path(path).read_text(encoding='utf-8', errors='replace').splitlines():
        line = raw.strip()
        if not line or line.startswith('#') or '=' not in line:
            continue
        key, value = line.split('=', 1)
        key = key.strip()
        if ENV_KEY_RE.match(key) and not SECRET_KEY_RE.search(key):
            out[key] = value.strip()
    return out


def build(archive: Path, window: tuple[float, float] | None = None, env_files: list[Path] | None = None) -> dict:
    archive = Path(archive)
    hosts: dict[str, dict] = {}
    for row in _try(archive, {'metric': 'up', 'by': ['host', 'job'], 'combine': 'count'}, window):
        h = hosts.setdefault(row['group']['host'], {'jobs': {}, 'roles': []})
        h['jobs'][row['group']['job']] = int(row['max'])
    for row in _try(archive, {'metric': 'up', 'by': ['host', 'role'], 'where': {'job': 'oht-backend'}, 'combine': 'count'}, window):
        role = row['group']['role']
        if role:
            hosts.setdefault(row['group']['host'], {'jobs': {}, 'roles': []})['roles'].append(role)

    services: dict[str, dict[str, int]] = {}
    rows = _try(archive, {'metric': 'oht_container_info', 'by': ['host', 'service'], 'combine': 'count'}, window)
    longest = max((r['n'] for r in rows), default=0)
    for r in rows:
        g = r['group']
        if r['n'] * 2 >= longest and g['service']:
            services.setdefault(g['host'], {})[g['service']] = int(r['max'])
    services = {h: dict(sorted(v.items())) for h, v in sorted(services.items())}

    knobs = {}
    for name, title, spec, stat in KNOBS:
        values = {r['key']: r[stat] for r in _try(archive, spec, window)}
        if values:
            knobs[name] = {'title': title, 'values': values}

    gen_hosts: dict[str, dict] = {}
    for r in _try(archive, {'metric': 'oht_sim_vehicles', 'by': ['host'], 'combine': 'max'}, window):
        gen_hosts.setdefault(r['key'], {})['vehicles'] = int(r['max'])
    for r in _try(archive, {'metric': 'up', 'by': ['host'], 'where': {'job': 'fluentbit'}, 'combine': 'count'}, window):
        gen_hosts.setdefault(r['key'], {})['agents'] = int(r['max'])
    runs = []
    runs_path = archive / 'runs.json'
    if runs_path.exists():
        runs = json.loads(runs_path.read_text(encoding='utf-8'))
        runs = runs.get('runs', runs) if isinstance(runs, dict) else runs
        for run in runs:
            gen_hosts.setdefault(run.get('host', ''), {})['seconds'] = run.get('seconds')
    generator = {'hosts': gen_hosts, 'vehicles': sum(h.get('vehicles', 0) for h in gen_hosts.values()), 'runs': runs}

    snap = {'tool': 'ai_loop.snapshot', 'version': 1, 'archive': archive.name, 'hosts': dict(sorted(hosts.items())),
            'services': services, 'knobs': knobs, 'generator': generator}
    if env_files:
        snap['env'] = {Path(p).name: read_env(Path(p)) for p in env_files}
    return snap


def _flat(snap: dict) -> dict[str, object]:
    """비교용 평탄화: 'knobs.store_max_poll_records.dist-app' → 15000."""
    flat: dict[str, object] = {}
    for name, knob in (snap.get('knobs') or {}).items():
        for key, value in knob['values'].items():
            flat[f'knobs.{name}.{key}'] = value
    for host, items in (snap.get('services') or {}).items():
        for name, count in items.items():
            flat[f'services.{host}.{name}'] = count
    for host, info in (snap.get('hosts') or {}).items():
        flat[f'hosts.{host}.roles'] = ', '.join(sorted(info.get('roles', [])))
    for host, info in ((snap.get('generator') or {}).get('hosts') or {}).items():
        for key in ('vehicles', 'agents', 'seconds'):
            if key in info:
                flat[f'generator.{host}.{key}'] = info[key]
    for name, env in (snap.get('env') or {}).items():
        for key, value in env.items():
            flat[f'env.{name}.{key}'] = value
    return flat


def diff(base: dict | None, cur: dict) -> list[dict]:
    """직전 회차와 달라진 실제 구성. [{'path', 'before', 'after'}] — 사람이 계획에 적지 않은 변화도 여기에 잡힌다."""
    if not base:
        return []
    a, b = _flat(base), _flat(cur)
    out = []
    for path in sorted(set(a) | set(b)):
        if a.get(path) != b.get(path):
            out.append({'path': path, 'before': a.get(path), 'after': b.get(path)})
    return out
