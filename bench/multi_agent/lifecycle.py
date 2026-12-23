"""`start` / `status` / `stop` / `measure` for PC A: only the projects and containers named in the manifest.

start: mandatory prestart checks (files, images, disk floor, Docker, current VM usage ≤ 70 %) →
       stage evidence requirement (> PILOT_MAX agents need `--evidence`/`--per-agent`) → serial
       batches of `docker compose up -d --no-build --pull never <services>`, each gated by the
       memory projection and confirmed with `docker inspect` (Running, RestartCount, OOMKilled).
       A failed or gated batch stops the sequence; the record lists started / failed / notStarted
       and the resume command. Partial starts are never reported as success.
measure: samples VM meminfo + agent `docker stats` over time into an evidence record that the next
       stage passes to `start --evidence`.
stop:  `docker compose stop` only. No down, no volume removal, no prune (the one exception is the explicit
       `runs-volume remove`, runsstore.remove_volume).
"""
from __future__ import annotations

import datetime as dt
import json
from pathlib import Path
import time

from . import resources, runsstore
from .errors import ToolError
from .lock import NamespaceLock
from .manifest import Manifest, service_devices
from .prepare import AGENT_CONF_REL, RUNNER_REL, chunked


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec='seconds').replace('+00:00', 'Z')


def write_record(manifest: Manifest, kind: str, record: dict) -> str:
    stamp = utc_now().replace(':', '').replace('-', '')
    path = manifest.records_dir / f'{kind}-{stamp}.json'
    manifest.records_dir.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(record, ensure_ascii=False, indent=2), encoding='utf-8')
    latest = manifest.records_dir / f'latest-{kind}.json'
    latest.write_text(json.dumps(record, ensure_ascii=False, indent=2), encoding='utf-8')
    return path.as_posix()


def validate_batch_size(value, manifest: Manifest | None = None) -> int:
    from .config import BATCH_SIZE_MAX
    if value is None:
        return manifest.config['startBatchSize'] if manifest else 25
    if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= BATCH_SIZE_MAX:
        raise ToolError('INVALID_ARGS', f'--batch-size must be an integer 1..{BATCH_SIZE_MAX}, got {value!r}')
    return value


def plan_batches(manifest: Manifest, devices=None, batch_size=None) -> list[dict]:
    """Batches never cross a group (= Compose project) boundary."""
    size = validate_batch_size(batch_size, manifest)
    services = manifest.services(devices)
    batches = []
    for group in manifest.groups:
        members = [s for s in services if s['group'] == group['id']]
        for chunk in chunked(members, size):
            batches.append({'group': group['id'], 'project': group['project'], 'composeFile': group['composeFile'],
                            'services': chunk})
    return batches


def wait_running(docker, containers: list[str], timeout: float, sleep=time.sleep, clock=time.monotonic) -> dict:
    deadline = clock() + timeout
    states = {}
    while True:
        states = docker.inspect(containers)
        pending = [c for c in containers if not (states.get(c) and states[c]['running'])]
        bad = [c for c in containers if states.get(c) and (states[c]['restartCount'] > 0 or states[c]['oomKilled'])]
        if (not pending) or bad or clock() >= deadline:
            break
        sleep(1)
    return states


def classify_batch(containers: list[str], states: dict) -> tuple[list[str], list[dict]]:
    ok, failed = [], []
    for c in containers:
        s = states.get(c)
        if s and s['running'] and s['restartCount'] == 0 and not s['oomKilled']:
            ok.append(c)
        else:
            failed.append({'container': c, 'state': s, 'reason': 'MISSING' if s is None else
                           ('OOM_KILLED' if s['oomKilled'] else ('RESTARTED' if s['restartCount'] else 'NOT_RUNNING'))})
    return ok, failed


# ── measurement helpers ────────────────────────────────────────────────────────────────────────

def vm_sample(docker, manifest: Manifest, running_containers: list[str]) -> dict:
    """One point sample: VM meminfo + stats of the running agents of this namespace."""
    mem = resources.parse_meminfo(docker.meminfo(manifest.config['simulatorImage']))
    if mem['used'] == resources.NOT_MEASURED:
        raise ToolError('VM_NOT_MEASURED', '/proc/meminfo of the Docker VM could not be read')
    stats = docker.stats(running_containers) if running_containers else {}
    values = [v for v in stats.values() if isinstance(v, int)]
    return {'vmTotal': mem['total'], 'vmUsed': mem['used'], 'containerSum': sum(values),
            'containerMax': max(values) if values else 0, 'running': len(running_containers),
            'sampled': len(values)}


def load_evidence(paths, manifest: Manifest | None = None) -> list[dict]:
    """With a manifest, evidence measured with a different bundle size (devicesPerAgent) is refused:
    per-agent cost and the fixed baseline of a 1-device agent say nothing about a 100-device agent."""
    out = []
    for p in paths or []:
        try:
            record = json.loads(Path(p).read_text(encoding='utf-8'))
            out.append(resources.validate_evidence(record, str(p)))
        except (OSError, ValueError) as e:
            raise ToolError('INVALID_EVIDENCE', f'cannot use evidence {p}: {e}') from None
        if manifest is not None and out[-1].get('devicesPerAgent', 1) != manifest.devices_per_agent:
            raise ToolError('EVIDENCE_MISMATCH', f'evidence {p} was measured with devicesPerAgent='
                            f'{out[-1].get("devicesPerAgent", 1)}, this namespace uses {manifest.devices_per_agent}; '
                            'measure this bundle size (pilot or --per-agent) instead')
    return out


def running_agents(manifest: Manifest, docker) -> list[str]:
    containers = [s['container'] for s in manifest.services()]
    states = docker.inspect(containers) if containers else {}
    return [c for c in containers if states.get(c) and states[c]['running']]


def prestart_checks(manifest: Manifest, docker, next_total: int) -> dict:
    """Mandatory before any `up`: paths, images, disk floor, Docker, current VM usage. Raises on failure."""
    from .preflight import check
    cfg = manifest.config
    repo = Path(cfg['repoRoot'])
    checks = [check('agent_conf_present', (repo / AGENT_CONF_REL).is_file(), path=AGENT_CONF_REL),
              check('runner_present', (repo / RUNNER_REL).is_file(), path=RUNNER_REL)]
    for key in ('agentImage', 'simulatorImage'):
        image_id = docker.image_id(cfg[key])
        checks.append(check(f'image_{key}', image_id is not None, image=cfg[key], id=image_id))
    checks.extend(runsstore.disk_checks(manifest, docker))
    if runsstore.is_volume(manifest):
        checks.append(runsstore.volume_check(manifest, docker))
    sample = None
    try:
        info = docker.info()
        checks.append(check('docker_linux', info.get('osType') == 'linux', **info))
        sample = vm_sample(docker, manifest, running_agents(manifest, docker))
        ratio = round(sample['vmUsed'] / sample['vmTotal'], 4)
        checks.append(check('vm_usage_below_threshold', ratio <= resources.THRESHOLD, currentRatio=ratio,
                            threshold=resources.THRESHOLD, **sample))
    except ToolError as e:
        checks.append(check('vm_usage_below_threshold', False, error=str(e), vmUsed=resources.NOT_MEASURED))
    failed = [c['name'] for c in checks if not c['ok']]
    if failed:
        raise ToolError('PRESTART_FAILED', 'prestart checks failed: ' + ', '.join(failed), checks=checks)
    return {'checks': checks, 'sample': sample, 'nextTotal': next_total}


def start_agents(manifest: Manifest, docker, devices=None, batch_size=None, evidence=None, per_agent=None,
                 sleep=time.sleep, clock=time.monotonic) -> dict:
    """Must be called with the namespace lock held (see `start`)."""
    cfg = manifest.config
    batches = plan_batches(manifest, devices, batch_size)
    evidence = evidence or []
    if runsstore.is_volume(manifest):
        runsstore.require_volume(manifest, docker)
    already_running = running_agents(manifest, docker)
    requested = [s['container'] for b in batches for s in b['services']]
    total_after_all = len(set(already_running) | set(requested))
    operator_per_agent = per_agent
    per_agent_value, sources = resources.per_agent_estimate(evidence, operator_per_agent, None)
    if total_after_all > resources.PILOT_MAX and per_agent_value is None:
        raise ToolError('STAGE_EVIDENCE_REQUIRED',
                        f'{total_after_all} agents exceed the pilot size {resources.PILOT_MAX}; pass --evidence '
                        '<records/evidence-*.json from the previous stage (normal and retry)> or an operator-declared '
                        'peak with --per-agent. Measured 3 -> 10 -> 100 evidence is the only basis for a larger stage')
    pre = prestart_checks(manifest, docker, total_after_all)
    first = pre['sample']
    baseline_fixed = max(first['vmUsed'] - first['containerSum'], resources.fixed_floor(evidence) or 0)
    inrun = {'containerPeak': first['containerMax'] or None, 'vmIncrementPerAgent': None}
    record = {'command': 'start', 'namespace': manifest.namespace, 'startedAt': utc_now(), 'requested': devices,
              'batchSize': validate_batch_size(batch_size, manifest), 'prestart': pre['checks'],
              'evidence': [{'label': e['label'], 'runningAgents': e['runningAgents'], 'perAgentBytes': e.get('perAgentBytes'),
                            'fixedBaseline': e['fixedBaseline']} for e in evidence],
              'operatorPerAgent': operator_per_agent, 'baselineFixed': baseline_fixed, 'batches': [], 'started': [],
              'failed': [], 'notStarted': [], 'gate': [], 'stoppedReason': None}
    running = list(already_running)
    sample = first
    for i, batch in enumerate(batches):
        containers = [s['container'] for s in batch['services']]
        names = [s['service'] for s in batch['services']]
        total_after = len(set(running) | set(containers))
        if i > 0:
            sample = vm_sample(docker, manifest, running)
        per_agent_value, sources = resources.per_agent_estimate(evidence, operator_per_agent, inrun)
        g = resources.gate(sample['vmTotal'], sample['vmUsed'], sample['containerSum'], per_agent_value, total_after,
                           fixed_floor_bytes=baseline_fixed)
        record['gate'].append({'batch': i + 1, 'perAgentSources': sources, **g})
        if not g['allowed']:
            record['stoppedReason'] = f'MEMORY_GATE:{g["reason"]}'
            break
        code, out, err = docker.compose(batch['project'], [manifest.rel(batch['composeFile']).as_posix()],
                                        ['up', '-d', '--no-build', '--pull', 'never', *names], check=False,
                                        timeout=cfg['batchTimeoutSec'] + 120)
        states = wait_running(docker, containers, cfg['batchTimeoutSec'], sleep, clock)
        ok, failed = classify_batch(containers, states)
        record['batches'].append({'batch': i + 1, 'group': batch['group'], 'services': names, 'composeExit': code,
                                  'composeError': err.strip()[:800] if code else None, 'ok': ok, 'failed': failed})
        record['started'].extend(ok)
        running = sorted(set(running) | set(ok))
        if failed or code != 0:
            record['failed'].extend(failed)
            record['stoppedReason'] = 'BATCH_FAILED'
            break
        # in-run peaks: container RSS max and VM increment per agent over the measured baseline
        after = vm_sample(docker, manifest, running)
        inrun['containerPeak'] = max(inrun['containerPeak'] or 0, after['containerMax']) or None
        if running:
            inc = max(0, after['vmUsed'] - baseline_fixed) // len(running)
            inrun['vmIncrementPerAgent'] = max(inrun['vmIncrementPerAgent'] or 0, inc)
        record['batches'][-1]['afterSample'] = after
    record['inrunPeaks'] = inrun
    done = set(record['started']) | {f['container'] for f in record['failed']}
    for batch in batches:
        for s in batch['services']:
            if s['container'] not in done:
                record['notStarted'].extend(service_devices(s))
    record['endedAt'] = utc_now()
    record['complete'] = not record['failed'] and not record['notStarted'] and record['stoppedReason'] is None
    # 묶음 agent 는 첫 장비(service 의 device)만 줘도 선택된다(Manifest.services)
    remaining = [s['device'] for s in manifest.services() if s['container'] not in set(record['started']) | set(running)]
    record['resume'] = (None if record['complete'] else
                        f'python -m bench.multi_agent start --manifest {manifest.path.as_posix()} --devices '
                        + ','.join(remaining[:5]) + (',…' if len(remaining) > 5 else '')
                        + ' [--evidence …]  (state is preserved; failed containers keep their db/buffer)')
    record['recordFile'] = write_record(manifest, 'start', record)
    return record


def start(manifest: Manifest, docker, devices=None, batch_size=None, evidence_paths=None, per_agent=None,
          simulator: bool = False, sleep=time.sleep, clock=time.monotonic) -> dict:
    validate_batch_size(batch_size, manifest)
    evidence = load_evidence(evidence_paths, manifest)
    with NamespaceLock(manifest.lock_path, 'start'):
        if simulator:
            sim = manifest.simulator
            if not sim:
                raise ToolError('NO_SIMULATOR', 'this manifest has no simulator (role b)')
            prestart_checks(manifest, docker, len(running_agents(manifest, docker)))
            volume = runsstore.ensure_volume(manifest, docker) if runsstore.is_volume(manifest) else None
            docker.compose(sim['project'], [manifest.rel(sim['composeFile']).as_posix()],
                           ['up', '-d', '--no-build', '--pull', 'never', sim['service']], timeout=180)
            states = wait_running(docker, [sim['container']], 60, sleep, clock)
            ok, failed = classify_batch([sim['container']], states)
            rec = {'command': 'start-simulator', 'namespace': manifest.namespace, 'at': utc_now(), 'ok': ok,
                   'failed': failed, 'complete': not failed, 'runsVolume': volume}
            rec['recordFile'] = write_record(manifest, 'start-simulator', rec)
            if failed:
                raise ToolError('SIMULATOR_NOT_RUNNING', 'simulator container did not reach Running', record=rec)
            return rec
        record = start_agents(manifest, docker, devices, batch_size, evidence, per_agent, sleep, clock)
    if not record['complete']:
        raise ToolError('PARTIAL_START', f'started {len(record["started"])}, failed {len(record["failed"])}, '
                        f'not started {len(record["notStarted"])} ({record["stoppedReason"]})', record=record)
    return record


def measure(manifest: Manifest, docker, label: str, samples: int = 10, interval: float = 2.0, baseline_path=None,
            sleep=time.sleep) -> dict:
    """Sample VM + agent memory over time and write an evidence record for the next stage."""
    if label not in resources.EVIDENCE_LABELS:
        raise ToolError('INVALID_ARGS', f'--label must be one of {", ".join(resources.EVIDENCE_LABELS)}')
    if not isinstance(samples, int) or not 1 <= samples <= 3600 or not 0 <= interval <= 600:
        raise ToolError('INVALID_ARGS', '--samples 1..3600 and --interval 0..600 seconds')
    baseline = load_evidence([baseline_path])[0] if baseline_path else None
    if baseline and baseline['label'] != 'baseline':
        raise ToolError('INVALID_EVIDENCE', '--baseline must point to a baseline evidence record')
    running = running_agents(manifest, docker)
    if label == 'baseline' and running:
        raise ToolError('AGENTS_RUNNING', 'baseline needs 0 running agents of this namespace', running=len(running))
    if label != 'baseline' and not running:
        raise ToolError('AGENTS_NOT_RUNNING', f'label {label} needs running agents to measure')
    taken = []
    for i in range(samples):
        taken.append(vm_sample(docker, manifest, running))
        if i + 1 < samples:
            sleep(interval)
    try:
        record = resources.evidence_from_samples(label, taken, interval, baseline['fixedBaseline'] if baseline else None,
                                                 manifest.namespace, utc_now())
    except ValueError as e:
        raise ToolError('MEASURE_FAILED', str(e)) from None
    record['baselineRecord'] = str(baseline_path) if baseline_path else None
    record['devicesPerAgent'] = manifest.devices_per_agent
    record['recordFile'] = write_record(manifest, f'evidence-{label}', record)
    return record


def stop(manifest: Manifest, docker, devices=None, simulator: bool = False, agents: bool = True) -> dict:
    with NamespaceLock(manifest.lock_path, 'stop'):
        record = {'command': 'stop', 'namespace': manifest.namespace, 'at': utc_now(), 'stopped': [],
                  'note': 'containers stopped only; source, tail DB, buffers, Kafka and ClickHouse data are kept'}
        if agents:
            for group in manifest.groups:
                names = [s['service'] for s in manifest.services(devices) if s['group'] == group['id']]
                if not names:
                    continue
                docker.compose(group['project'], [manifest.rel(group['composeFile']).as_posix()], ['stop', *names],
                               timeout=600)
                record['stopped'].extend(names)
        if simulator and manifest.simulator:
            sim = manifest.simulator
            docker.compose(sim['project'], [manifest.rel(sim['composeFile']).as_posix()], ['stop', sim['service']],
                           timeout=120)
            record['stopped'].append(sim['service'])
        record['recordFile'] = write_record(manifest, 'stop', record)
        return record


def status(manifest: Manifest, docker, estimate: int | None = None, per_agent: int | None = None,
           evidence_paths=None) -> dict:
    from .lock import read_lock
    from .preflight import runs_state
    services = manifest.services()
    states = docker.inspect([s['container'] for s in services]) if services else {}
    per_group = []
    running_containers = []
    for group in manifest.groups:
        members = [s for s in services if s['group'] == group['id']]
        summary = {'group': group['id'], 'project': group['project'], 'agents': len(members), 'running': 0,
                   'missing': 0, 'exited': 0, 'restarted': 0, 'oomKilled': 0}
        for s in members:
            st = states.get(s['container'])
            if st is None:
                summary['missing'] += 1
            elif st['running']:
                summary['running'] += 1
                running_containers.append(s['container'])
            else:
                summary['exited'] += 1
            if st and st['restartCount']:
                summary['restarted'] += 1
            if st and st['oomKilled']:
                summary['oomKilled'] += 1
        per_group.append(summary)
    sim = None
    if manifest.simulator:
        sim = docker.inspect([manifest.simulator['container']]).get(manifest.simulator['container'])
    result = {'namespace': manifest.namespace, 'role': manifest.role, 'agents': len(services),
              'running': len(running_containers), 'groups': per_group,
              'simulator': {'running': bool(sim and sim['running']), 'state': sim} if manifest.simulator else None,
              'lock': read_lock(manifest.lock_path) if manifest.lock_path.exists() else None,
              'runs': runs_state(manifest, docker), 'at': utc_now()}
    if estimate is not None:
        if not isinstance(estimate, int) or not 1 <= estimate <= 2000:
            raise ToolError('INVALID_ARGS', '--estimate must be 1..2000')
        evidence = load_evidence(evidence_paths, manifest)
        try:
            sample = vm_sample(docker, manifest, running_containers)
            # a single point sample is not evidence: only measure records or the operator value count here
            per_agent_value, sources = resources.per_agent_estimate(evidence, per_agent, None)
            sample['pointSampleContainerMax'] = sample['containerMax']
            g = resources.gate(sample['vmTotal'], sample['vmUsed'], sample['containerSum'], per_agent_value, estimate,
                               fixed_floor_bytes=resources.fixed_floor(evidence))
            g['perAgentSources'] = sources
        except ToolError as e:
            g = {'allowed': False, 'reason': 'VM_NOT_MEASURED', 'error': str(e)}
        result['estimate'] = {'nextStage': estimate, **g,
                              'note': 'hold the next stage unless allowed; a point sample here is not evidence — '
                                      'use `measure` for the record that `start --evidence` accepts'}
    return result
