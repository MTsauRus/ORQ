"""`run`: exactly one generator run per namespace, through the unchanged QA-911 runner API.

Preconditions (all under the namespace lock): no run record (not even a pending one), empty runs/,
empty state/sim/runs, runner healthy with maxVehicles == N and the right prefix, no run active on it,
and — because file mode starts agents afterwards — the prestart checks and stage evidence of `start`.
file mode:     POST speed 0 → wait for `finished` → agents start (serial, gated batches).
realtime mode: all agents must be Running → POST speed 1 → wait.

A pending record is written *before* the POST. If the POST outcome is unknown (transport error, 409)
the record stays as `posting-ambiguous` with diagnostics and no second POST is ever made; `run
--resume` adopts the run only when the runner history and runs/ agree on exactly one run.
After the generator ends, runs/ must contain exactly the recorded runId, otherwise the test is
INCONCLUSIVE (someone used the loopback API directly). The runner is not a security boundary;
this tool's record is the single-run guard.
"""
from __future__ import annotations

import datetime as dt
import json
import platform
import shutil
import sys
import time

from . import __version__, httpx, lifecycle, resources, runsstore
from .errors import ToolError
from .lock import NamespaceLock
from .manifest import Manifest

TERMINAL_STATES = ('finished', 'stopped', 'failed')
MODES = ('file', 'realtime')
# Generator wait ceiling. Set well below the usual generator rate so a slower PC or processes=1 stays inside it. It only bounds a hung
# generator: a run that ends earlier returns at once.
GENERATOR_MIN_RATE = 200   # vehicle-seconds per second
GENERATOR_WAIT_MARGIN = 300
NETWORK_META_KEYS = ('linkType', 'measuredMbpsAtoB', 'latencyMs', 'viaDocker', 'clockSync', 'expectedMbps')


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec='seconds').replace('+00:00', 'Z')


class RunnerClient:
    """GETs retry a few times on transport errors (status None). A POST is never retried: a lost
    response could otherwise start a second generator run; the caller inspects state instead."""

    def __init__(self, base_url: str, http=httpx.request, timeout: float = 15, retries: int = 3,
                 backoff: float = 0.3, sleep=time.sleep):
        self.base = base_url.rstrip('/')
        self.http = http
        self.timeout = timeout
        self.retries = retries
        self.backoff = backoff
        self.sleep = sleep

    def get(self, path: str):
        resp = None
        for attempt in range(self.retries + 1):
            resp = self.http('GET', self.base + path, timeout=self.timeout)
            if resp['status'] is not None:
                break
            if attempt < self.retries:
                self.sleep(self.backoff)
        return resp['status'], httpx.json_body(resp), resp['error']

    def post(self, path: str, body: dict | None = None):
        data = json.dumps(body).encode('utf-8') if body is not None else None
        resp = self.http('POST', self.base + path, data, {'Content-Type': 'application/json'}, timeout=self.timeout)
        return resp['status'], httpx.json_body(resp), resp['error']


def collect_environment(docker, manifest: Manifest, meta: dict | None = None) -> dict:
    """AC7 metadata. Anything not measured is NOT_MEASURED, never 0."""
    cfg = manifest.config
    meta = dict(meta or {})
    env = {'tool': f'bench.multi_agent {__version__}', 'collectedAt': utc_now(),
           'host': {'platform': platform.platform(), 'machine': platform.machine(), 'python': sys.version.split()[0]},
           'docker': resources.NOT_MEASURED, 'images': {}, 'config': {
               'namespace': cfg['namespace'], 'vehicles': cfg['vehicles'], 'devicePrefix': cfg['devicePrefix'],
               'seed': cfg['seed'], 'profile': cfg['profile'], 'durationSec': cfg['durationSec'],
               'drainTimeoutSec': cfg['drainTimeoutSec'], 'agentMemoryLimit': cfg['agentMemoryLimit'],
               'groupSize': cfg['groupSize'], 'startBatchSize': cfg['startBatchSize'],
               'targetMode': cfg['targetMode'], 'target': f'{cfg["targetHost"]}:{cfg["targetPort"]}',
               'targetNetworkConfirmed': cfg.get('targetNetworkConfirmed')},
           'network': {k: meta.pop(k, resources.NOT_MEASURED) for k in NETWORK_META_KEYS},
           'operatorMeta': meta}
    try:
        env['docker'] = {**docker.info(), 'version': docker.version()}
    except Exception as e:
        env['docker'] = {'error': str(e), 'memTotal': resources.NOT_MEASURED}
    for key in ('agentImage', 'simulatorImage'):
        try:
            env['images'][cfg[key]] = docker.image_id(cfg[key]) or resources.NOT_MEASURED
        except Exception:
            env['images'][cfg[key]] = resources.NOT_MEASURED
    try:
        usage = shutil.disk_usage(manifest.root)
        env['disk'] = {'free': usage.free, 'total': usage.total, 'path': manifest.root.as_posix()}
    except OSError:
        env['disk'] = resources.NOT_MEASURED
    return env


def read_record(manifest: Manifest) -> dict | None:
    if not manifest.run_record_path.is_file():
        return None
    try:
        return json.loads(manifest.run_record_path.read_text(encoding='utf-8'))
    except ValueError:
        raise ToolError('RUN_RECORD_CORRUPT', f'{manifest.run_record_path} is not JSON') from None


def write_record(manifest: Manifest, record: dict) -> None:
    text = json.dumps(record, ensure_ascii=False, indent=2)
    try:
        tmp = manifest.run_record_path.with_suffix('.tmp')
        tmp.write_text(text, encoding='utf-8')
        tmp.replace(manifest.run_record_path)
    except OSError as e:
        # keep a recoverable copy before giving up; the runId must never be lost after a POST
        fallback = manifest.records_dir / f'run-record-fallback-{utc_now().replace(":", "")}.json'
        try:
            manifest.records_dir.mkdir(parents=True, exist_ok=True)
            fallback.write_text(text, encoding='utf-8')
        except OSError:
            fallback = None
        raise ToolError('RUN_RECORD_WRITE_FAILED', f'cannot write run record ({e}); runId={record.get("runId")} '
                        f'fallback={fallback}. Do not POST again; fix the folder and use run --resume',
                        runId=record.get('runId'), fallback=str(fallback) if fallback else None) from None


def _listing(path) -> list[str]:
    return sorted(p.name for p in path.iterdir()) if path.is_dir() else []


def check_preconditions(manifest: Manifest, client: RunnerClient, docker=None) -> dict:
    cfg = manifest.config
    existing = read_record(manifest)
    if existing is not None:
        raise ToolError('RUN_RECORD_EXISTS', 'this namespace already has a run record (state '
                        f'{existing.get("state")}); `run --resume` refreshes it, a new test needs a new namespace',
                        runId=existing.get('runId'), state=existing.get('state'))
    runs = runsstore.entries(manifest, docker)
    if runs:
        raise ToolError('RUNS_ROOT_NOT_EMPTY', f'runs/ must be empty before the first run: {runs[:5]}')
    sim_runs = [n for n in _listing(manifest.sim_state / 'runs') if n.endswith('.json')]
    if sim_runs:
        raise ToolError('SIM_STATE_NOT_EMPTY', f'state/sim/runs already has runner records: {sim_runs[:5]}')
    status, health, err = client.get('/sim/v1/health')
    if status != 200 or not health:
        raise ToolError('RUNNER_UNREACHABLE', f'runner health failed: {status} {err}')
    if not health.get('available'):
        raise ToolError('SIM_UNAVAILABLE', 'runner reports the generator is not available (ohtsimHome/ohtsim.pyz)')
    if health.get('maxVehicles') != cfg['vehicles']:
        raise ToolError('RUNNER_MISMATCH', f'runner maxVehicles {health.get("maxVehicles")} != {cfg["vehicles"]}; '
                        'is the namespace simulator running?')
    if health.get('deviceId') != f'{cfg["devicePrefix"]}-0001':
        raise ToolError('RUNNER_MISMATCH', f'runner device prefix mismatch: {health.get("deviceId")}')
    status, current, err = client.get('/sim/v1/runs/current')
    if status != 200 or current is None:
        raise ToolError('RUNNER_UNREACHABLE', f'runner current failed: {status} {err}')
    if current.get('run') is not None:
        raise ToolError('EXTERNAL_RUN', 'the runner already has a run that this tool did not record; '
                        'the namespace is INCONCLUSIVE', runId=current['run'].get('runId'))
    return health


def agents_running(manifest: Manifest, docker) -> tuple[list[str], list[str]]:
    containers = [s['container'] for s in manifest.services()]
    states = docker.inspect(containers)
    running = [c for c in containers if states.get(c) and states[c]['running']]
    return running, [c for c in containers if c not in running]


def generator_wait_sec(cfg: dict) -> int:
    """At least durationSec (realtime cannot finish sooner); larger fleets get time in proportion to
    vehicles x durationSec, since file mode and a lagging realtime run both outlast durationSec."""
    work = -(-cfg['vehicles'] * cfg['durationSec'] // GENERATOR_MIN_RATE)
    return max(cfg['durationSec'], work) + GENERATOR_WAIT_MARGIN


RUNNER_LOST_AFTER = 6   # 연속으로 이만큼 폴링이 실패해야 RUNNER_LOST. 11-09: G 가 CPU 포화일 때 Windows → 컨테이너 포트 프록시(18190)가
                        # 몇 초씩 응답을 못 해, 한 번 실패로 바로 RUNNER_LOST 가 되면서 run.json · source manifest · 보관을 전부 잃었다(3회).


def wait_terminal(client: RunnerClient, run_id: str, timeout: float, poll: float, sleep, clock,
                  lost_after: int = RUNNER_LOST_AFTER) -> tuple[dict, str]:
    deadline = clock() + timeout
    last = None
    misses = 0
    while True:
        status, body, err = client.get('/sim/v1/runs/current')
        run = (body or {}).get('run') if status == 200 else None
        if run is None:
            misses += 1
            if misses >= lost_after:
                return last or {}, 'RUNNER_LOST'
            sleep(poll)
            continue
        misses = 0
        if run.get('runId') != run_id:
            return run, 'EXTERNAL_RUN'
        last = run
        if run.get('state') in TERMINAL_STATES:
            return run, 'OK'
        if clock() >= deadline:
            return run, 'WAIT_TIMEOUT'
        sleep(poll)


def _runs_entries_or_error(manifest: Manifest, docker) -> list[str] | str:
    try:
        return runsstore.entries(manifest, docker)
    except ToolError as e:
        return f'NOT_LISTED: {e.code}'


def _diagnostics(manifest: Manifest, client: RunnerClient, docker=None) -> dict:
    status, current, _ = client.get('/sim/v1/runs/current')
    status_h, history, _ = client.get('/sim/v1/runs')
    return {'runnerCurrent': (current or {}).get('run') if status == 200 else None,
            'runnerHistoryIds': [r.get('runId') for r in (history or {}).get('runs', [])] if status_h == 200 else None,
            'runsRootEntries': _runs_entries_or_error(manifest, docker), 'at': utc_now()}


def stop_generator(manifest: Manifest, client: RunnerClient) -> dict:
    """2026-11-12 연속 발생: runner 에 지금 발생을 멈추라고 한다(SIGINT, 모아 둔 줄은 쓰고 끝남). 기록은 기다리던 `run` 이
    stopped 로 마무리한다. 이 namespace 가 발사한 run 이 없거나 이미 끝났으면 거부한다."""
    record = read_record(manifest)
    if not record or not record.get('runId'):
        raise ToolError('NO_RUN_RECORD', 'nothing to stop: this namespace has not run yet')
    status, body, err = client.post('/sim/v1/runs/current/stop')
    if status == 409:
        raise ToolError('NO_ACTIVE_RUN', 'the generator is not running (already finished or stopped)', runId=record['runId'])
    if status != 202:
        raise ToolError('RUNNER_UNREACHABLE', f'runner stop failed: {status} {err or body}', runId=record['runId'])
    return {'runId': record['runId'], 'state': (body or {}).get('state', 'stopping'), 'requestedAt': utc_now()}


def run(manifest: Manifest, docker, client: RunnerClient, mode: str, wait: bool = True, meta=None,
        evidence_paths=None, per_agent=None, sleep=time.sleep, clock=time.monotonic, poll: float = 2.0) -> dict:
    if mode not in MODES:
        raise ToolError('INVALID_MODE', 'mode must be file or realtime')
    cfg = manifest.config
    evidence = lifecycle.load_evidence(evidence_paths, manifest)
    with NamespaceLock(manifest.lock_path, f'run {mode}'):
        health = check_preconditions(manifest, client, docker)
        if mode == 'realtime':
            running, not_running = agents_running(manifest, docker)
            if not_running:
                raise ToolError('AGENTS_NOT_READY', f'{len(not_running)} agent(s) not Running; start them first '
                                '(realtime mode needs every agent tailing before generation)', notRunning=not_running[:10])
        else:
            # agents start right after generation: fail now, not after a wasted generator run
            per_agent_value, _ = resources.per_agent_estimate(evidence, per_agent, None)
            if cfg['vehicles'] > resources.PILOT_MAX and per_agent_value is None:
                raise ToolError('STAGE_EVIDENCE_REQUIRED', f'{cfg["vehicles"]} agents exceed the pilot size; pass '
                                '--evidence from the previous stage or --per-agent before running')
            lifecycle.prestart_checks(manifest, docker, cfg['vehicles'])
        body = {'vehicles': cfg['vehicles'], 'profile': cfg['profile'], 'speed': 0 if mode == 'file' else 1,
                'durationSec': cfg['durationSec'], 'seed': cfg['seed'], 'map': cfg['useMap'],
                'extraEvents': cfg['extraEvents']}
        if cfg.get('retainHours'):
            body['retainHours'] = cfg['retainHours']
        record = {'schemaVersion': 1, 'namespace': manifest.namespace, 'mode': mode, 'runId': None,
                  'state': 'posting', 'integrity': 'OK', 'request': body, 'runner': None, 'runnerHealth': health,
                  'postedAt': utc_now(), 'environment': collect_environment(docker, manifest, meta),
                  'phases': {'generatorPostedAt': None, 'generatorEndedAt': None, 'agentsStartedAt': None,
                             'drainDeadlineAt': None}, 'agentStart': None, 'diagnostics': None,
                  'scope': 'LOCAL_FUNCTIONAL_ONLY' if cfg['targetMode'] == 'local' else 'TWO_PC'}
        write_record(manifest, record)   # pending record: from here on this namespace refuses another run
        status, posted, err = client.post('/sim/v1/runs', body)
        if status is None or status == 409 or (status == 201 and not (posted or {}).get('runId')):
            record.update(state='posting-ambiguous', integrity='AMBIGUOUS_POST',
                          diagnostics={'postStatus': status, 'postError': err, 'postBody': posted,
                                       **_diagnostics(manifest, client, docker)})
            write_record(manifest, record)
            raise ToolError('RUN_AMBIGUOUS', f'the POST outcome is unknown ({status} {err}); no second POST will be '
                            'made. Inspect the runner, then `run --resume` adopts the run if exactly one exists',
                            record=record)
        if status != 201:
            # deterministic rejection: nothing was created on the runner, release the namespace
            manifest.run_record_path.unlink(missing_ok=True)
            raise ToolError('RUNNER_REJECTED', f'runner refused the run: {status} {posted or err}', response=posted)
        record.update(runId=posted['runId'], runner=posted, state=posted.get('state', 'running'))
        record['phases']['generatorPostedAt'] = utc_now()
        write_record(manifest, record)
        if mode == 'realtime':
            record['phases']['agentsStartedAt'] = record['phases']['generatorPostedAt']
            record['phases']['agentsNote'] = 'agents were already running before generation'
        if not wait:
            write_record(manifest, record)
            return record
        return _finish(manifest, docker, client, record, evidence, per_agent, sleep, clock, poll)


def _finish(manifest, docker, client, record, evidence, per_agent, sleep, clock, poll) -> dict:
    cfg = manifest.config
    mode = record['mode']
    wait_sec = generator_wait_sec(cfg)
    record['phases']['generatorWaitSec'] = wait_sec
    final, outcome = wait_terminal(client, record['runId'], wait_sec, poll, sleep, clock)
    record['runner'] = final or record['runner']
    record['state'] = (final or {}).get('state', record['state'])
    if outcome != 'OK':
        record['integrity'] = outcome
        write_record(manifest, record)
        raise ToolError(outcome, f'run {record["runId"]} did not reach a terminal state cleanly ({outcome}; '
                        f'generator wait {wait_sec}s)', record=record)
    record['phases']['generatorEndedAt'] = utc_now()
    entries = runsstore.entries(manifest, docker)
    if entries != [record['runId']]:
        record['integrity'] = 'RUN_DIR_MISMATCH'
        write_record(manifest, record)
        raise ToolError('RUN_DIR_MISMATCH', f'runs/ holds {entries} but the recorded run is {record["runId"]}; '
                        'INCONCLUSIVE', record=record)
    if mode == 'file':
        if record['state'] != 'finished':
            write_record(manifest, record)
            raise ToolError('GENERATOR_NOT_FINISHED', f'generator ended with state {record["state"]}; '
                            'agents were not started', record=record)
        start = lifecycle.start_agents(manifest, docker, evidence=evidence, per_agent=per_agent, sleep=sleep,
                                       clock=clock)
        record['agentStart'] = {k: start[k] for k in ('started', 'failed', 'notStarted', 'complete', 'recordFile',
                                                      'stoppedReason', 'resume')}
        record['phases']['agentsStartedAt'] = start['startedAt']
    drain_from = record['phases']['agentsStartedAt'] if mode == 'file' else record['phases']['generatorEndedAt']
    base = dt.datetime.fromisoformat(drain_from.replace('Z', '+00:00'))
    record['phases']['drainDeadlineAt'] = (base + dt.timedelta(seconds=cfg['drainTimeoutSec'])).isoformat(
        timespec='seconds').replace('+00:00', 'Z')
    progress = (record['runner'].get('progress') or {})
    record['measurement'] = {'from': record['phases']['generatorPostedAt'], 'to': record['phases']['drainDeadlineAt'],
                             'byFile': progress.get('byFile'), 'progressSource': progress.get('source')}
    write_record(manifest, record)
    if mode == 'file' and not record['agentStart']['complete']:
        raise ToolError('PARTIAL_START', 'generator finished but not every agent started; see agentStart.resume',
                        record=record)
    return record


def resume(manifest: Manifest, client: RunnerClient, docker=None) -> dict:
    """Refresh the record from the runner's stored history under the namespace lock. Never POSTs."""
    with NamespaceLock(manifest.lock_path, 'run --resume'):
        record = read_record(manifest)
        if record is None:
            raise ToolError('NO_RUN_RECORD', 'nothing to resume: this namespace has not run yet')
        status, body, err = client.get('/sim/v1/runs')
        if status != 200 or not body:
            raise ToolError('RUNNER_UNREACHABLE', f'runner history failed: {status} {err}')
        runs = body.get('runs', [])
        entries = runsstore.entries(manifest, docker)
        if record.get('runId') is None:
            # ambiguous POST: adopt only when runner history and runs/ agree on exactly one run
            if len(runs) == 1 and entries == [runs[0].get('runId')]:
                record.update(runId=runs[0]['runId'], integrity='OK', adopted=True)
                record['phases']['generatorPostedAt'] = record['phases'].get('generatorPostedAt') or runs[0].get('startedAt')
            else:
                record['diagnostics'] = {**(record.get('diagnostics') or {}),
                                         'resumeHistoryIds': [r.get('runId') for r in runs], 'runsRootEntries': entries}
                write_record(manifest, record)
                raise ToolError('RUN_AMBIGUOUS', f'cannot adopt: runner has {len(runs)} run(s), runs/ has {entries}; '
                                'the namespace stays INCONCLUSIVE', record=record)
        match = [r for r in runs if r.get('runId') == record['runId']]
        if not match:
            raise ToolError('RUN_NOT_IN_RUNNER', f'runner has no record of {record["runId"]}', record=record)
        record['runner'] = match[0]
        record['state'] = match[0].get('state', record['state'])
        if entries != [record['runId']]:
            record['integrity'] = 'RUN_DIR_MISMATCH'
        progress = match[0].get('progress') or {}
        record.setdefault('measurement', {})
        record['measurement']['byFile'] = progress.get('byFile')
        record['measurement']['progressSource'] = progress.get('source')
        record['resumedAt'] = utc_now()
        write_record(manifest, record)
        return record
