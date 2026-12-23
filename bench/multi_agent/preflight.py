"""`preflight`: readiness checks for PC A without writing any log data.

Each check is {name, ok, detail}. The remote probes are deliberately narrow:
  GET  /healthz                 → nginx alive (says nothing about ingest/Kafka/DB)
  POST /api/v1/logs  body "\\n" → Spring answers 400 EMPTY_BODY when the request reached ingest.
                                   Nothing is written to Kafka or ClickHouse. 502/504 means LB up,
                                   ingest not reachable. This is still not "Kafka/DB ready".
                                   Marked with X-OHT-Probe so the LB metrics keep it out of the ingest route;
                                   ingest counts it as empty_body, so neither raises a dropped-batch alarm.
"""
from __future__ import annotations

import ipaddress
import os
from pathlib import Path
import socket
import tempfile
import time

from . import httpx, resources, runsstore
from .config import generator, generator_path
from .errors import ToolError
from .manifest import Manifest
from .prepare import AGENT_CONF_REL, RUNNER_REL

EMPTY_BODY_PROBE = b'\n'


def check(_name: str, _ok: bool, **detail) -> dict:
    """Detail keys that would shadow the check's own name/ok are moved to detailName/detailOk."""
    for key in ('name', 'ok'):
        if key in detail:
            detail['detail' + key.capitalize()] = detail.pop(key)
    return {'name': _name, 'ok': bool(_ok), **detail}


def _request_retry(http, method, url, body, headers, timeout, attempts=3, sleep=time.sleep):
    """Transport errors (status None) are retried a few times; both probes are side-effect free."""
    resp = None
    for i in range(attempts):
        resp = http(method, url, body, headers, timeout=timeout)
        if resp['status'] is not None:
            break
        if i + 1 < attempts:
            sleep(0.3)
    return resp


def probe_remote(host: str, port: int, http=httpx.request, timeout: float = 10, sleep=time.sleep) -> dict:
    base = f'http://{host}:{port}'
    health = _request_retry(http, 'GET', base + '/healthz', None, None, timeout, sleep=sleep)
    lb_alive = health['status'] == 200
    ingest = _request_retry(http, 'POST', base + '/api/v1/logs', EMPTY_BODY_PROBE,
                            {'Content-Type': 'application/x-ndjson', 'X-OHT-Probe': 'preflight'}, timeout, sleep=sleep)
    body = httpx.json_body(ingest) or {}
    ingest_reached = ingest['status'] == 400 and body.get('error') == 'EMPTY_BODY'
    if ingest['status'] in (502, 504):
        verdict = 'LB_UP_INGEST_DOWN'
    elif ingest_reached:
        verdict = 'INGEST_REACHED'
    elif ingest['status'] is None:
        verdict = 'UNREACHABLE'
    else:
        verdict = 'UNEXPECTED_RESPONSE'
    return {'base': base, 'healthzStatus': health['status'], 'healthzError': health['error'],
            'lbAlive': lb_alive, 'probeStatus': ingest['status'], 'probeError': body.get('error') or ingest['error'],
            'probeSource': body.get('source'), 'ingestReached': ingest_reached, 'verdict': verdict,
            'note': 'EMPTY_BODY only proves the request reached a Spring ingest; Kafka/ClickHouse readiness '
                    'is confirmed on PC B and by the 3-vehicle end-to-end check'}


def port_in_use(host: str, port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 0)
        try:
            s.bind((host, port))
        except OSError:
            return True
    return False


def target_in_docker_subnet(host: str, networks: list[dict]) -> list[str]:
    try:
        addr = ipaddress.IPv4Address(host)
    except ValueError:
        return []
    hits = []
    for net in networks:
        for subnet in net.get('subnets', []):
            try:
                if addr in ipaddress.ip_network(subnet, strict=False):
                    hits.append(f'{net.get("name")} {subnet}')
            except ValueError:
                continue
    return hits


def writable(path: Path) -> bool:
    try:
        path.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(prefix='.preflight-', dir=path)
        os.close(fd)
        os.remove(tmp)
        return True
    except OSError:
        return False


def runs_state(manifest: Manifest, docker=None) -> dict:
    from . import runsstore
    entries = runsstore.entries(manifest, docker)
    record = None
    if manifest.run_record_path.is_file():
        import json
        try:
            record = json.loads(manifest.run_record_path.read_text(encoding='utf-8'))
        except ValueError:
            record = {'runId': None, 'corrupt': True}
    expected = [record['runId']] if record and record.get('runId') else []
    return {'entries': entries, 'recordRunId': record.get('runId') if record else None,
            'consistent': entries == expected, 'hasRecord': record is not None}


def preflight_a(manifest: Manifest, docker, http=httpx.request, probe_vm: bool = True) -> dict:
    cfg = manifest.config
    checks = []
    repo = Path(cfg['repoRoot'])
    checks.append(check('agent_conf_present', (repo / AGENT_CONF_REL).is_file(), path=AGENT_CONF_REL))
    checks.append(check('runner_present', (repo / RUNNER_REL).is_file(), path=RUNNER_REL))
    gen_path = generator_path(cfg)
    checks.append(check('generator_present', gen_path.is_file(), path=gen_path.as_posix(), generator=generator(cfg),
                        note='existence only; the confidential generator is never read by this tool. Default home is '
                             'data/ohtsim-rs (rust: bin/ohtsim-linux) or data/oht-log-simulator (python: ohtsim.pyz); '
                             'ohtsimHome overrides'))
    if cfg['useMap']:
        maps = sorted(Path(cfg['ohtsimHome']).glob('map/*.xlsx'))
        checks.append(check('map_present', bool(maps), count=len(maps)))

    for key in ('agentImage', 'simulatorImage'):
        image_id = docker.image_id(cfg[key])
        checks.append(check(f'image_{key}', image_id is not None, image=cfg[key], id=image_id,
                            note=None if image_id else 'pull/load the image before start; start never pulls'))

    checks.append(check('namespace_writable', writable(manifest.root / 'records'), root=manifest.root.as_posix()))
    if runsstore.is_volume(manifest):
        checks.append(runsstore.volume_check(manifest, docker))
    try:
        state = runs_state(manifest, docker)
        checks.append(check('runs_root_consistent', state['consistent'], **state,
                            note='runs/ must be empty before the first run, or contain exactly the recorded runId'))
    except ToolError as e:
        checks.append(check('runs_root_consistent', False, error=str(e)))
    checks.extend(runsstore.disk_checks(manifest, docker))

    try:
        info = docker.info()
    except Exception as e:  # docker unavailable is a failed check, not a crash
        info = None
        checks.append(check('docker_info', False, error=str(e)))
    if info:
        checks.append(check('docker_info', isinstance(info.get('memTotal'), int) and info.get('osType') == 'linux',
                            **info))
        checks.append(check('agent_limit_sum', True,
                            **resources.limit_sum(cfg['agentMemoryLimitBytes'], cfg['vehicles'], info.get('memTotal')),
                            note='sum of mem_limits is informational, not a reservation'))
        if probe_vm:
            try:
                mem = resources.parse_meminfo(docker.meminfo(cfg['simulatorImage']))
                g = resources.gate(mem['total'], mem['used'], 0, None, min(cfg['vehicles'], cfg['startBatchSize']))
                checks.append(check('vm_memory_now', g['reason'] not in ('CURRENT_ABOVE_THRESHOLD', 'VM_NOT_MEASURED'),
                                    **g))
            except Exception as e:
                checks.append(check('vm_memory_now', False, error=str(e), vmUsed=resources.NOT_MEASURED))
        try:
            nets = docker.networks()
            hits = target_in_docker_subnet(cfg['targetHost'], nets)
            checks.append(check('target_outside_docker_subnets', not hits, conflicts=hits,
                                existingNetworks=len(nets), groupsToCreate=len(manifest.groups),
                                note='the tool never changes the daemon address pool; fix conflicts manually'))
        except Exception as e:
            checks.append(check('target_outside_docker_subnets', False, error=str(e)))

    sim = manifest.simulator
    if sim:
        sim_running = False
        state = docker.inspect([sim['container']]).get(sim['container'])
        sim_running = bool(state and state['running'])
        in_use = port_in_use('127.0.0.1', sim['hostPort'])
        checks.append(check('sim_port_available', sim_running or not in_use, port=sim['hostPort'],
                            simulatorRunning=sim_running, inUse=in_use))

    remote = probe_remote(cfg['targetHost'], cfg['targetPort'], http)
    checks.append(check('remote_lb_alive', remote['lbAlive'], **remote))
    checks.append(check('remote_ingest_reached', remote['ingestReached'], verdict=remote['verdict']))

    result = {'role': 'a', 'namespace': manifest.namespace, 'targetMode': cfg['targetMode'],
              'scope': 'LOCAL_FUNCTIONAL_ONLY' if cfg['targetMode'] == 'local' else 'TWO_PC',
              'checks': checks, 'ok': all(c['ok'] for c in checks),
              'note': 'preflight writes no log data; passing it is not a capacity or two-PC result'}
    return result
