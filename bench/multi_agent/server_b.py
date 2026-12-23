"""`server-b`: PC B uses the existing infra/compose.lb.scale.yml, never a copy.

Project `qa915-b-<namespace>`, dedicated SRV208_SCRATCH, the compose file's own `kafka-data` and
`clickhouse-data` named volumes (→ `qa915-b-<namespace>_kafka-data` / `_clickhouse-data`; BUF-306 moved Kafka
off the Windows bind mount), explicit service selection
`kafka clickhouse ingest-1 store api lb` (no agent, no --profile scale2), and
`up -d --no-build --pull never` with all images checked beforehand.
"""
from __future__ import annotations

import datetime as dt
import json
import socket

from . import httpx
from .dockerctl import Docker
from .errors import ToolError
from .lifecycle import classify_batch, wait_running, write_record
from .lock import NamespaceLock
from .manifest import Manifest
from .prepare import FORBIDDEN_SERVER_ENV, SERVER_KAFKA_VOLUME, SERVER_VOLUME
from .preflight import check, port_in_use

import shutil

# (service, manifest key of the full volume name, compose volume key, data directory in the container).
# Both must be this project's named volumes: never a bind mount (Windows file-share boundary) nor another project's.
DATA_VOLUMES = (('kafka', 'expectedKafkaVolume', SERVER_KAFKA_VOLUME, '/var/lib/kafka/data'),
                ('clickhouse', 'expectedVolume', SERVER_VOLUME, '/var/lib/clickhouse'))


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec='seconds').replace('+00:00', 'Z')


def _require_b(manifest: Manifest) -> dict:
    if not manifest.server_b:
        raise ToolError('NO_SERVER_B', 'this manifest has no serverB section (prepare with role b or both)')
    return manifest.server_b


def compose_invocation(manifest: Manifest) -> tuple[str, list[str], str]:
    b = _require_b(manifest)
    return b['project'], [b['composeFile']], manifest.rel(b['envFile']).as_posix()


def render(manifest: Manifest, docker: Docker) -> dict:
    project, files, env_file = compose_invocation(manifest)
    return docker.compose_config_json(project, files, manifest.server_b['services'], env_file=env_file)


def check_rendered(rendered: dict, b: dict) -> list[dict]:
    """Contract checks on `docker compose config --format json` output (no Docker needed)."""
    checks = []
    services = rendered.get('services') or {}
    expected = set(b['services'])
    names = set(services)
    checks.append(check('services_exact', names == expected, rendered=sorted(names), expected=sorted(expected)))
    checks.append(check('no_agent_service', 'agent' not in names and not any(
        'agent' in (svc.get('depends_on') or {}) for svc in services.values())))
    checks.append(check('project_name', rendered.get('name') == b['project'], rendered=rendered.get('name'),
                        expected=b['project']))

    lb = services.get('lb') or {}
    lb_ports = [(p.get('host_ip'), str(p.get('published')), p.get('target')) for p in lb.get('ports') or []]
    checks.append(check('lb_bound_to_lan_ip', any(ip == b['bindIp'] and pub == str(b['lbPort']) and tgt == 80
                                                  for ip, pub, tgt in lb_ports), ports=lb_ports,
                        note='default loopback binding cannot serve a remote PC A'))
    for svc in ('kafka', 'clickhouse'):
        ports = [(p.get('host_ip'), str(p.get('published'))) for p in (services.get(svc) or {}).get('ports') or []]
        checks.append(check(f'{svc}_loopback_only', bool(ports) and all(ip == '127.0.0.1' for ip, _ in ports),
                            ports=ports))
    volumes = rendered.get('volumes') or {}
    for svc, key, volume, target in DATA_VOLUMES:
        vol = volumes.get(volume) or {}
        checks.append(check(f'{svc}_volume_name', vol.get('name') == b[key], name=vol.get('name'), expected=b[key]))
        mounts = (services.get(svc) or {}).get('volumes') or []
        data_mount = [m for m in mounts if m.get('target') == target]
        checks.append(check(f'{svc}_data_is_named_volume',
                            bool(data_mount) and data_mount[0].get('type') == 'volume'
                            and data_mount[0].get('source') == volume, mount=data_mount))
    scratch = b['scratchAbs']
    binds = []
    for name, svc in services.items():
        for m in svc.get('volumes') or []:
            if m.get('type') == 'bind' and m.get('target') in ('/var/cache/nginx', '/var/lib/oht-backend',
                                                                '/var/log/clickhouse-server'):
                binds.append((name, m.get('source')))
    checks.append(check('state_under_namespace_scratch',
                        bool(binds) and all(_under(src, scratch) for _, src in binds), binds=binds, scratch=scratch))
    for name in ('lb', 'ingest-1', 'store', 'api', 'kafka', 'clickhouse'):
        svc = services.get(name) or {}
        checks.append(check(f'{name}_pull_policy_never', svc.get('pull_policy') == 'never',
                            pull_policy=svc.get('pull_policy')))
    return checks


def _under(path: str, root: str) -> bool:
    p = str(path).replace('\\', '/').rstrip('/').lower()
    r = str(root).replace('\\', '/').rstrip('/').lower()
    return p == r or p.startswith(r + '/')


def expected_images(rendered: dict, b: dict) -> dict:
    images = {}
    for name, svc in (rendered.get('services') or {}).items():
        images[name] = svc.get('image') or (b['expectedLbImage'] if name == 'lb' else None)
    return images


def env_file_checks(manifest: Manifest, b: dict, process_env: dict) -> list[dict]:
    text = manifest.rel(b['envFile']).read_text(encoding='utf-8')
    keys = {line.split('=', 1)[0].strip() for line in text.splitlines() if '=' in line and not line.startswith('#')}
    forbidden_file = sorted(k for k in FORBIDDEN_SERVER_ENV if k in keys)
    forbidden_env = sorted(k for k in FORBIDDEN_SERVER_ENV if k in process_env)
    return [check('env_file_has_no_data_override', not forbidden_file, found=forbidden_file),
            check('process_env_has_no_override', not forbidden_env, found=forbidden_env,
                  note='the tool strips OHT_*/SRV208_* from the environment it passes to docker compose')]


def bind_ip_is_local(ip: str) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        try:
            s.bind((ip, 0))
        except OSError:
            return False
    return True


def preflight_b(manifest: Manifest, docker: Docker, process_env=None) -> dict:
    import os
    b = dict(_require_b(manifest))
    b['scratchAbs'] = manifest.rel(b['scratch']).as_posix()
    checks = []
    from pathlib import Path
    compose_path = Path(b['composeFile'])
    checks.append(check('server_compose_present', compose_path.is_file(), path=b['composeFile']))
    checks.extend(env_file_checks(manifest, b, os.environ if process_env is None else process_env))
    rendered = None
    if compose_path.is_file():
        try:
            rendered = render(manifest, docker)
            checks.extend(check_rendered(rendered, b))
        except ToolError as e:
            checks.append(check('render', False, error=str(e)))
    images = expected_images(rendered, b) if rendered else {'lb': b['expectedLbImage']}
    for name, ref in images.items():
        image_id = docker.image_id(ref) if ref else None
        checks.append(check(f'image_{name}', image_id is not None, image=ref, id=image_id,
                            note=None if image_id else ('build once: docker compose --env-file <env> -p '
                                                        f'{b["project"]} -f {b["composeFile"]} build lb ingest-1'
                                                        if name == 'lb' else 'load/pull before up; up never pulls')))
    for svc, key, _, _ in DATA_VOLUMES:
        vol = docker.volume(b[key])
        owner = (vol or {}).get('labels', {}).get('com.docker.compose.project')
        checks.append(check(f'{svc}_volume_ownership', vol is None or owner == b['project'], exists=vol is not None,
                            owner=owner, expected=b['project'], volume=b[key],
                            note='absent = new test; present must belong to this project (resume). '
                                 'Never reuse another volume'))
    bind_local = bind_ip_is_local(b['bindIp'])
    checks.append(check('bind_ip_is_local_interface', bind_local, ip=b['bindIp'],
                        note=None if bind_local else 'OHT_LB_BIND_IP must be an address of this PC (ipconfig)'))
    lb_container = f'{b["project"]}-lb-1'
    lb_state = docker.inspect([lb_container]).get(lb_container)
    lb_running = bool(lb_state and lb_state['running'])
    if bind_local:
        checks.append(check('lb_port_available', lb_running or not port_in_use(b['bindIp'], b['lbPort']),
                            port=b['lbPort'], lbRunning=lb_running))
    else:
        checks.append(check('lb_port_available', False, port=b['lbPort'], evaluated=False,
                            note='not evaluated: bind IP is not local'))
    for name, port in (('kafka', b['kafkaHostPort']), ('clickhouse', b['clickhouseHostPort'])):
        c = f'{b["project"]}-{name}-1'
        st = docker.inspect([c]).get(c)
        running = bool(st and st['running'])
        checks.append(check(f'{name}_port_available', running or not port_in_use('127.0.0.1', port), port=port,
                            running=running))
    usage = shutil.disk_usage(manifest.root)
    checks.append(check('disk_free_floor', usage.free >= manifest.config['diskFreeFloorBytes'], free=usage.free,
                        floor=manifest.config['diskFreeFloorBytes']))
    return {'role': 'b', 'namespace': manifest.namespace, 'project': b['project'], 'checks': checks,
            'ok': all(c['ok'] for c in checks),
            'firewall': f'allow inbound TCP {b["lbPort"]} on {b["bindIp"]} from PC A address only; the same port '
                        'also serves the log query API. The tool never changes firewall rules.'}


def up(manifest: Manifest, docker: Docker, services=None, timeout: float = 240) -> dict:
    b = _require_b(manifest)
    project, files, env_file = compose_invocation(manifest)
    wanted = list(services or b['services'])
    unknown = sorted(set(wanted) - set(b['services']))
    if unknown:
        raise ToolError('UNKNOWN_SERVICE', 'not a selected PC B service: ' + ', '.join(unknown))
    with NamespaceLock(manifest.lock_path, 'server-b up'):
        pre = preflight_b(manifest, docker)
        failed = [c['name'] for c in pre['checks'] if not c['ok']]
        if failed:
            raise ToolError('PREFLIGHT_FAILED', 'server-b preflight failed: ' + ', '.join(failed), preflight=pre)
        docker.compose(project, files, ['up', '-d', '--no-build', '--pull', 'never', *wanted], env_file=env_file,
                       timeout=timeout + 120)
        containers = [f'{project}-{s}-1' for s in wanted]
        states = wait_running(docker, containers, timeout)
        ok, bad = classify_batch(containers, states)
        record = {'command': 'server-b up', 'namespace': manifest.namespace, 'project': project, 'at': utc_now(),
                  'services': wanted, 'ok': ok, 'failed': bad, 'complete': not bad, 'volume': b['expectedVolume'],
                  'kafkaVolume': b['expectedKafkaVolume']}
        record['recordFile'] = write_record(manifest, 'server-b-up', record)
    if bad:
        raise ToolError('PARTIAL_START', f'{len(bad)} PC B service(s) not running', record=record)
    return record


def stop(manifest: Manifest, docker: Docker, services=None) -> dict:
    b = _require_b(manifest)
    project, files, env_file = compose_invocation(manifest)
    wanted = list(services or b['services'])
    unknown = sorted(set(wanted) - set(b['services']))
    if unknown:
        raise ToolError('UNKNOWN_SERVICE', 'not a selected PC B service: ' + ', '.join(unknown))
    with NamespaceLock(manifest.lock_path, 'server-b stop'):
        docker.compose(project, files, ['stop', *wanted], env_file=env_file, timeout=300)
        record = {'command': 'server-b stop', 'namespace': manifest.namespace, 'project': project, 'at': utc_now(),
                  'stopped': wanted, 'note': 'stop only; store state and the Kafka/ClickHouse named volumes are kept'}
        record['recordFile'] = write_record(manifest, 'server-b-stop', record)
        return record


def status(manifest: Manifest, docker: Docker, http=httpx.request) -> dict:
    b = _require_b(manifest)
    project = b['project']
    containers = {s: f'{project}-{s}-1' for s in b['services']}
    states = docker.inspect(list(containers.values()))
    result = {'namespace': manifest.namespace, 'project': project, 'at': utc_now(), 'services': {}}
    for svc, name in containers.items():
        st = states.get(name)
        result['services'][svc] = {'running': bool(st and st['running']), 'restartCount': st['restartCount'] if st else None,
                                   'oomKilled': st['oomKilled'] if st else None, 'exists': st is not None}
    ping = http('GET', f'http://127.0.0.1:{b["clickhouseHostPort"]}/ping', timeout=5)
    result['clickhousePing'] = ping['status'] == 200 and ping['body'].strip() == b'Ok.'
    local_lb = http('GET', f'http://{b["bindIp"]}:{b["lbPort"]}/healthz', timeout=5)
    result['lbHealthz'] = local_lb['status']
    for field, key in (('volume', 'expectedVolume'), ('kafkaVolume', 'expectedKafkaVolume')):
        vol = docker.volume(b[key])
        result[field] = {'name': b[key], 'exists': vol is not None,
                         'owner': (vol or {}).get('labels', {}).get('com.docker.compose.project')}
    return result


def role_health(manifest: Manifest, docker: Docker) -> dict:
    """Backend readiness via `compose exec curl` (actuator is not exposed through the LB on purpose)."""
    project, files, env_file = compose_invocation(manifest)
    out = {}
    for svc in ('ingest-1', 'store', 'api'):
        code, body, err = docker.compose(project, files, ['exec', '-T', svc, 'curl', '-sS', '--max-time', '5',
                                                           'http://127.0.0.1:8080/actuator/health/readiness'],
                                         env_file=env_file, timeout=30, check=False)
        try:
            out[svc] = {'exit': code, 'status': json.loads(body).get('status')}
        except ValueError:
            out[svc] = {'exit': code, 'status': None, 'error': err.strip()[:200]}
    return out
