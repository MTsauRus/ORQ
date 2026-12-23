"""Where a namespace's run folder lives (QA-916): a `data/` bind mount (default) or a Docker named volume.

Why a volume: on Docker Desktop a bind mount crosses the Windows/VM file share. The generator writing
there kept up with about 2,000 vehicles in real time; 5,000 took 141 s for 60 s of logs (≈27 MB/s). Writing
inside the VM, 5,000 kept up and about 7,000 is the limit (2026-11-03, Core Ultra 7 155H, WSL 16 cores, generation
time measured inside the container). The agents read the same folder, so they share the cost.

The host can no longer open the files in volume mode, so the host-side questions are answered through
short-lived python containers (dockerctl.Docker.helper: no network, removed on exit, volume read-only):
  * entries()        what is in runs/ (the single-run guards of preflight/runctl)
  * disk_checks()    free space inside the VM disk *and* on the host drive the VM disk grows on
  * source_manifest  the same source_manifest.build, run in a container; the output file lands in the
                     namespace folder under data/ so it can still be carried to PC B
  * remove_volume    the only way this tool deletes anything: one volume, after the source manifest
In bind mode every function behaves exactly as before (plain filesystem calls).
"""
from __future__ import annotations

import json
from pathlib import Path
import shutil

from .errors import ToolError
from .lock import NamespaceLock
from .manifest import Manifest
from .paths import is_within

LABEL_NS = 'oht.qa915.namespace'
LABEL_ROLE = 'oht.qa915.role'
ROLE = 'runs'
# 'data' in every container path: source_manifest.build refuses paths outside a data/ folder
C_RUNS = '/data/runs'
C_OUT = '/data/out'
C_REPO = '/repo'
JOB_NAME = '.source-manifest-job.json'
RESULT_NAME = '.source-manifest-result.json'
SCAN_TIMEOUT = 6 * 3600
PROBE = ('import json,os,shutil,sys\n'
         'p=sys.argv[1]\n'
         'u=shutil.disk_usage(p)\n'
         'e=sorted(os.listdir(p)) if sys.argv[2]=="1" else []\n'
         'print(json.dumps({"entries":e,"free":u.free,"total":u.total}))\n')


def volume_name(manifest: Manifest) -> str | None:
    return manifest.simulator.get('runsVolume')


def is_volume(manifest: Manifest) -> bool:
    return bool(volume_name(manifest))


def volume_state(manifest: Manifest, docker) -> dict:
    name = volume_name(manifest)
    v = docker.volume(name)
    if v is None:
        return {'name': name, 'exists': False, 'owned': None}
    labels = v['labels']
    owned = labels.get(LABEL_NS) == manifest.namespace and labels.get(LABEL_ROLE) == ROLE
    return {'name': name, 'exists': True, 'owned': owned, 'driver': v['driver'], 'labels': labels}


def _foreign(state: dict) -> ToolError:
    return ToolError('RUNS_VOLUME_FOREIGN', f'volume {state["name"]} exists but is not this namespace\'s run volume '
                     f'(labels {state.get("labels")}); use a new namespace', volume=state)


def ensure_volume(manifest: Manifest, docker) -> dict:
    """Create the run volume (start --simulator) or confirm it is ours."""
    state = volume_state(manifest, docker)
    if not state['exists']:
        docker.volume_create(state['name'], {LABEL_NS: manifest.namespace, LABEL_ROLE: ROLE})
        state = {**volume_state(manifest, docker), 'created': True}
    if not state['owned']:
        raise _foreign(state)
    return state


def require_volume(manifest: Manifest, docker) -> dict:
    state = volume_state(manifest, docker)
    if not state['exists']:
        raise ToolError('RUNS_VOLUME_MISSING', f'run volume {state["name"]} does not exist; `start --simulator` creates '
                        'it (or it was removed)', volume=state)
    if not state['owned']:
        raise _foreign(state)
    return state


def probe(manifest: Manifest, docker, list_entries: bool = True) -> dict:
    """Entries and free space of the run volume. A missing volume is empty; its free space is that of the
    Docker VM disk the volume would be created on (same local driver disk)."""
    state = volume_state(manifest, docker)
    if state['exists'] and not state['owned']:
        raise _foreign(state)
    mounts = [f'{state["name"]}:{C_RUNS}:ro'] if state['exists'] else []
    path = C_RUNS if state['exists'] else '/'
    code, out, err = docker.helper('runs-probe', manifest.config['simulatorImage'], mounts,
                                   ['-I', '-c', PROBE, path, '1' if state['exists'] and list_entries else '0'])
    if code != 0:
        raise ToolError('RUNS_PROBE_FAILED', f'could not inspect run volume {state["name"]} ({code}): {err.strip()[:400]}')
    try:
        result = json.loads(out.strip().splitlines()[-1])
    except (ValueError, IndexError):
        raise ToolError('RUNS_PROBE_FAILED', 'run volume probe did not return JSON') from None
    return {**result, 'volume': state}


def entries(manifest: Manifest, docker=None) -> list[str]:
    """Top-level names in runs/ (sorted), whichever storage it uses."""
    if not is_volume(manifest):
        root = manifest.runs_root
        return sorted(p.name for p in root.iterdir()) if root.is_dir() else []
    if docker is None:
        raise ToolError('DOCKER_REQUIRED', 'runsStorage volume: listing runs/ needs Docker')
    return probe(manifest, docker)['entries']


def disk_checks(manifest: Manifest, docker) -> list[dict]:
    """`disk_free_floor` on the host drive (always); in volume mode also inside the Docker VM disk, which grows
    on a host drive and does not shrink by itself — both must clear the floor."""
    from .preflight import check
    floor = manifest.config['diskFreeFloorBytes']
    usage = shutil.disk_usage(manifest.root)
    checks = [check('disk_free_floor', usage.free >= floor, free=usage.free, floor=floor, total=usage.total)]
    if is_volume(manifest):
        try:
            p = probe(manifest, docker, list_entries=False)
            checks.append(check('runs_volume_disk_free_floor', p['free'] >= floor, free=p['free'], floor=floor,
                                total=p['total'], volume=p['volume']['name'],
                                note='inside the Docker VM disk; it grows on the host drive and is not shrunk '
                                     'by removing a volume (see bench/multi_agent/README.md)'))
        except ToolError as e:
            checks.append(check('runs_volume_disk_free_floor', False, error=str(e)))
    return checks


def volume_check(manifest: Manifest, docker) -> dict:
    """preflight: the volume is absent (start creates it) or already ours."""
    from .preflight import check
    state = volume_state(manifest, docker)
    return check('runs_volume', not state['exists'] or bool(state['owned']), **state,
                 note='absent before start is fine (start --simulator creates it); a foreign label is refused')


def build_source_manifest(manifest: Manifest, docker, run_id: str, out_path: Path, byfile, run_state,
                          progress_source, floor: int) -> dict:
    """source_manifest.build inside a container that mounts the volume read-only and the namespace folder.
    Same code and line rules as bind mode, so the JSONL is identical apart from generatedAt."""
    state = require_volume(manifest, docker)
    out_path = Path(out_path)
    if not is_within(out_path, manifest.root):
        raise ToolError('INVALID_ARGS', f'runsStorage volume: --out must be inside the namespace folder '
                        f'{manifest.root.as_posix()} (the scan container mounts only that folder)')
    rel = out_path.resolve().relative_to(manifest.root.resolve()).as_posix()
    job = {'runDir': f'{C_RUNS}/{run_id}', 'runId': run_id, 'devices': manifest.devices, 'out': f'{C_OUT}/{rel}',
           'byFile': byfile, 'runState': run_state, 'progressSource': progress_source, 'diskFloor': floor,
           'result': f'{C_OUT}/{RESULT_NAME}'}
    job_path, result_path = manifest.root / JOB_NAME, manifest.root / RESULT_NAME
    result_path.unlink(missing_ok=True)
    job_path.write_text(json.dumps(job), encoding='utf-8')
    repo = Path(manifest.config['repoRoot'])
    mounts = [f'{state["name"]}:{C_RUNS}:ro', f'{(repo / "bench").as_posix()}:{C_REPO}/bench:ro',
              f'{manifest.root.as_posix()}:{C_OUT}']
    # -E -s, not -I: -I would drop the working directory (/repo) from sys.path and bench would not import
    code, out, err = docker.helper('source-manifest', manifest.config['simulatorImage'], mounts,
                                   ['-E', '-s', '-m', 'bench.multi_agent.source_manifest', f'{C_OUT}/{JOB_NAME}'],
                                   workdir=C_REPO, timeout=SCAN_TIMEOUT)
    try:
        result = json.loads(result_path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        raise ToolError('SOURCE_MANIFEST_FAILED', f'scan container exited {code} without a result: '
                        f'{err.strip()[:800]}') from None
    finally:
        job_path.unlink(missing_ok=True)
    result_path.unlink(missing_ok=True)
    if 'error' in result:
        raise ToolError(result['error'], result.get('message', ''),
                        **{k: v for k, v in result.items() if k not in ('error', 'message')})
    result['path'] = out_path.as_posix()
    result['scannedIn'] = {'container': True, 'volume': state['name']}
    return result


def remove_volume(manifest: Manifest, docker, force: bool = False) -> dict:
    """Delete this namespace's run volume. Refused before a source manifest exists (unless force) and while any
    namespace container runs. Stopped simulator/agent containers of this namespace still reference the volume,
    so they are removed first (`docker rm` without -f; their tail DB/buffer volumes are kept)."""
    from .runctl import read_record
    if not is_volume(manifest):
        raise ToolError('NOT_VOLUME_MODE', 'this namespace keeps runs/ in a data/ folder (runsStorage bind)')
    with NamespaceLock(manifest.lock_path, 'runs-volume remove'):
        state = volume_state(manifest, docker)
        if not state['exists']:
            return {'volume': state['name'], 'removed': False, 'reason': 'ALREADY_ABSENT'}
        if not state['owned']:
            raise _foreign(state)
        record = read_record(manifest)
        run_id = (record or {}).get('runId')
        manifests = sorted(manifest.root.glob(f'source-manifest-{run_id}.jsonl')) if run_id else []
        if not manifests and not force:
            raise ToolError('SOURCE_MANIFEST_MISSING', 'no source manifest for this namespace yet; build it first '
                            '(source-manifest) or pass --force to discard the run files', runId=run_id)
        names = [s['container'] for s in manifest.services()] + [manifest.simulator['container']]
        states = docker.inspect(names)
        running = [n for n, s in states.items() if s and s['running']]
        if running:
            raise ToolError('CONTAINERS_RUNNING', f'{len(running)} container(s) of this namespace still run; '
                            '`stop --simulator` first', running=running[:10])
        existing = [n for n, s in states.items() if s]
        if existing:
            code, err = docker.remove_containers(existing)
            if code != 0:
                raise ToolError('DOCKER_FAILED', f'docker rm failed: {err.strip()[:800]}', containers=existing[:10])
        code, err = docker.volume_remove(state['name'])
        if code != 0:
            raise ToolError('DOCKER_FAILED', f'docker volume rm {state["name"]} failed: {err.strip()[:800]}')
        return {'volume': state['name'], 'removed': True, 'containersRemoved': len(existing),
                'sourceManifest': manifests[0].as_posix() if manifests else None, 'forced': bool(force and not manifests),
                'note': 'the Docker VM disk does not shrink by itself; see bench/multi_agent/README.md'}
