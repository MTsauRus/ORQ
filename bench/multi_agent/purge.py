"""`purge`: remove one finished namespace's Docker leftovers so experiments do not pile up (2026-11-12).

Every launch makes a new namespace (one run per namespace stays the rule), and `stop` never deletes anything,
so stopped containers and their volumes accumulated (one PC: 242 exited containers · 746 volumes · 257 GB).
`purge` deletes, for the namespace named by the manifest only:
  containers  agent containers · simulator · observability agent (stopped ones; a running one refuses)
  volumes     per-agent tail DB / buffer (devicesPerAgent > 1) · run volume (runsStorage=volume) · obs WAL
  folders     runs/ and state/agents/ under the namespace root (bind mode run files and per-agent state)
It keeps manifest.json, records/, run record, source manifests and the config — the evidence of the run.

Refused while a container of the namespace runs, and for a namespace that ran but has no source manifest yet
(the run files are the only copy until then) unless --force or the run was continuous (files rotated away). A namespace that never ran has nothing to keep.
"""
from __future__ import annotations

import datetime as dt
import json
import shutil

from . import runsstore
from .errors import ToolError
from .lock import NamespaceLock
from .manifest import Manifest

PURGED_NAME = 'purged.json'
OBS_VOLUME = 'wal'


def purged_path(manifest: Manifest):
    return manifest.root / PURGED_NAME


def is_purged(manifest: Manifest) -> bool:
    return purged_path(manifest).exists()


def targets(manifest: Manifest) -> dict:
    """Names this namespace created (all derived from the manifest, nothing from a docker listing)."""
    containers = [s['container'] for s in manifest.services()]
    volumes = []
    for s in manifest.services():
        volumes += [v for v in (s.get('dbVolume'), s.get('bufferVolume')) if v]
    if manifest.simulator:
        containers.append(manifest.simulator['container'])
        if runsstore.is_volume(manifest):
            volumes.append(runsstore.volume_name(manifest))
    if manifest.obs:
        project = manifest.obs['project']
        containers += [f'{project}-{svc}-1' for svc in manifest.obs.get('services', [])]
        volumes.append(f'{project}_{OBS_VOLUME}')
    return {'containers': containers, 'volumes': volumes}


def purge(manifest: Manifest, docker, force: bool = False) -> dict:
    from .runctl import read_record
    if not manifest.simulator:
        raise ToolError('NO_SIMULATOR', 'purge is for the generator PC (role a/both) namespace')
    if is_purged(manifest):
        return {'namespace': manifest.namespace, 'purged': False, 'reason': 'ALREADY_PURGED'}
    with NamespaceLock(manifest.lock_path, 'purge'):
        record = read_record(manifest)
        run_id = (record or {}).get('runId')
        manifests = sorted(manifest.root.glob(f'source-manifest-{run_id}.jsonl')) if run_id else []
        # 연속 발생(continuous)은 발생기가 지난 파일을 지워 source-manifest 를 만들 수 없다 — 지킬 원본이 없다.
        if record and not manifests and not force and not manifest.config.get('continuous'):
            raise ToolError('SOURCE_MANIFEST_MISSING', 'this namespace ran but has no source manifest yet; build it first '
                            '(source-manifest) or pass --force to discard the run files', runId=run_id)
        t = targets(manifest)
        states = docker.inspect(t['containers'])
        running = [n for n, s in states.items() if s and s['running']]
        if running:
            raise ToolError('CONTAINERS_RUNNING', f'{len(running)} container(s) of this namespace still run; '
                            '`stop --simulator` first', running=running[:10])
        existing = [n for n, s in states.items() if s]
        if existing:
            code, err = docker.remove_containers(existing)
            if code != 0:
                raise ToolError('DOCKER_FAILED', f'docker rm failed: {err.strip()[:800]}', containers=existing[:10])
        removed, failed = [], []
        for name in t['volumes']:
            v = docker.volume(name)
            if v is None:
                continue
            if name == runsstore.volume_name(manifest) and not runsstore.volume_state(manifest, docker)['owned']:
                failed.append({'volume': name, 'error': 'not this namespace\'s run volume (labels differ)'})
                continue
            code, err = docker.volume_remove(name)
            (removed.append(name) if code == 0 else failed.append({'volume': name, 'error': err.strip()[:300]}))
        folders = []
        for path in (manifest.runs_root, manifest.agent_state):
            if path.exists() and any(path.iterdir()):
                shutil.rmtree(path)
                path.mkdir(parents=True, exist_ok=True)
                folders.append(path.relative_to(manifest.root).as_posix())
        result = {'namespace': manifest.namespace, 'purged': not failed, 'runId': run_id,
                  'sourceManifest': manifests[0].as_posix() if manifests else None, 'forced': bool(force and record and not manifests),
                  'containersRemoved': len(existing), 'volumesRemoved': removed, 'volumesFailed': failed, 'foldersEmptied': folders,
                  'at': dt.datetime.now(dt.timezone.utc).isoformat(timespec='seconds'),
                  'note': 'the Docker VM disk does not shrink by itself; see bench/multi_agent/README.md'}
        if not failed:
            purged_path(manifest).write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
        return result
