"""Immutable namespace manifest: what `prepare` generated and where it lives.

Loading re-checks, before any Docker call:
  * location: the file is `<localDataRoot>/scratch/QA-915/<namespace>/manifest.json` after resolving
    symlinks/junctions, and every referenced generated file resolves inside that root;
  * config: the normalized config still satisfies the prepare rules;
  * layout: namespace, devices, paths, groups (id/project/composeFile/service/device/container/db/buffer),
    simulator, observability (OPS-806: project, compose file, target files, networks) and PC B sections
    (project, services, volumes, image, ports, env/compose file) are exactly what `prepare.expected_layout`
    derives from the config — an edited `project` field is refused even when every file hash still matches;
  * content: generated Compose/env/target files still have the SHA-256 recorded at prepare time;
  * age: a PC B section prepared before BUF-306 (no Kafka named volume) is refused as MANIFEST_OUTDATED.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path

from .errors import ToolError

MANIFEST_SCHEMA = 1
MANIFEST_NAME = 'manifest.json'
SCRATCH_PARTS = ('scratch', 'QA-915')
RUN_RECORD_NAME = 'run-record.json'
LOCK_NAME = 'lock'
_HASH_KEY = 'sha256'


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for chunk in iter(lambda: f.read(1 << 20), b''):
            h.update(chunk)
    return h.hexdigest()


def namespace_root(data_root: Path, namespace: str) -> Path:
    return Path(data_root).joinpath(*SCRATCH_PARTS, namespace)


def _safe_relative(rel, what: str) -> None:
    if not isinstance(rel, str):
        raise ToolError('MANIFEST_PATH', f'{what} must be a string path')
    p = Path(rel)
    if p.is_absolute() or any(part in ('..', '') for part in p.parts) or '\\' in rel or not p.parts:
        raise ToolError('MANIFEST_PATH', f'{what} must be a relative path inside the namespace root: {rel}')


def service_devices(svc: dict) -> list[str]:
    """Devices one agent service reads: its bundle, or the single device of a per-device agent."""
    return svc.get('devices') or [svc['device']]


def _strip_hashes(section):
    if isinstance(section, dict):
        return {k: _strip_hashes(v) for k, v in section.items() if k != _HASH_KEY}
    if isinstance(section, list):
        return [_strip_hashes(v) for v in section]
    return section


class Manifest:
    def __init__(self, data: dict, path: Path):
        self.data = data
        self.path = Path(path)
        self.root = self.path.parent

    # 경로

    def rel(self, rel: str) -> Path:
        _safe_relative(rel, 'manifest path')
        p = self.root / rel
        resolved = p.resolve()
        try:
            resolved.relative_to(self.root)
        except ValueError:
            raise ToolError('MANIFEST_PATH', f'{rel} resolves outside the namespace root (symlink/junction?): '
                            f'{resolved.as_posix()}') from None
        return p

    @property
    def config(self) -> dict:
        return self.data['config']

    @property
    def namespace(self) -> str:
        return self.data['namespace']

    @property
    def role(self) -> str:
        return self.config['role']

    @property
    def devices(self) -> list[str]:
        return self.data['devices']

    @property
    def runs_root(self) -> Path:
        return self.rel(self.data['paths']['runs'])

    @property
    def sim_state(self) -> Path:
        return self.rel(self.data['paths']['simState'])

    @property
    def agent_state(self) -> Path:
        return self.rel(self.data['paths']['agentState'])

    @property
    def lock_path(self) -> Path:
        return self.rel(self.data['paths']['lock'])

    @property
    def run_record_path(self) -> Path:
        return self.rel(self.data['paths']['runRecord'])

    @property
    def records_dir(self) -> Path:
        return self.rel(self.data['paths']['records'])

    @property
    def groups(self) -> list[dict]:
        return self.data.get('groups', [])

    @property
    def simulator(self) -> dict:
        return self.data.get('simulator') or {}

    @property
    def obs(self) -> dict:
        """OPS-806 관측 project(role a/both). 없으면 빈 dict."""
        return self.data.get('obs') or {}

    @property
    def server_b(self) -> dict:
        return self.data.get('serverB') or {}

    @property
    def devices_per_agent(self) -> int:
        return self.config.get('devicesPerAgent', 1)

    def services(self, devices=None) -> list[dict]:
        """Flat agent list (group, service, device, container) in start order, optionally filtered.

        A bundled agent (devicesPerAgent > 1) is selected when any of its devices is wanted.
        """
        wanted = set(devices) if devices else None
        out = []
        for group in self.groups:
            for svc in group['services']:
                if wanted is None or not wanted.isdisjoint(service_devices(svc)):
                    out.append({**svc, 'group': group['id'], 'project': group['project'],
                                'composeFile': group['composeFile']})
        if wanted is not None:
            unknown = wanted - {d for s in out for d in service_devices(s)}
            if unknown:
                raise ToolError('UNKNOWN_DEVICE', 'devices not in this namespace: ' + ', '.join(sorted(unknown)))
        return out

    def has_role(self, role: str) -> bool:
        return self.role in (role, 'both')

    # 저장·검증

    def write(self) -> None:
        tmp = self.path.with_suffix('.tmp')
        tmp.write_text(json.dumps(self.data, ensure_ascii=False, indent=2), encoding='utf-8')
        tmp.replace(self.path)

    @classmethod
    def load(cls, path, verify_hashes: bool = True) -> 'Manifest':
        path = Path(path)
        try:
            data = json.loads(path.read_text(encoding='utf-8'))
        except OSError as e:
            raise ToolError('MANIFEST_UNREADABLE', f'cannot read manifest: {e}') from None
        except ValueError as e:
            raise ToolError('MANIFEST_INVALID', f'manifest is not JSON: {e}') from None
        if not isinstance(data, dict) or data.get('schemaVersion') != MANIFEST_SCHEMA:
            raise ToolError('MANIFEST_INVALID', f'manifest schemaVersion must be {MANIFEST_SCHEMA}')
        m = cls(data, path.resolve())
        m.validate(verify_hashes)
        return m

    def validate(self, verify_hashes: bool = True) -> None:
        from .config import recheck
        from .prepare import expected_layout
        d = self.data
        for key in ('namespace', 'config', 'devices', 'paths', 'root', 'groups'):
            if key not in d:
                raise ToolError('MANIFEST_INVALID', f'manifest lacks {key}')
        if not isinstance(d['config'], dict):
            raise ToolError('MANIFEST_INVALID', 'manifest config must be an object')
        recheck(d['config'])
        if self.path.name != MANIFEST_NAME:
            raise ToolError('MANIFEST_PATH', f'manifest must be named {MANIFEST_NAME}: {self.path}')
        expected_root = namespace_root(Path(d['config']['localDataRoot']), d['config']['namespace']).resolve()
        if self.root != expected_root:
            raise ToolError('MANIFEST_PATH', f'manifest is at {self.root} but describes {expected_root}; '
                            'do not move, copy or link namespaces')
        if Path(d['root']).resolve() != self.root:
            raise ToolError('MANIFEST_PATH', 'manifest root field does not match its location')

        server_b = d.get('serverB')
        if isinstance(server_b, dict) and 'expectedKafkaVolume' not in server_b:
            # BUF-306 moved PC B Kafka data from SRV208_SCRATCH/state/kafka to a project named volume. Resuming such a
            # namespace would silently start Kafka on an empty volume, so it is refused instead of reported as tampered.
            raise ToolError('MANIFEST_OUTDATED', 'this PC B namespace was prepared before BUF-306 (Kafka data on a '
                            'scratch bind mount); prepare a new namespace')
        expected = expected_layout(d['config'], self.root)
        expected['root'] = self.root.as_posix()
        actual = {k: _strip_hashes(d.get(k)) for k in expected}
        actual['root'] = Path(d['root']).resolve().as_posix()
        for key in expected:
            if actual[key] != expected[key]:
                raise ToolError('MANIFEST_TAMPERED', f'manifest {key} does not match the layout derived from its '
                                'config (edited project/service/path/device fields are refused)', field=key)
        for rel, _ in self.hashed_files():
            self.rel(rel)          # relative + resolves inside root
        # Every directory/file this tool later mounts or writes must resolve inside the namespace root at
        # load time, not only when a property is first used: a junction/symlink planted at any existing
        # ancestor (e.g. state/agents/<device>/db -> elsewhere) would otherwise make Docker bind-mount and
        # write outside the namespace. Non-existent tails are fine (resolve() keeps the existing prefix).
        for name, rel in d['paths'].items():
            _safe_relative(rel, f'paths.{name}')
            self.rel(rel)
        for g in d.get('groups', []):
            for s in g.get('services', []):
                for key in ('db', 'buffer', 'agentConf'):
                    if key in s:
                        self.rel(s[key])
        if isinstance(d.get('serverB'), dict) and d['serverB'].get('scratch'):
            self.rel(d['serverB']['scratch'])
        if self.obs:
            self.rel(self.obs['targetsDir'])     # 관측 에이전트가 읽기 전용으로 마운트하는 폴더
        if verify_hashes:
            self.verify_hashes()

    def hashed_files(self) -> list[tuple[str, str]]:
        files = [(g['composeFile'], g.get(_HASH_KEY)) for g in self.data.get('groups', [])]
        files.extend((s['agentConf'], s.get(_HASH_KEY)) for g in self.data.get('groups', [])
                     for s in g.get('services', []) if 'agentConf' in s)
        if self.simulator:
            files.append((self.simulator['composeFile'], self.simulator.get(_HASH_KEY)))
        if self.obs:
            files.append((self.obs['composeFile'], self.obs.get(_HASH_KEY)))
            files.extend((t['file'], t.get(_HASH_KEY)) for t in self.obs.get('targets', []))
        if self.server_b:
            files.append((self.server_b['envFile'], self.server_b.get(_HASH_KEY)))
        return files

    def verify_hashes(self) -> None:
        for rel, digest in self.hashed_files():
            p = self.rel(rel)
            if not p.is_file():
                raise ToolError('MANIFEST_TAMPERED', f'generated file missing: {rel}')
            actual = sha256_file(p)
            if not isinstance(digest, str) or actual != digest:
                raise ToolError('MANIFEST_TAMPERED', f'{rel} was modified after prepare (sha256 mismatch); '
                                'prepare a new namespace instead of editing generated files')
