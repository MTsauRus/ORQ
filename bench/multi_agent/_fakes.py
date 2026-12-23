"""Test doubles: an in-memory `docker` backend for dockerctl.Docker and a config factory.

Nothing here touches Docker, the network or data/. Synthetic names only.
"""
from __future__ import annotations

import json
from pathlib import Path

from .config import normalize

REPO_ROOT = Path(__file__).resolve().parents[2]
MEMINFO_8G_HALF_USED = 'MemTotal:        8388608 kB\nMemFree:         1000000 kB\nMemAvailable:    4194304 kB\n'


def make_config(data_root: Path, **overrides) -> dict:
    raw = {
        'schemaVersion': 1, 'namespace': 'ut-ns', 'role': 'a', 'vehicles': 3, 'devicePrefix': 'TST',
        'targetHost': '192.168.50.20', 'targetPort': 18100, 'localDataRoot': str(data_root),
        'repoRoot': str(REPO_ROOT), 'agentMemoryLimit': '64m', 'diskFreeFloor': '1k', 'durationSec': 60,
        'drainTimeoutSec': 30, 'groupSize': 200, 'startBatchSize': 2,
    }
    raw.update(overrides)
    return normalize(raw)


def meminfo(total_kb: int, available_kb: int) -> str:
    return f'MemTotal:        {total_kb} kB\nMemFree:         {available_kb // 2} kB\nMemAvailable:    {available_kb} kB\n'


def evidence(label='normal', per_agent=10 * 1024 ** 2, fixed=2 * 1024 ** 3, running=10, vm_total=8 * 1024 ** 3):
    """A synthetic evidence record as `measure` would write it."""
    return {'record': 'evidence', 'schemaVersion': 1, 'namespace': 'prev-ns', 'label': label, 'at': '2026-01-01T00:00:00Z',
            'samples': 10, 'intervalSec': 2.0, 'runningAgents': running, 'vmTotal': vm_total,
            'vmUsedPeak': fixed + per_agent * running, 'containerSumPeak': per_agent * running,
            'containerMaxPeak': per_agent, 'fixedBaseline': fixed, 'fixedBasis': 'baselineRecord',
            'vmIncrementPerAgent': per_agent, 'perAgentBytes': per_agent, 'threshold': 0.7}


class FakeDockerBackend:
    """Call `backend.run` as the Docker(run=...) injection. Keeps container state per name."""

    def __init__(self, images=(), meminfo=MEMINFO_8G_HALF_USED, mem_total=8 * 1024 ** 3):
        self.images = set(images)
        self.containers: dict[str, dict] = {}
        self.fail_services: set[str] = set()      # services whose container never starts
        self.oom_services: set[str] = set()       # services that start then show OOMKilled
        self.compose_configs: dict[str, dict] = {}  # project → rendered config json
        self.stats: dict[str, str] = {}
        self.networks: list[dict] = []
        self.volumes: dict[str, dict] = {}
        self.meminfo = meminfo
        self.mem_total = mem_total
        self.calls: list[list[str]] = []
        self.compose_exit = 0
        # runsStorage volume (QA-916): a named volume is a host folder under volume_root (must be under a data/ dir)
        self.volume_root: Path | None = None
        self.vm_disk_free = 500 * 1024 ** 3
        self.vm_disk_total = 1024 ** 4
        self.helper_exit = 0

    def volume_dir(self, name: str) -> Path:
        return self.volume_root / name

    # helpers for tests
    def container_running(self, name: str) -> bool:
        c = self.containers.get(name)
        return bool(c and c['running'])

    def run(self, args, timeout, env):
        self.calls.append(list(args))
        if args[:2] == ['docker', 'compose']:
            return self._compose(args)
        if args[:2] == ['docker', 'inspect']:
            names = args[args.index('{{json .}}') + 1:]
            out = []
            missing = []
            for n in names:
                c = self.containers.get(n)
                if c is None:
                    missing.append(n)
                    continue
                out.append(json.dumps({'Name': '/' + n, 'RestartCount': c['restartCount'],
                                       'State': {'Running': c['running'], 'Status': 'running' if c['running'] else 'exited',
                                                 'OOMKilled': c['oomKilled'], 'ExitCode': c['exitCode'],
                                                 'StartedAt': '2026-01-01T00:00:00Z'},
                                       'Config': {'Image': c.get('image'), 'Labels': c.get('labels', {})}}))
            return (1 if missing else 0), '\n'.join(out) + '\n', '\n'.join(f'No such object: {m}' for m in missing)
        if args[:3] == ['docker', 'image', 'inspect']:
            ref = args[-1]
            return (0, 'sha256:' + ('0' * 8) + ref.replace('/', '_').replace(':', '_') + '\n', '') \
                if ref in self.images else (1, '', f'No such image: {ref}')
        if args[:2] == ['docker', 'info']:
            return 0, json.dumps({'NCPU': 8, 'MemTotal': self.mem_total, 'ServerVersion': '29.6.1',
                                  'OSType': 'linux', 'OperatingSystem': 'Docker Desktop', 'Name': 'fake'}), ''
        if args[:2] == ['docker', 'version']:
            return 0, '29.6.1\n', ''
        if args[:2] == ['docker', 'stats']:
            names = args[args.index('{{json .}}') + 1:]
            rows = [json.dumps({'Name': n, 'MemUsage': self.stats.get(n, '10MiB / 64MiB')}) for n in names
                    if n in self.containers]
            return 0, '\n'.join(rows) + '\n', ''
        if args[:4] == ['docker', 'network', 'ls', '-q']:
            return 0, '\n'.join(f'id{i}' for i in range(len(self.networks))) + '\n', ''
        if args[:3] == ['docker', 'network', 'inspect']:
            rows = [json.dumps({'Name': n['name'], 'Driver': 'bridge', 'Labels': {},
                                'IPAM': {'Config': [{'Subnet': s} for s in n['subnets']]}}) for n in self.networks]
            return 0, '\n'.join(rows) + '\n', ''
        if args[:3] == ['docker', 'volume', 'inspect']:
            name = args[-1]
            v = self.volumes.get(name)
            return (0, json.dumps({'Name': name, 'Driver': 'local', 'Labels': v}) + '\n', '') if v is not None \
                else (1, '', 'no such volume')
        if args[:2] == ['docker', 'run'] and args[-1] == '/proc/meminfo':
            return 0, self.meminfo, ''
        if args[:3] == ['docker', 'volume', 'create']:
            labels = dict(a.split('=', 1) for a in args[4:-1:2])
            self.volumes[args[-1]] = labels
            if self.volume_root is not None:
                self.volume_dir(args[-1]).mkdir(parents=True, exist_ok=True)
            return 0, args[-1] + '\n', ''
        if args[:3] == ['docker', 'volume', 'rm']:
            if self.volumes.pop(args[-1], None) is None:
                return 1, '', 'no such volume'
            return 0, args[-1] + '\n', ''
        if args[:2] == ['docker', 'rm']:
            busy = [n for n in args[2:] if self.containers.get(n, {}).get('running')]
            if busy:
                return 1, '', f'cannot remove running container {busy[0]}'
            for n in args[2:]:
                self.containers.pop(n, None)
            return 0, '', ''
        if args[:2] == ['docker', 'run'] and 'oht.qa915.helper=runs-probe' in args:
            return self._probe(args)
        if args[:2] == ['docker', 'run'] and 'oht.qa915.helper=source-manifest' in args:
            return self._scan(args)
        raise AssertionError(f'unexpected docker call: {args}')

    @staticmethod
    def _mounts(args) -> dict:
        """container path → source ('vol:<name>' or a host path) from `-v src:dst[:ro]` values."""
        out = {}
        for i, a in enumerate(args):
            if a == '-v':
                spec = args[i + 1]
                parts = spec.rsplit(':', 2) if spec.endswith(':ro') else spec.rsplit(':', 1)
                src, dst = parts[0], parts[1]
                out[dst] = src if (len(src) > 1 and src[1] == ':') or src.startswith('/') else 'vol:' + src
        return out

    def _host(self, mounts: dict, path: str) -> Path:
        for dst in sorted(mounts, key=len, reverse=True):
            if path == dst or path.startswith(dst + '/'):
                src = mounts[dst]
                base = self.volume_dir(src[4:]) if src.startswith('vol:') else Path(src)
                rest = path[len(dst):].lstrip('/')
                return base / rest if rest else base
        raise AssertionError(f'unmounted container path {path}')

    def _probe(self, args):
        if self.helper_exit:
            return self.helper_exit, '', 'fake helper failure'
        mounts = self._mounts(args)
        path, listing = args[-2], args[-1] == '1'
        entries = sorted(p.name for p in self._host(mounts, path).iterdir()) if listing else []
        return 0, json.dumps({'entries': entries, 'free': self.vm_disk_free, 'total': self.vm_disk_total}) + '\n', ''

    def _scan(self, args):
        """Run source_manifest.run_job on the host with container paths mapped back through the -v mounts."""
        from . import source_manifest
        mounts = self._mounts(args)
        job_path = self._host(mounts, args[-1])
        job = json.loads(job_path.read_text(encoding='utf-8'))
        for key in ('runDir', 'out', 'result'):
            job[key] = str(self._host(mounts, job[key]))
        local = job_path.with_name(job_path.name + '.host')
        local.write_text(json.dumps(job), encoding='utf-8')
        try:
            return source_manifest.run_job(local), '', ''
        finally:
            local.unlink()

    def _compose(self, args):
        project = args[args.index('-p') + 1]
        rest = args[args.index('-p') + 2:]
        while rest and rest[0] == '-f':
            rest = rest[2:]
        if rest[:3] == ['config', '--format', 'json']:
            cfg = self.compose_configs.get(project)
            return (0, json.dumps(cfg), '') if cfg is not None else (1, '', 'no fake config')
        if rest[0] == 'up':
            services = [a for a in rest[1:] if not a.startswith('-') and a != 'never']
            for svc in services:
                name = f'{project}-{svc}-1'
                if svc in self.fail_services:
                    continue
                self.containers[name] = {'running': True, 'restartCount': 0, 'oomKilled': svc in self.oom_services,
                                         'exitCode': 0, 'image': 'fake'}
            return self.compose_exit, '', '' if self.compose_exit == 0 else 'fake compose failure'
        if rest[0] == 'stop':
            for svc in rest[1:]:
                name = f'{project}-{svc}-1'
                if name in self.containers:
                    self.containers[name]['running'] = False
            return 0, '', ''
        if rest[0] == 'exec':
            return 0, json.dumps({'status': 'UP'}), ''
        raise AssertionError(f'unexpected compose call: {args}')
