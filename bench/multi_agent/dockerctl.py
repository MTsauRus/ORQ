"""Thin `docker` / `docker compose` wrapper. Every call is an explicit subprocess with a timeout.

Injected `run(args, timeout, env) -> (code, stdout, stderr)` makes it testable without Docker.
Nothing here prunes or touches projects outside the names it is given; the only removals (one named volume,
named stopped containers) are called by `runs-volume remove` (runsstore.remove_volume).
"""
from __future__ import annotations

import json
import os
import re
import subprocess

from .errors import ToolError

_MEM_RE = re.compile(r'^\s*([\d.]+)\s*([KMGT]?i?B)\s*/', re.IGNORECASE)
_UNITS = {'B': 1, 'KB': 1000, 'MB': 1000 ** 2, 'GB': 1000 ** 3, 'TB': 1000 ** 4,
          'KIB': 1024, 'MIB': 1024 ** 2, 'GIB': 1024 ** 3, 'TIB': 1024 ** 4}


def parse_mem_usage(text: str) -> int | None:
    """'12.3MiB / 64MiB' → bytes of the used part."""
    m = _MEM_RE.match(text or '')
    if not m:
        return None
    return int(float(m.group(1)) * _UNITS[m.group(2).upper()])


def sanitized_env(base=None) -> dict:
    """Process env without OHT_*/SRV208_* so a stray shell variable cannot override generated env files."""
    env = dict(os.environ if base is None else base)
    for key in list(env):
        if key.startswith('OHT_') or key.startswith('SRV208_') or key.startswith('OPS804_'):
            del env[key]
    return env


def _subprocess_run(args, timeout, env):
    try:
        proc = subprocess.run(args, capture_output=True, text=True, timeout=timeout, env=env,
                              encoding='utf-8', errors='replace')
    except FileNotFoundError:
        raise ToolError('DOCKER_MISSING', f'{args[0]} is not installed or not on PATH') from None
    except subprocess.TimeoutExpired:
        raise ToolError('DOCKER_TIMEOUT', f'{" ".join(args[:4])} … timed out after {timeout}s') from None
    return proc.returncode, proc.stdout, proc.stderr


class Docker:
    def __init__(self, run=None, env=None):
        self._run = run or _subprocess_run
        self.env = sanitized_env(env)
        self.calls: list[list[str]] = []

    def run(self, args: list[str], timeout: float = 120, check: bool = True):
        self.calls.append(list(args))
        code, out, err = self._run(list(args), timeout, self.env)
        if check and code != 0:
            raise ToolError('DOCKER_FAILED', f'{" ".join(args[:3])} failed ({code}): {err.strip()[:800]}',
                            command=args, exitCode=code)
        return code, out, err

    # compose

    def compose_args(self, project: str, files: list[str], env_file: str | None = None) -> list[str]:
        args = ['docker', 'compose']
        if env_file:
            args += ['--env-file', env_file]
        args += ['-p', project]
        for f in files:
            args += ['-f', f]
        return args

    def compose(self, project, files, args, env_file=None, timeout=300, check=True):
        return self.run(self.compose_args(project, files, env_file) + list(args), timeout=timeout, check=check)

    def compose_config_json(self, project, files, services=(), env_file=None) -> dict:
        _, out, _ = self.compose(project, files, ['config', '--format', 'json', *services], env_file=env_file,
                                 timeout=180)
        try:
            return json.loads(out)
        except ValueError:
            raise ToolError('DOCKER_FAILED', 'docker compose config did not return JSON') from None

    # inspection (read-only)

    def inspect(self, names: list[str]) -> dict:
        """name → summary dict, or None when the container does not exist."""
        result = {n: None for n in names}
        if not names:
            return result
        code, out, _ = self.run(['docker', 'inspect', '--format', '{{json .}}', *names], check=False)
        for line in out.splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                raw = json.loads(line)
            except ValueError:
                continue
            name = raw.get('Name', '').lstrip('/')
            state = raw.get('State', {})
            summary = {
                'name': name,
                'running': bool(state.get('Running')),
                'status': state.get('Status'),
                'restartCount': int(raw.get('RestartCount', 0)),
                'oomKilled': bool(state.get('OOMKilled')),
                'exitCode': state.get('ExitCode'),
                'startedAt': state.get('StartedAt'),
                'image': raw.get('Config', {}).get('Image'),
                'labels': raw.get('Config', {}).get('Labels') or {},
            }
            if name in result:
                result[name] = summary
        return result

    def image_id(self, ref: str) -> str | None:
        code, out, _ = self.run(['docker', 'image', 'inspect', '--format', '{{.Id}}', ref], check=False)
        return out.strip() if code == 0 and out.strip() else None

    def info(self) -> dict:
        _, out, _ = self.run(['docker', 'info', '--format', '{{json .}}'])
        try:
            raw = json.loads(out)
        except ValueError:
            raise ToolError('DOCKER_FAILED', 'docker info did not return JSON') from None
        return {'ncpu': raw.get('NCPU'), 'memTotal': raw.get('MemTotal'), 'serverVersion': raw.get('ServerVersion'),
                'osType': raw.get('OSType'), 'operatingSystem': raw.get('OperatingSystem'),
                'name': raw.get('Name')}

    def version(self) -> str | None:
        code, out, _ = self.run(['docker', 'version', '--format', '{{.Server.Version}}'], check=False)
        return out.strip() if code == 0 else None

    def stats(self, names: list[str]) -> dict:
        """name → memory usage bytes (None when unparsable). docker stats --no-stream is a point sample."""
        result = {n: None for n in names}
        if not names:
            return result
        code, out, _ = self.run(['docker', 'stats', '--no-stream', '--format', '{{json .}}', *names],
                                timeout=120, check=False)
        for line in out.splitlines():
            try:
                row = json.loads(line)
            except ValueError:
                continue
            if row.get('Name') in result:
                result[row['Name']] = parse_mem_usage(row.get('MemUsage', ''))
        return result

    def networks(self) -> list[dict]:
        _, out, _ = self.run(['docker', 'network', 'ls', '-q'])
        ids = [i for i in out.split() if i]
        if not ids:
            return []
        code, out, _ = self.run(['docker', 'network', 'inspect', '--format', '{{json .}}', *ids], check=False)
        nets = []
        for line in out.splitlines():
            try:
                raw = json.loads(line)
            except ValueError:
                continue
            subnets = [c.get('Subnet') for c in (raw.get('IPAM') or {}).get('Config') or [] if c.get('Subnet')]
            nets.append({'name': raw.get('Name'), 'driver': raw.get('Driver'), 'subnets': subnets,
                         'project': (raw.get('Labels') or {}).get('com.docker.compose.project')})
        return nets

    def volume(self, name: str) -> dict | None:
        code, out, _ = self.run(['docker', 'volume', 'inspect', '--format', '{{json .}}', name], check=False)
        if code != 0:
            return None
        try:
            raw = json.loads(out.strip().splitlines()[0])
        except (ValueError, IndexError):
            return None
        return {'name': raw.get('Name'), 'labels': raw.get('Labels') or {}, 'driver': raw.get('Driver')}

    def volume_create(self, name: str, labels: dict) -> None:
        args = ['docker', 'volume', 'create']
        for k, v in labels.items():
            args += ['--label', f'{k}={v}']
        self.run(args + [name])

    def volume_remove(self, name: str):
        """Only the one volume named. Returns (code, stderr) so the caller can report Docker's refusal."""
        code, _, err = self.run(['docker', 'volume', 'rm', name], check=False)
        return code, err

    def remove_containers(self, names: list[str]):
        """`docker rm` of stopped containers only (no -f): Docker refuses a running one."""
        code, _, err = self.run(['docker', 'rm', *names], check=False)
        return code, err

    def helper(self, kind: str, image: str, mounts: list[str], python_args: list[str], workdir: str | None = None,
               timeout: float = 120):
        """Short-lived python container: no network, removed on exit, labelled so it is never mistaken for an agent.
        `mounts` are `-v` values; a named volume that does not exist would be created by `docker run`, so callers
        check it first."""
        args = ['docker', 'run', '--rm', '--network', 'none', '--label', f'oht.qa915.helper={kind}',
                '-e', 'PYTHONDONTWRITEBYTECODE=1']
        for m in mounts:
            args += ['-v', m]
        if workdir:
            args += ['-w', workdir]
        args += ['--entrypoint', 'python', image, *python_args]
        return self.run(args, timeout=timeout, check=False)

    def meminfo(self, image: str) -> str:
        """Read the Docker VM's /proc/meminfo through a short-lived container (no network, no mounts)."""
        _, out, _ = self.run(['docker', 'run', '--rm', '--network', 'none', '--entrypoint', 'cat', image,
                              '/proc/meminfo'], timeout=60)
        return out
