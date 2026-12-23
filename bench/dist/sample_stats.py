"""OPS-814 · 노트북별 Docker 자원 표본. 한 compose project 의 컨테이너 CPU · 메모리 · 네트워크 · 디스크와 Docker VM 메모리를
일정 간격으로 표본화해 JSON 으로 남긴다(QA-915 `measure` 와 같은 방식, 서버 project 용). 로그 원문은 읽지 않는다.

    python bench/dist/sample_stats.py --project oht-dist --seconds 120 --interval 2 \
        --label 2way-s --output data/scratch/OPS-814/stats/2way-s.json

- 값은 `docker stats --no-stream` 표본이라 순간 최대를 보장하지 않는다(간격 + 관측 비용).
- VM 메모리는 그 project 의 컨테이너 하나에서 `cat /proc/meminfo` 를 읽는다(Docker Desktop 은 VM 전체 값). 컨테이너가 없으면 생략.
- 출력은 이 저장소의 data/ 아래에만 쓴다(원문 없는 숫자지만 시험 산출물 규칙을 같게 둔다).
표준 라이브러리만 쓴다.
"""
from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
UNITS = {'B': 1, 'kB': 1000, 'KB': 1000, 'KiB': 1024, 'MB': 1000 ** 2, 'MiB': 1024 ** 2,
         'GB': 1000 ** 3, 'GiB': 1024 ** 3, 'TB': 1000 ** 4, 'TiB': 1024 ** 4}
SIZE = re.compile(r'^\s*([0-9]*\.?[0-9]+)\s*([A-Za-z]+)\s*$')


def parse_size(text: str) -> int | None:
    m = SIZE.match(text or '')
    if not m or m.group(2) not in UNITS:
        return None
    return int(float(m.group(1)) * UNITS[m.group(2)])


def parse_pair(text: str) -> tuple[int | None, int | None]:
    left, _, right = (text or '').partition('/')
    return parse_size(left), parse_size(right)


def parse_stats_line(line: str) -> dict | None:
    """`docker stats --no-stream --format '{{json .}}'` 한 줄 → 숫자 dict."""
    try:
        raw = json.loads(line)
    except json.JSONDecodeError:
        return None
    cpu = (raw.get('CPUPerc') or '').rstrip('%')
    mem_used, mem_limit = parse_pair(raw.get('MemUsage', ''))
    net_rx, net_tx = parse_pair(raw.get('NetIO', ''))
    blk_r, blk_w = parse_pair(raw.get('BlockIO', ''))
    return {'name': raw.get('Name'), 'id': raw.get('ID') or raw.get('Container'),
            'cpu_pct': float(cpu) if cpu.replace('.', '', 1).isdigit() else None,
            'mem_bytes': mem_used, 'mem_limit_bytes': mem_limit,
            'net_rx_bytes': net_rx, 'net_tx_bytes': net_tx, 'blk_read_bytes': blk_r, 'blk_write_bytes': blk_w,
            'pids': int(raw['PIDs']) if str(raw.get('PIDs', '')).isdigit() else None}


def parse_meminfo(text: str) -> dict:
    out = {}
    for line in text.splitlines():
        key, _, rest = line.partition(':')
        parts = rest.split()
        if key in ('MemTotal', 'MemAvailable', 'MemFree', 'Cached', 'SwapTotal', 'SwapFree') and parts and parts[0].isdigit():
            out[key] = int(parts[0]) * 1024
    return out


def summarize(samples: list[dict]) -> dict:
    per = {}
    vm_avail = []
    for s in samples:
        for svc, c in (s.get('containers') or {}).items():
            d = per.setdefault(svc, {'cpu_pct_max': 0.0, 'cpu_pct_sum': 0.0, 'cpu_n': 0, 'mem_bytes_max': 0,
                                     'net_rx_bytes_last': None, 'net_tx_bytes_last': None})
            if c.get('cpu_pct') is not None:
                d['cpu_pct_max'] = max(d['cpu_pct_max'], c['cpu_pct'])
                d['cpu_pct_sum'] += c['cpu_pct']
                d['cpu_n'] += 1
            if c.get('mem_bytes') is not None:
                d['mem_bytes_max'] = max(d['mem_bytes_max'], c['mem_bytes'])
            d['net_rx_bytes_last'] = c.get('net_rx_bytes')
            d['net_tx_bytes_last'] = c.get('net_tx_bytes')
        vm = s.get('vm') or {}
        if vm.get('MemAvailable') is not None:
            vm_avail.append(vm['MemAvailable'])
    for d in per.values():
        d['cpu_pct_avg'] = round(d['cpu_pct_sum'] / d['cpu_n'], 2) if d['cpu_n'] else None
        d.pop('cpu_pct_sum'); d.pop('cpu_n')
    return {'samples': len(samples), 'containers': per,
            'vm_mem_available_min_bytes': min(vm_avail) if vm_avail else None,
            'note': 'docker stats 표본(간격 + 관측 비용). 순간 최대를 보장하지 않는다. CPU 100% = 논리 CPU 1개'}


class Docker:
    def __init__(self, docker: str = 'docker'):
        self.docker = docker

    def run(self, args: list[str], timeout: float = 60) -> tuple[int, str]:
        try:
            proc = subprocess.run([self.docker, *args], capture_output=True, text=True, encoding='utf-8', errors='replace', timeout=timeout)
        except (OSError, subprocess.TimeoutExpired) as e:
            return 127, f'{type(e).__name__}: {e}'
        return proc.returncode, proc.stdout if proc.returncode == 0 else (proc.stdout + proc.stderr)

    def containers(self, project: str) -> dict[str, str]:
        """{service: container id}"""
        code, out = self.run(['ps', '--filter', f'label=com.docker.compose.project={project}',
                              '--format', '{{.ID}}\t{{.Label "com.docker.compose.service"}}'])
        result = {}
        if code == 0:
            for line in out.splitlines():
                cid, _, svc = line.partition('\t')
                if cid and svc:
                    result[svc.strip()] = cid.strip()
        return result

    def stats(self, ids: list[str]) -> list[dict]:
        if not ids:
            return []
        code, out = self.run(['stats', '--no-stream', '--format', '{{json .}}', *ids])
        if code != 0:
            return []
        return [row for row in (parse_stats_line(l) for l in out.splitlines() if l.strip()) if row]

    def meminfo(self, cid: str) -> dict:
        code, out = self.run(['exec', cid, 'cat', '/proc/meminfo'], timeout=20)
        return parse_meminfo(out) if code == 0 else {}


def sample_once(docker: Docker, project: str, t0: float) -> dict:
    containers = docker.containers(project)
    by_id = {cid: svc for svc, cid in containers.items()}
    rows = docker.stats(list(containers.values()))
    per = {}
    for row in rows:
        svc = next((s for cid, s in by_id.items() if row.get('id') and cid.startswith(row['id'][:12])), row.get('name'))
        per[svc] = {k: v for k, v in row.items() if k not in ('id',)}
    vm = docker.meminfo(next(iter(containers.values()))) if containers else {}
    return {'at': datetime.now(timezone.utc).isoformat(timespec='seconds'), 'elapsed_s': round(time.monotonic() - t0, 1),
            'containers': per, 'vm': vm}


def ensure_under_data(path: Path) -> Path:
    p = path.resolve()
    if not p.is_relative_to((ROOT / 'data').resolve()):
        raise SystemExit(f'--output must be under {ROOT / "data"} (got {p})')
    return p


def run(argv: list[str] | None = None, docker: Docker | None = None, sleep=time.sleep) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument('--project', default='oht-dist')
    ap.add_argument('--seconds', type=float, required=True)
    ap.add_argument('--interval', type=float, default=2.0)
    ap.add_argument('--label', default='')
    ap.add_argument('--output', required=True)
    args = ap.parse_args(argv)
    out_path = ensure_under_data(Path(args.output))
    docker = docker or Docker()
    t0 = time.monotonic()
    samples = []
    while True:
        samples.append(sample_once(docker, args.project, t0))
        if time.monotonic() - t0 >= args.seconds:
            break
        sleep(max(0.0, args.interval))
    doc = {'label': args.label, 'project': args.project, 'seconds': args.seconds, 'interval': args.interval,
           'started': samples[0]['at'] if samples else None, 'samples': samples, 'summary': summarize(samples)}
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(doc, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
    print(json.dumps({'output': str(out_path), 'samples': len(samples), 'summary': doc['summary']}, ensure_ascii=False))
    return 0


if __name__ == '__main__':
    sys.exit(run())
