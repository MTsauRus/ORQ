# /// script
# requires-python = ">=3.10"
# dependencies = ["psutil>=7.2,<8; sys_platform == 'win32'"]
# ///
"""QA-910: read-only local Windows/Linux generator CPU/I/O sampling.

Reads OS process counters, never generated logs or the generator source.
uv run installs psutil in an isolated script environment on Windows. Linux uses stdlib.
CPU 100% means one core. A write request is not a physical disk write; no sample proves
disk saturation. Missing permissions/accounting and processes between samples lose coverage.
"""
from __future__ import annotations

import argparse
import collections
import datetime as dt
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
import time

IO_KEYS = ('wchar', 'syscw', 'write_bytes', 'cancelled_write_bytes', 'read_bytes')
FILE_WAITS = ('balance_dirty_pages', 'wait_on_page', 'folio_wait', 'wait_on_buffer',
              'writeback', 'filemap', 'fuse_', 'virtio_fs')


def read_text(path):
    try:
        return path.read_text(encoding='utf-8')
    except (OSError, UnicodeError):
        return None


def parse_stat(text):
    # comm can contain spaces and closing parentheses; fixed split indexes are unsafe.
    fields = text[text.rfind(')') + 2:].split()
    return {'state': fields[0], 'ppid': int(fields[1]),
            'cpu_ticks': int(fields[11]) + int(fields[12]), 'start_ticks': int(fields[19]),
            'blkio_ticks': int(fields[39]) if len(fields) > 39 else None}


def stat_at(path):
    text = read_text(path)
    if text is None:
        return None
    try:
        return parse_stat(text)
    except (ValueError, IndexError):
        return None


def parse_io(text):
    if text is None:
        return None
    values = dict(line.split(':', 1) for line in text.splitlines() if ':' in line)
    return {key: int(values[key]) if key in values else None for key in IO_KEYS}


def selected_processes(proc, match, pid=None):
    table, roots = {}, set()
    excluded = {os.getpid()}
    ancestor = os.getppid()
    while ancestor > 0 and ancestor not in excluded:
        excluded.add(ancestor)
        parent = stat_at(proc / str(ancestor) / 'stat')
        ancestor = parent['ppid'] if parent else 0
    for entry in proc.iterdir():
        if not entry.name.isdecimal() or int(entry.name) in excluded:
            continue
        number = int(entry.name)
        stat = stat_at(entry / 'stat')
        if stat is None:
            continue
        table[number] = stat
        if pid is not None:
            if number == pid:
                roots.add(number)
        else:
            command = read_text(entry / 'cmdline')
            if command and any(token.rsplit('/', 1)[-1] == match for token in command.split('\0')):
                roots.add(number)
    selected = set(roots)
    while True:
        children = {number for number, stat in table.items() if stat['ppid'] in selected}
        if children <= selected:
            break
        selected |= children
    return {number: table[number] for number in selected}, sorted(roots)


def snapshot(proc=Path('/proc'), match='ohtsim.pyz', pid=None):
    started = time.monotonic()
    selected, roots = selected_processes(proc, match, pid)
    tasks, processes = {}, {}
    for number, before in selected.items():
        directory = proc / str(number)
        process_key = f"{number}:{before['start_ticks']}"
        io = parse_io(read_text(directory / 'io'))
        try:
            task_dirs = list((directory / 'task').iterdir())
        except OSError:
            task_dirs = []
        pending = {}
        for task_dir in task_dirs:
            stat = stat_at(task_dir / 'stat')
            if stat is None:
                continue
            wchan = read_text(task_dir / 'wchan')
            # Only kernel symbol names, not commands, paths, stack traces or log messages.
            stat['wchan'] = wchan.strip() if wchan and re.fullmatch(r'[A-Za-z0-9_.]+\s*', wchan) else None
            pending[f"{number}:{task_dir.name}:{stat['start_ticks']}"] = stat
        after = stat_at(directory / 'stat')
        if after is None or before['start_ticks'] != after['start_ticks']:
            continue
        processes[process_key] = io
        tasks.update(pending)
    enabled = read_text(proc / 'sys/kernel/task_delayacct')
    return {'at': time.monotonic(), 'sample_seconds': time.monotonic() - started,
            'roots': roots, 'tasks': tasks, 'processes': processes,
            'delayacct_enabled_now': enabled.strip() == '1' if enabled is not None else None}


def windows_snapshot(match='ohtsim.pyz', pid=None, psutil_module=None):
    if psutil_module is None:
        import psutil as psutil_module
    ps = psutil_module
    started = time.monotonic()
    roots, selected = [], {}
    excluded = {os.getpid(), os.getppid()}
    try:
        excluded.update(parent.pid for parent in ps.Process(os.getpid()).parents())
    except (ps.NoSuchProcess, ps.AccessDenied):
        pass
    try:
        candidates = [ps.Process(pid)] if pid is not None else ps.process_iter()
    except (ps.NoSuchProcess, ps.AccessDenied):
        candidates = []
    for process in candidates:
        try:
            if process.pid in excluded:
                continue
            if pid is None and not any(token.replace('\\', '/').rsplit('/', 1)[-1].casefold() == match.casefold()
                                       for token in process.cmdline()):
                continue
            roots.append(process.pid)
            selected[process.pid] = process
            for child in process.children(recursive=True):
                if child.pid not in excluded:
                    selected[child.pid] = child
        except (ps.NoSuchProcess, ps.AccessDenied):
            continue
    tasks, processes = {}, {}
    for number, process in selected.items():
        try:
            # Pair PID with creation time; never compute deltas across PID reuse.
            created = process.create_time()
            times = process.cpu_times()
            try:
                counters = process.io_counters()
                # Windows WriteTransferCount includes file/network/device I/O, not physical disk writes.
                counters = {'wchar': counters.write_bytes, 'syscw': counters.write_count,
                            'write_bytes': None, 'read_bytes': None, 'cancelled_write_bytes': None}
            except ps.AccessDenied:
                counters = None
            if not process.is_running():
                continue
            key = f'{number}:{created}'
            processes[key] = counters
            # CPU is process-wide on Windows. Thread state/wchan and block delay are unavailable here.
            tasks[key] = {'cpu_ticks': times.user + times.system, 'blkio_ticks': None,
                          'state': None, 'wchan': None}
        except (ps.NoSuchProcess, ps.AccessDenied):
            continue
    return {'at': time.monotonic(), 'sample_seconds': time.monotonic() - started,
            'roots': roots, 'tasks': tasks, 'processes': processes, 'task_scope': 'process',
            'delayacct_enabled_now': None}


def counter_delta(previous, current, key):
    before, after = previous.get(key), current.get(key)
    if before is None or after is None or after < before:
        return None
    return after - before


def interval(previous, current, hz):
    elapsed = current['at'] - previous['at']
    if elapsed <= 0:
        raise ValueError('nonpositive sample interval')
    common = previous['tasks'].keys() & current['tasks'].keys()
    cpu = [counter_delta(previous['tasks'][key], current['tasks'][key], 'cpu_ticks') for key in common]
    delay = [counter_delta(previous['tasks'][key], current['tasks'][key], 'blkio_ticks') for key in common]
    cpu_seconds = sum(cpu) / hz if cpu and all(x is not None for x in cpu) else None
    # A disabled counter often reads zero: do not present that as zero I/O wait.
    delay_seconds = (sum(delay) / hz if delay and all(x is not None for x in delay)
                     and current['delayacct_enabled_now'] and previous['delayacct_enabled_now'] else None)
    common_processes = previous['processes'].keys() & current['processes'].keys()
    io_deltas = {}
    for field in IO_KEYS:
        values = [counter_delta(previous['processes'][key] or {}, current['processes'][key] or {}, field)
                  for key in common_processes]
        io_deltas[field] = sum(values) if values and all(x is not None for x in values) else None
    thread_states_available = current.get('task_scope', 'thread') == 'thread'
    states = dict(collections.Counter(task['state'] for task in current['tasks'].values()))
    waits = dict(collections.Counter(task['wchan'] for task in current['tasks'].values()
                                     if task['state'] in ('D', 'S') and task['wchan'] not in (None, '0')))
    file_waits = sum(count for name, count in waits.items() if any(part in name for part in FILE_WAITS))
    return {'seconds': elapsed, 'sample_seconds': current['sample_seconds'],
            'processes': len(current['processes']), 'threads': len(current['tasks']) if thread_states_available else None,
            'cpu_seconds': cpu_seconds,
            'cpu_percent_one_core': cpu_seconds / elapsed * 100 if cpu_seconds is not None else None,
            'blkio_wait_seconds': delay_seconds, 'delayacct_enabled_now': current['delayacct_enabled_now'],
            'io_delta': io_deltas, 'states': states if thread_states_available else None,
            'wait_channels': waits if thread_states_available else None,
            'file_wait_threads': file_waits if thread_states_available else None,
            'new_threads': len(current['tasks'].keys() - previous['tasks'].keys()) if thread_states_available else None,
            'lost_threads': len(previous['tasks'].keys() - current['tasks'].keys()) if thread_states_available else None,
            'new_processes': len(current['processes'].keys() - previous['processes'].keys()),
            'lost_processes': len(previous['processes'].keys() - current['processes'].keys())}


def summarize(rows):
    active = [row for row in rows if row['processes']]
    cpu_rows = [row for row in active if row['cpu_seconds'] is not None]
    delay_rows = [row for row in active if row['blkio_wait_seconds'] is not None]
    cpu_time = sum(row['cpu_seconds'] for row in cpu_rows)
    cpu_window = sum(row['seconds'] for row in cpu_rows)
    delay_time = sum(row['blkio_wait_seconds'] for row in delay_rows) if delay_rows else None
    cpu_pct = cpu_time / cpu_window * 100 if cpu_window else None
    state_rows = [row for row in active if row['states'] is not None]
    file_wait_samples = sum((row['file_wait_threads'] or 0) > 0 for row in state_rows) if state_rows else None
    d_samples = sum(row['states'].get('D', 0) > 0 for row in state_rows) if state_rows else None
    waits = collections.Counter()
    for row in active:
        waits.update(row['wait_channels'] or {})
    if not active:
        finding = 'NO_GENERATOR_OBSERVED'
    elif delay_time is not None and delay_time > 0:
        finding = 'BLOCK_IO_WAIT_OBSERVED'
    elif file_wait_samples:
        finding = 'FILE_IO_WAIT_SUSPECTED'
    elif cpu_pct is not None and cpu_pct >= 85:
        finding = 'CPU_BUSY_OBSERVED'
    else:
        finding = 'INCONCLUSIVE'
    return {'finding': finding, 'active_samples': len(active), 'total_samples': len(rows),
            'cpu_percent_one_core': cpu_pct, 'cpu_measured_seconds': cpu_window, 'cpu_measured_samples': len(cpu_rows),
            'blkio_wait_seconds': delay_time, 'blkio_measured_samples': len(delay_rows),
            'd_state_samples': d_samples, 'file_wait_samples': file_wait_samples,
            'wait_channel_samples': dict(waits.most_common()) if state_rows else None,
            'thread_churn_samples': (sum(bool(row['new_threads'] or row['lost_threads']) for row in state_rows)
                                     if state_rows else None),
            'io_deltas': {key: sum(values) if values else None for key in IO_KEYS
                          for values in [[row['io_delta'][key] for row in rows if row['io_delta'][key] is not None]]},
            'io_measured_samples': {key: sum(row['io_delta'][key] is not None for row in rows) for key in IO_KEYS},
            'limitations': [
                'A finding is an observation, not proof of the throughput bottleneck or disk saturation.',
                'D state can mean non-disk kernel waits; S state can mean pacing, locks or IPC.',
                'wchar includes pipes/stdout; write_bytes is kernel-accounted storage I/O, not durable bytes.',
                'Missing counters are null; short-lived processes/threads and intervals crossing PID reuse are omitted.',
                'delayacct enabled now does not prove it was enabled when every target task started.',
                'Docker Desktop shared-file waits may be absent from Linux block-I/O accounting.',
                'Windows reports process-wide CPU and logical write requests only; kernel I/O waits are NOT_MEASURED.',
                'Compare identical seed/vehicles/profile/speed and Kafka lag; real-time pacing is intentional.',
            ]}


def collect(args):
    if sys.platform == 'win32':
        sampler, hz = windows_snapshot, 1  # psutil CPU counters are seconds, not jiffies.
    elif sys.platform.startswith('linux'):
        sampler, hz = snapshot, os.sysconf('SC_CLK_TCK')
    else:
        raise ValueError('Windows or Linux required')
    started_utc = dt.datetime.now(dt.timezone.utc).isoformat()
    previous = sampler(match=args.match, pid=args.pid)
    pinned_roots = set(previous['processes']) if args.pid is not None else None
    started = previous['at']
    rows = []
    while time.monotonic() - started < args.seconds:
        time.sleep(min(args.interval, max(0, started + args.seconds - time.monotonic())))
        current = sampler(match=args.match, pid=args.pid)
        if pinned_roots is not None:
            # Never follow a reused explicit PID into an unrelated process.
            root_prefix = f'{args.pid}:'
            if not any(key.startswith(root_prefix) and key in pinned_roots for key in current['processes']):
                current.update(roots=[], tasks={}, processes={})
        rows.append(interval(previous, current, hz))
        rows[-1]['elapsed_seconds'] = current['at'] - started
        previous = current
    return {'schema': 'qa910.generator-io.v2', 'started_utc': started_utc,
            'measurement': {'seconds': args.seconds, 'interval': args.interval, 'clock_ticks_per_second': hz,
                            'platform': sys.platform, 'cpu_scope': previous.get('task_scope', 'thread')},
            'summary': summarize(rows), 'samples': rows}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--container', help='running Linux simulator container; no start/stop or configuration changes')
    parser.add_argument('--container-python', default='python')
    parser.add_argument('--match', default='ohtsim.pyz', help='exact command argument basename; includes descendants')
    parser.add_argument('--pid', type=int, help='local PID, or container PID with --container; includes descendants')
    parser.add_argument('--seconds', type=float, default=30)
    parser.add_argument('--interval', type=float, default=0.25)
    parser.add_argument('--out', type=Path, help='new report path; existing files are not overwritten')
    args = parser.parse_args(argv)
    if not math.isfinite(args.seconds) or not 1 <= args.seconds <= 3600:
        parser.error('--seconds must be 1..3600')
    if not math.isfinite(args.interval) or not 0.05 <= args.interval <= args.seconds:
        parser.error('--interval must be 0.05..seconds')
    if args.pid is not None and args.pid < 1:
        parser.error('--pid must be positive')
    if not args.match or '/' in args.match or '\\' in args.match:
        parser.error('--match must be a basename')
    if args.container and not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]*', args.container):
        parser.error('invalid container name/id')
    if args.out and args.out.exists():
        parser.error('--out already exists; use a new report path')
    try:
        if args.container:
            command = ['docker', 'exec', '-i', args.container, args.container_python, '-',
                       '--seconds', str(args.seconds), '--interval', str(args.interval), '--match', args.match]
            if args.pid is not None:
                command += ['--pid', str(args.pid)]
            result = subprocess.run(command, input=Path(__file__).read_text(encoding='utf-8'),
                                    capture_output=True, text=True, encoding='utf-8', timeout=args.seconds + 30)
            if result.returncode not in (0, 3):
                # Do not forward arbitrary daemon/container output into a report.
                raise ValueError(f'docker probe failed (exit {result.returncode}); check container and Python')
            report = json.loads(result.stdout)
        else:
            report = collect(args)
        encoded = json.dumps(report, ensure_ascii=False, indent=2) + '\n'
        if args.out:
            args.out.parent.mkdir(parents=True, exist_ok=True)
            with args.out.open('x', encoding='utf-8') as stream:
                stream.write(encoded)
            print(json.dumps(report['summary'], ensure_ascii=False))
        else:
            print(encoded, end='')
        return 3 if report['summary']['finding'] == 'NO_GENERATOR_OBSERVED' else 0
    except (OSError, ValueError, ImportError, subprocess.SubprocessError) as error:
        print(json.dumps({'error': type(error).__name__, 'status': 'NOT_MEASURED'}), file=sys.stderr)
        return 2


if __name__ == '__main__':
    raise SystemExit(main())
