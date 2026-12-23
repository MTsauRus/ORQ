# /// script
# requires-python = ">=3.10"
# dependencies = []
# ///
"""Run an unchanged local zipapp and time its output-file write/flush/close calls.

The wrapper measures synchronous call wall time (encoding/buffering included), NOT physical
disk service time. Use --plain for an uninstrumented comparison. Single process only.
Generator, output and captured stdout must stay under this repository's data/ directory.
"""
from __future__ import annotations

import argparse
import builtins
import contextlib
import io
import json
from pathlib import Path
import runpy
import sys
import time
import traceback

BUCKETS = (0.00001, 0.0001, 0.001, 0.01, 0.1, 1.0)


class Timings:
    def __init__(self):
        self.operations = {}

    def call(self, operation, function, *args):
        start = time.perf_counter()
        try:
            return function(*args)
        finally:
            elapsed = time.perf_counter() - start
            item = self.operations.setdefault(operation, {'calls': 0, 'seconds': 0.0, 'max_seconds': 0.0,
                                                          'buckets': [0] * (len(BUCKETS) + 1)})
            item['calls'] += 1
            item['seconds'] += elapsed
            item['max_seconds'] = max(item['max_seconds'], elapsed)
            index = next((i for i, limit in enumerate(BUCKETS) if elapsed <= limit), len(BUCKETS))
            item['buckets'][index] += 1


class TimedFile:
    def __init__(self, stream, timings):
        self.stream, self.timings = stream, timings

    def __getattr__(self, name):
        return getattr(self.stream, name)

    def __enter__(self):
        self.stream.__enter__()
        return self

    def __exit__(self, *args):
        return self.timings.call('close', self.stream.__exit__, *args)

    def __iter__(self):
        return iter(self.stream)

    def write(self, value):
        return self.timings.call('write', self.stream.write, value)

    def writelines(self, values):
        return self.timings.call('writelines', self.stream.writelines, values)

    def flush(self):
        return self.timings.call('flush', self.stream.flush)

    def close(self):
        return self.timings.call('close', self.stream.close)


def measured_open(original, output, timings):
    def open_file(file, mode='r', *args, **kwargs):
        stream = original(file, mode, *args, **kwargs)
        if not isinstance(file, int) and any(flag in mode for flag in 'wax+'):
            try:
                if Path(file).resolve().is_relative_to(output):
                    return TimedFile(stream, timings)
            except (TypeError, ValueError, OSError):
                pass
        return stream
    return open_file


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--generator', type=Path, required=True)
    parser.add_argument('--report', type=Path, required=True)
    parser.add_argument('--stdout', type=Path, required=True)
    parser.add_argument('--plain', action='store_true')
    parser.add_argument('generator_args', nargs=argparse.REMAINDER)
    args = parser.parse_args(argv)
    arguments = args.generator_args
    if arguments[:1] == ['--']:
        arguments = arguments[1:]
    if any(arguments.count(flag) != 1 or any(value.startswith(flag + '=') for value in arguments)
           for flag in ('--out', '--workers')):
        parser.error('specify --out <new path> and --workers 1 exactly once, with separate values')
    try:
        output = Path(arguments[arguments.index('--out') + 1]).resolve()
        workers = arguments[arguments.index('--workers') + 1]
    except (ValueError, IndexError):
        parser.error('generator arguments require --out <new path> and --workers 1')
    data = Path(__file__).resolve().parents[2] / 'data'
    if workers != '1':
        parser.error('only --workers 1 is instrumented')
    for path in (args.generator, args.stdout, output):
        if not path.resolve().is_relative_to(data.resolve()):
            parser.error('generator, stdout and output must be inside this repository data/')
    if not args.generator.is_file():
        parser.error('generator file missing')
    if output.exists() or args.stdout.exists() or args.report.exists():
        parser.error('use new output, stdout and report paths; existing files are preserved')
    if args.stdout.resolve().is_relative_to(output) or args.report.resolve().is_relative_to(output):
        parser.error('report/stdout must be outside the generator output tree')
    if args.stdout.resolve() == args.report.resolve():
        parser.error('report and stdout must use different paths')
    args.stdout.parent.mkdir(parents=True, exist_ok=True)
    args.report.parent.mkdir(parents=True, exist_ok=True)
    output.parent.mkdir(parents=True, exist_ok=True)
    timings = Timings()
    original_builtin, original_io, original_argv = builtins.open, io.open, sys.argv
    exit_code = 0
    with args.stdout.open('x', encoding='utf-8') as captured:
        with contextlib.redirect_stdout(captured), contextlib.redirect_stderr(captured):
            start, cpu_start = time.perf_counter(), time.process_time()
            try:
                if not args.plain:
                    builtins.open = measured_open(original_builtin, output, timings)
                    io.open = measured_open(original_io, output, timings)
                sys.argv = [str(args.generator.resolve()), *arguments]
                runpy.run_path(str(args.generator.resolve()), run_name='__main__')
            except SystemExit as error:
                exit_code = error.code if isinstance(error.code, int) else (1 if error.code else 0)
            except Exception:
                traceback.print_exc()
                exit_code = 1
            finally:
                builtins.open, io.open, sys.argv = original_builtin, original_io, original_argv
                wall, cpu = time.perf_counter() - start, time.process_time() - cpu_start
    total = sum(item['seconds'] for item in timings.operations.values()) if not args.plain else None
    report = {'schema': 'qa910.file-call-times.v1', 'exit_code': exit_code, 'instrumented': not args.plain,
              'wall_seconds': wall, 'cpu_seconds': cpu, 'cpu_percent_one_core': 100 * cpu / wall,
              'file_call_seconds': total, 'file_call_wall_percent': 100 * total / wall if total is not None else None,
              'operations': timings.operations, 'bucket_upper_seconds': [*BUCKETS, None],
              'limitations': ['Call time includes encoding and buffering; it is not physical disk latency.',
                              'Only this process and output opens through builtins.open/io.open are observed.',
                              'Compare with --plain to quantify observer overhead; no performance PASS is inferred.']}
    with args.report.open('x', encoding='utf-8') as stream:
        json.dump(report, stream, indent=2)
    print(json.dumps({key: report[key] for key in ('exit_code', 'wall_seconds', 'cpu_seconds',
                                                   'file_call_seconds', 'file_call_wall_percent')}))
    return exit_code


if __name__ == '__main__':
    raise SystemExit(main())
