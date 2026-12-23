"""Command line: python -m bench.multi_agent <command> ... (run from the repository root).

Exit codes: 0 ok / 1 a check or verdict failed (preflight not ok, verify not COMPLETE, partial start)
            2 usage or contract error (ToolError) / 130 interrupted
All output is JSON on stdout; nothing from log lines is ever printed.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

from . import __version__, lifecycle, lock, preflight, purge, runctl, runsstore, server_b, source_manifest, verify
from .config import BATCH_SIZE_MAX, load_config, parse_size
from .dockerctl import Docker
from .errors import ToolError
from .manifest import Manifest
from .paths import require_under_data
from .prepare import prepare


def emit(payload, stream=None) -> None:
    (stream or sys.stdout).write(json.dumps(payload, ensure_ascii=False, indent=2, default=str) + '\n')


def _csv(value):
    return [d.strip() for d in value.split(',') if d.strip()] if value else None


def _meta(pairs):
    meta = {}
    for item in pairs or []:
        if '=' not in item:
            raise ToolError('INVALID_META', f'--meta expects key=value, got {item!r}')
        k, v = item.split('=', 1)
        meta[k.strip()] = v.strip()
    return meta


def _size(value, name):
    if value is None:
        return None
    n = parse_size(value, name)
    if n < 1024 ** 2:
        raise ToolError('INVALID_ARGS', f'{name} must be at least 1m')
    return n


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog='python -m bench.multi_agent', description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('--version', action='version', version=__version__)
    sub = p.add_subparsers(dest='command', required=True)

    s = sub.add_parser('prepare', help='generate Compose files, PC B env and the namespace manifest')
    s.add_argument('--config', required=True)

    s = sub.add_parser('preflight', help='PC A readiness checks (no log data written)')
    s.add_argument('--manifest', required=True)
    s.add_argument('--no-vm-probe', action='store_true', help='skip the /proc/meminfo probe container')

    s = sub.add_parser('start', help='start agents in serial, gated batches (or --simulator)')
    s.add_argument('--manifest', required=True)
    s.add_argument('--devices', help='comma-separated device IDs (resume / AC4 single agent)')
    s.add_argument('--batch-size', type=int, help=f'1..{BATCH_SIZE_MAX} (default: config startBatchSize)')
    s.add_argument('--evidence', help='comma-separated evidence records from `measure` of the previous stage')
    s.add_argument('--per-agent', help='operator-declared per-agent peak incl. retry phase (e.g. 48m)')
    s.add_argument('--simulator', action='store_true', help='start the simulator project instead of agents')

    s = sub.add_parser('measure', help='sample VM + agent memory into an evidence record for the next stage')
    s.add_argument('--manifest', required=True)
    s.add_argument('--label', required=True, choices=['baseline', 'normal', 'retry', 'other'])
    s.add_argument('--samples', type=int, default=10)
    s.add_argument('--interval', type=float, default=2.0)
    s.add_argument('--baseline', help='baseline evidence record (0 agents) for the fixed VM cost')

    s = sub.add_parser('status', help='containers, lock, run record, optional next-stage estimate')
    s.add_argument('--manifest', required=True)
    s.add_argument('--estimate', type=int, help='next stage N for the memory projection')
    s.add_argument('--per-agent', help='operator-declared per-agent peak (e.g. 48m)')
    s.add_argument('--evidence', help='comma-separated evidence records')

    s = sub.add_parser('stop', help='docker compose stop for this namespace only (state preserved)')
    s.add_argument('--manifest', required=True)
    s.add_argument('--devices')
    s.add_argument('--simulator', action='store_true')
    s.add_argument('--no-agents', action='store_true')

    s = sub.add_parser('unlock', help='remove a stale namespace lock (only if the holder pid is gone)')
    s.add_argument('--manifest', required=True)

    s = sub.add_parser('run', help='POST the single generator run of this namespace')
    s.add_argument('--manifest', required=True)
    s.add_argument('--mode', choices=runctl.MODES)
    s.add_argument('--no-wait', action='store_true')
    s.add_argument('--evidence', help='evidence records for the agent start after a file-mode run')
    s.add_argument('--per-agent')
    s.add_argument('--resume', action='store_true', help='refresh/adopt the record from the runner; never POSTs')
    s.add_argument('--meta', action='append', help='operator measurement key=value (linkType, measuredMbpsAtoB, …)')

    s = sub.add_parser('run-stop', help='ask the runner to stop the generator now (continuous runs; the run ends as stopped)')
    s.add_argument('--manifest', required=True)

    s = sub.add_parser('source-manifest', help='identity + SHA-256 of every tailed line of the finished run')
    s.add_argument('--manifest')
    s.add_argument('--run-dir')
    s.add_argument('--run-id')
    s.add_argument('--devices', help='explicit device list when no manifest is given')
    s.add_argument('--summary-json', help='JSON with state/byFile/progressSource of the finished run (standalone)')
    s.add_argument('--out', help='output path (must be under a data/ folder)')

    s = sub.add_parser('runs-volume', help="runsStorage volume: show or remove this namespace's run volume")
    s.add_argument('action', choices=['status', 'remove'])
    s.add_argument('--manifest', required=True)
    s.add_argument('--force', action='store_true', help='remove even without a source manifest (discards the run)')

    s = sub.add_parser('purge', help="remove this finished namespace's containers, volumes and run files (records kept)")
    s.add_argument('--manifest', required=True)
    s.add_argument('--force', action='store_true', help='purge a namespace that ran but has no source manifest (discards the run)')

    s = sub.add_parser('verify', help='PC B: compare the source manifest with ClickHouse FINAL rows')
    s.add_argument('--source-manifest', required=True)
    s.add_argument('--manifest', help='namespace manifest on PC B (ClickHouse URL/credentials, output folder)')
    s.add_argument('--clickhouse')
    s.add_argument('--user')
    s.add_argument('--password')
    s.add_argument('--timeout', type=float, help='drain wait seconds (default: drainTimeoutSec or 120)')
    s.add_argument('--out', help='result path (must be under a data/ folder)')
    s.add_argument('--allow-unexpected-source', action='store_true')
    s.add_argument('--clock-sync', help='how A/B clocks were compared (enables stored_at-collected_at reporting)')
    s.add_argument('--keep-index', action='store_true')

    s = sub.add_parser('server-b', help='PC B server services under project qa915-b-<namespace>')
    s.add_argument('action', choices=['render', 'preflight', 'up', 'status', 'stop', 'health'])
    s.add_argument('--manifest', required=True)
    s.add_argument('--services', help='subset of kafka,clickhouse,ingest-1,store,api,lb (AC10: stop ingest-1)')
    return p


def _require_role(manifest: Manifest, role: str) -> None:
    if not manifest.has_role(role):
        raise ToolError('WRONG_ROLE', f'this command needs role {role}; manifest role is {manifest.role}')


def dispatch(args, docker: Docker | None = None) -> int:
    docker = docker or Docker()
    cmd = args.command
    if cmd == 'prepare':
        m = prepare(load_config(Path(args.config)))
        emit({'manifest': m.path.as_posix(), 'namespace': m.namespace, 'role': m.role, 'vehicles': len(m.devices),
              'groups': len(m.groups), 'composeFiles': [g['composeFile'] for g in m.groups]
              + ([m.simulator['composeFile']] if m.simulator else []),
              'serverB': m.server_b.get('project') if m.server_b else None,
              'next': 'preflight --manifest ' + m.path.as_posix()})
        return 0

    manifest = Manifest.load(args.manifest) if getattr(args, 'manifest', None) else None

    if cmd == 'preflight':
        _require_role(manifest, 'a')
        report = preflight.preflight_a(manifest, docker, probe_vm=not args.no_vm_probe)
        emit(report)
        return 0 if report['ok'] else 1
    if cmd == 'start':
        _require_role(manifest, 'a')
        record = lifecycle.start(manifest, docker, _csv(args.devices), args.batch_size, _csv(args.evidence),
                                 _size(args.per_agent, '--per-agent'), simulator=args.simulator)
        emit(record)
        return 0
    if cmd == 'measure':
        _require_role(manifest, 'a')
        emit(lifecycle.measure(manifest, docker, args.label, args.samples, args.interval, args.baseline))
        return 0
    if cmd == 'status':
        emit(lifecycle.status(manifest, docker, args.estimate, _size(args.per_agent, '--per-agent'),
                              _csv(args.evidence)))
        return 0
    if cmd == 'stop':
        _require_role(manifest, 'a')
        emit(lifecycle.stop(manifest, docker, _csv(args.devices), simulator=args.simulator, agents=not args.no_agents))
        return 0
    if cmd == 'unlock':
        emit(lock.unlock(manifest.lock_path))
        return 0
    if cmd == 'run':
        _require_role(manifest, 'a')
        client = runctl.RunnerClient(manifest.simulator['url'])
        if args.resume:
            emit(runctl.resume(manifest, client, docker))
            return 0
        if not args.mode:
            raise ToolError('INVALID_MODE', '--mode file|realtime is required (or --resume)')
        record = runctl.run(manifest, docker, client, args.mode, wait=not args.no_wait, meta=_meta(args.meta),
                            evidence_paths=_csv(args.evidence), per_agent=_size(args.per_agent, '--per-agent'))
        emit(record)
        return 0
    if cmd == 'source-manifest':
        return _source_manifest(args, manifest, docker)
    if cmd == 'runs-volume':
        _require_role(manifest, 'a')
        if not runsstore.is_volume(manifest):
            raise ToolError('NOT_VOLUME_MODE', 'this namespace keeps runs/ in a data/ folder (runsStorage bind)')
        if args.action == 'remove':
            emit(runsstore.remove_volume(manifest, docker, force=args.force))
            return 0
        p = runsstore.probe(manifest, docker)
        emit({'volume': p['volume'], 'entries': p['entries'], 'free': p['free'], 'total': p['total']})
        return 0
    if cmd == 'run-stop':
        _require_role(manifest, 'a')
        emit(runctl.stop_generator(manifest, runctl.RunnerClient(manifest.simulator['url'])))
        return 0
    if cmd == 'purge':
        _require_role(manifest, 'a')
        result = purge.purge(manifest, docker, force=args.force)
        emit(result)
        return 0 if result['purged'] or result.get('reason') == 'ALREADY_PURGED' else 1
    if cmd == 'verify':
        return _verify(args, manifest)
    if cmd == 'server-b':
        _require_role(manifest, 'b')
        services = _csv(args.services)
        if args.action == 'render':
            emit(server_b.render(manifest, docker))
            return 0
        if args.action == 'preflight':
            report = server_b.preflight_b(manifest, docker)
            emit(report)
            return 0 if report['ok'] else 1
        if args.action == 'up':
            emit(server_b.up(manifest, docker, services))
            return 0
        if args.action == 'stop':
            emit(server_b.stop(manifest, docker, services))
            return 0
        if args.action == 'health':
            emit(server_b.role_health(manifest, docker))
            return 0
        emit(server_b.status(manifest, docker))
        return 0
    raise ToolError('UNKNOWN_COMMAND', cmd)


def _source_manifest(args, manifest: Manifest | None, docker: Docker | None = None) -> int:
    if manifest is not None:
        record = runctl.read_record(manifest)
        if record is None:
            raise ToolError('NO_RUN_RECORD', 'this namespace has not run yet')
        if record.get('integrity') != 'OK' or not record.get('runId'):
            raise ToolError('RUN_INCONCLUSIVE', f'run record integrity is {record.get("integrity")}', record=record)
        state = record.get('state')
        if state not in runctl.TERMINAL_STATES:
            raise ToolError('GENERATOR_NOT_FINISHED', f'run state is {state}; build after the generator ends '
                            '(scanning while it writes risks the Windows bind-mount write loss)')
        run_id = record['runId']
        run_dir = Path(args.run_dir) if args.run_dir else manifest.runs_root / run_id
        devices = manifest.devices
        progress = (record.get('runner') or {}).get('progress') or {}
        byfile, source = progress.get('byFile'), progress.get('source')
        out = Path(args.out) if args.out else manifest.root / f'source-manifest-{run_id}.jsonl'
        floor = manifest.config['diskFreeFloorBytes']
        if runsstore.is_volume(manifest):
            if args.run_dir:
                raise ToolError('INVALID_ARGS', 'runsStorage volume: the run is in a Docker volume, not --run-dir')
            summary = runsstore.build_source_manifest(manifest, docker, run_id, out, byfile, state, source, floor)
            emit({k: v for k, v in summary.items() if k != 'byDevice' or len(v) <= 50})
            ok = summary['summaryCheck']['status'] == 'OK' and not summary['hasUnexpectedItems']
            return 0 if ok else 1
    else:
        if not (args.run_dir and args.run_id and args.devices and args.summary_json):
            raise ToolError('INVALID_ARGS', 'without --manifest give --run-dir, --run-id, --devices and --summary-json '
                            '(the finished run\'s state/byFile/progressSource)')
        run_dir, run_id, devices = Path(args.run_dir), args.run_id, _csv(args.devices)
        s = json.loads(require_under_data(args.summary_json, '--summary-json').read_text(encoding='utf-8'))
        state, byfile, source = s.get('state'), s.get('byFile'), s.get('progressSource', 'summary')
        if state not in runctl.TERMINAL_STATES:
            raise ToolError('GENERATOR_NOT_FINISHED', f'--summary-json state must be one of {runctl.TERMINAL_STATES}')
        out = Path(args.out) if args.out else run_dir.parent.parent / f'source-manifest-{run_id}.jsonl'
        floor = 0
    summary = source_manifest.build(run_dir, run_id, devices, out, byfile, state, source, disk_floor=floor)
    emit({k: v for k, v in summary.items() if k != 'byDevice' or len(v) <= 50})
    ok = summary['summaryCheck']['status'] == 'OK' and not summary['hasUnexpectedItems']
    return 0 if ok else 1


def _verify(args, manifest: Manifest | None) -> int:
    b = manifest.server_b if manifest else {}
    cfg = (manifest.config.get('serverB') if manifest else None) or {}
    url = args.clickhouse or b.get('clickhouseUrl') or 'http://127.0.0.1:18423'
    user = args.user or cfg.get('clickhouseUser') or 'oht'
    password = args.password if args.password is not None else cfg.get('clickhousePassword', 'oht_local_dev')
    timeout = args.timeout if args.timeout is not None else (manifest.config['drainTimeoutSec'] if manifest else 120)
    src = Path(args.source_manifest)
    out = Path(args.out) if args.out else (manifest.records_dir / f'verify-{src.stem}.json' if manifest
                                           else src.with_suffix('.verify.json'))
    result = verify.verify(src, verify.ClickHouse(url, user, password), timeout, out,
                           allow_unexpected_source=args.allow_unexpected_source, clock_sync=args.clock_sync,
                           keep_index=args.keep_index)
    emit({k: v for k, v in result.items() if k != 'perDevice'} | {'perDeviceInFile': True})
    return 0 if result['ok'] else 1


def main(argv=None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return dispatch(args)
    except ToolError as e:
        emit(e.to_dict(), sys.stderr)
        return 2
    except KeyboardInterrupt:
        emit({'error': 'INTERRUPTED'}, sys.stderr)
        return 130
