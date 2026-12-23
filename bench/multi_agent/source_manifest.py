"""`source-manifest`: stream every tailed file of a finished run into identity + SHA-256 records.

Line rules (same as the collection path and bench/prototype/compare_run.py):
  * offset  = byte position of the line start, lines split on LF
  * one trailing CR is removed (CRLF files)
  * blank / whitespace-only lines are not identities (counted separately)
  * an unterminated last line is not an identity (counted as incomplete)
  * hash    = SHA-256 of the original UTF-8 bytes without the line ending; compared later with
              lower(hex(SHA256(raw))) in ClickHouse
Only files the agent would tail are identities: <dev>/MainLogger/*/*.jsonl and <dev>/SideLogger/*.jsonl.
Other files are listed by name only. Nothing from the lines themselves is printed or stored except
the hash, so the manifest can be moved to PC B (it still stays under data/ on both PCs).

Output is JSONL with bounded memory on both sides: header, then per file its entry lines
`["e", fileIdx, offset, sha256hex]` streamed while scanning, followed by one `file` record with
counts, then a `summary` record that also compares per-type totals with the generator's final
summary (run.progress.byFile; only a `finished` run can be OK).
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
from pathlib import Path
import re
import shutil
import sys

from .errors import ToolError
from .paths import require_under_data

SCHEMA = 2
UNKNOWN = 'UNKNOWN'
# 로그 계열 폴더 이름은 보지 않는다(backend SourcePath 와 같음). 파일 이름 모양으로 가른다.
FOLDER_FILE = re.compile(r'^\d{8}_\d{2}_([A-Z][A-Z0-9_]*)\.jsonl$')      # <계열>/<종류>/<YYYYMMDD>_<HH>_<종류>.jsonl
PREFIX_FILE = re.compile(r'^([A-Z][A-Z0-9_]*?)_\d{8}_\d{2}\.jsonl$')     # <계열>/<종류>_<YYYYMMDD>_<HH>.jsonl
CHUNK = 1 << 20
SAMPLE = 50
ACTIVE_STATES = ('running', 'posting', 'posting-ambiguous', 'stopping')
RULES = {'lineEnding': 'LF; one trailing CR removed', 'offset': 'byte position of line start',
         'skip': 'blank/whitespace-only lines and an unterminated last line', 'hash': 'sha256(raw utf-8 bytes)',
         'entry': '["e", fileIdx, offset, sha256hex] lines precede their file record'}


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec='seconds').replace('+00:00', 'Z')


def classify(relative_source: str) -> tuple[str, str]:
    """Port of backend SourcePath.classify: '<run>/<device>/<family>/...' → (family, type)."""
    s = relative_source.split('/')
    if len(s) == 5:
        m = FOLDER_FILE.match(s[4])
        if m and m.group(1) == s[3]:
            return s[2], s[3]
    if len(s) == 4:
        m = PREFIX_FILE.match(s[3])
        if m:
            return s[2], m.group(1)
    return (s[2] if len(s) >= 4 else UNKNOWN), UNKNOWN


def tailed_files(device_dir: Path) -> tuple[list[Path], list[str]]:
    """Files matching the agent's tail globs (agent/fluent-bit/fluent-bit.conf Path), and the names of everything else under the device."""
    tailed = sorted(device_dir.glob('*/*/[0-9]*.jsonl')) + sorted(device_dir.glob('*/[A-Z]*.jsonl'))
    tailed_set = set(tailed)
    others = sorted(p.relative_to(device_dir).as_posix() for p in device_dir.rglob('*')
                    if p.is_file() and p not in tailed_set)
    return tailed, others


def scan_file(path: Path, emit=None) -> dict:
    """Stream one file. Each identity is passed to emit(offset, sha256hex) and never kept in memory."""
    stats = {'lines': 0, 'bytes': 0, 'blank': 0, 'invalidUtf8': 0, 'incomplete': 0, 'incompleteBytes': 0, 'crlf': 0}
    pending = b''
    base = 0
    with open(path, 'rb') as f:
        while True:
            chunk = f.read(CHUNK)
            if not chunk:
                break
            stats['bytes'] += len(chunk)
            data = pending + chunk
            start = 0
            while True:
                nl = data.find(b'\n', start)
                if nl < 0:
                    break
                line = data[start:nl]
                offset = base + start
                if line.endswith(b'\r'):
                    line = line[:-1]
                    stats['crlf'] += 1
                if not line.strip():
                    stats['blank'] += 1
                else:
                    try:
                        line.decode('utf-8')
                    except UnicodeDecodeError:
                        stats['invalidUtf8'] += 1
                    if emit is not None:
                        emit(offset, hashlib.sha256(line).hexdigest())
                    stats['lines'] += 1
                start = nl + 1
            pending = data[start:]
            base += start
    if pending:
        stats['incomplete'] = 1
        stats['incompleteBytes'] = len(pending)
    return stats


def check_summary(by_type: dict, byfile: dict | None, run_state: str | None, progress_source: str | None) -> dict:
    """Compare generator final summary (per type, all devices) with the lines actually in files.

    OK requires run.state == 'finished' and progress.source == 'summary'. A stopped/failed run still
    gets the per-type diff for diagnosis but is INCONCLUSIVE (never COMPLETE downstream).
    """
    if progress_source != 'summary' or not isinstance(byfile, dict):
        return {'status': 'INCONCLUSIVE', 'reason': 'NO_FINAL_SUMMARY', 'runState': run_state,
                'progressSource': progress_source}
    keys = set(byfile)
    types = set(by_type)
    if not types <= keys:
        return {'status': 'INCONCLUSIVE', 'reason': 'TYPE_SET_UNMAPPED', 'fileTypesNotInSummary': sorted(types - keys),
                'summaryKeys': sorted(keys), 'runState': run_state}
    diffs = {}
    for key in sorted(keys):
        expected = byfile[key]
        actual = by_type.get(key, 0)
        if expected != actual:
            diffs[key] = {'summary': expected, 'files': actual}
    base = {'summaryTotal': sum(byfile.values()), 'fileTotal': sum(by_type.values()), 'runState': run_state}
    if run_state != 'finished':
        return {'status': 'INCONCLUSIVE', 'reason': 'RUN_NOT_FINISHED', 'diagnosticDiffs': diffs, **base}
    if diffs:
        return {'status': 'SOURCE_MISMATCH', 'reason': 'TYPE_COUNT_DIFFERS', 'diffs': diffs, **base}
    return {'status': 'OK', 'types': sorted(keys), **base}


def disk_budget(run_dir: Path, out_path: Path, files_bytes: int, floor: int) -> dict:
    """Entry lines are ≈60–90 bytes each and source lines are longer, so total source bytes bound the output."""
    usage = shutil.disk_usage(out_path.parent if out_path.parent.exists() else run_dir)
    estimate = files_bytes
    needed = estimate + floor
    return {'sourceBytes': files_bytes, 'estimatedManifestBytes': estimate, 'floor': floor, 'free': usage.free,
            'needed': needed, 'ok': usage.free >= needed}


def build(run_dir: Path, run_id: str, devices: list[str], out_path: Path, byfile: dict | None = None,
          run_state: str | None = None, progress_source: str | None = None, now: str | None = None,
          disk_floor: int = 0) -> dict:
    run_dir = require_under_data(run_dir, 'run directory')
    out_path = require_under_data(out_path, 'source manifest output')
    if run_state in ACTIVE_STATES:
        raise ToolError('RUN_ACTIVE', f'run state is {run_state}; scanning a run that is still being written is not '
                        'allowed (Windows bind-mount write loss, QA-911)')
    if not run_dir.is_dir():
        raise ToolError('RUN_DIR_MISSING', f'run directory not found: {run_dir}')
    if run_dir.name != run_id:
        raise ToolError('RUN_ID_MISMATCH', f'run directory {run_dir.name} is not the recorded run {run_id}')
    siblings = sorted(p.name for p in run_dir.parent.iterdir())
    if siblings != [run_id]:
        raise ToolError('RUN_DIR_MISMATCH', f'runs root {run_dir.parent} holds {siblings[:5]}; exactly the recorded '
                        f'run {run_id} is required (INCONCLUSIVE otherwise)')
    expected = list(devices)
    if len(set(expected)) != len(expected) or not expected:
        raise ToolError('INVALID_ARGS', 'device list must be non-empty and unique')
    expected_set = set(expected)
    present = sorted(p.name for p in run_dir.iterdir() if p.is_dir())
    stray_files = sorted(p.name for p in run_dir.iterdir() if p.is_file())
    unexpected_devices = [d for d in present if d not in expected_set]
    missing_devices = [d for d in expected if d not in set(present)]
    prefix = run_id + '/'

    # pre-pass: file list and byte sizes only (no content), for the disk budget
    plan = []
    untailed_count = 0
    untailed_sample = []
    files_bytes = 0
    for device in expected:
        device_dir = run_dir / device
        if not device_dir.is_dir():
            continue
        files, others = tailed_files(device_dir)
        untailed_count += len(others)
        untailed_sample.extend(f'{device}/{o}' for o in others[:max(0, SAMPLE - len(untailed_sample))])
        for path in files:
            files_bytes += path.stat().st_size
            plan.append((device, path, prefix + device + '/' + path.relative_to(device_dir).as_posix()))
    budget = disk_budget(run_dir, out_path, files_bytes, disk_floor)
    if not budget['ok']:
        raise ToolError('DISK_BUDGET', f'not enough free space for the source manifest: need {budget["needed"]} '
                        f'bytes (estimate {budget["estimatedManifestBytes"]} + floor {disk_floor}), free '
                        f'{budget["free"]}. Verification is aborted, not downgraded to count-only', budget=budget)

    totals = {'files': 0, 'lines': 0, 'bytes': 0, 'blank': 0, 'invalidUtf8': 0, 'incomplete': 0, 'crlf': 0}
    by_type: dict[str, int] = {}
    by_device: dict[str, int] = {d: 0 for d in expected}
    unknown_type_count = 0
    unknown_type_sample = []
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = out_path.with_suffix(out_path.suffix + '.tmp')
    with open(tmp, 'w', encoding='utf-8', newline='\n') as out:
        header = {'record': 'header', 'schemaVersion': SCHEMA, 'runId': run_id, 'sourcePrefix': prefix,
                  'devices': expected, 'rules': RULES, 'generatedAt': now or utc_now(), 'runState': run_state}
        out.write(json.dumps(header, ensure_ascii=False) + '\n')
        for idx, (device, path, rel) in enumerate(plan):
            family, log_type = classify(rel)
            write = out.write

            def emit(offset, digest, _idx=idx, _write=write):
                _write(f'["e",{_idx},{offset},"{digest}"]\n')

            scanned = scan_file(path, emit)
            if log_type == UNKNOWN:
                unknown_type_count += 1
                if len(unknown_type_sample) < SAMPLE:
                    unknown_type_sample.append(rel)
            record = {'record': 'file', 'idx': idx, 'device': device, 'source': rel, 'family': family, 'type': log_type,
                      **scanned}
            out.write(json.dumps(record, ensure_ascii=False) + '\n')
            totals['files'] += 1
            for k in ('lines', 'bytes', 'blank', 'invalidUtf8', 'incomplete', 'crlf'):
                totals[k] += scanned[k]
            by_type[log_type] = by_type.get(log_type, 0) + scanned['lines']
            by_device[device] += scanned['lines']
        missing_set = set(missing_devices)
        zero = [d for d, n in by_device.items() if n == 0 and d not in missing_set]
        summary_check = check_summary(by_type, byfile, run_state, progress_source)
        unexpected = {'blank': totals['blank'], 'invalidUtf8': totals['invalidUtf8'], 'incomplete': totals['incomplete'],
                      'unknownTypeFiles': unknown_type_count, 'untailedFiles': untailed_count,
                      'strayFilesInRunDir': len(stray_files), 'unexpectedDevices': len(unexpected_devices)}
        summary = {'record': 'summary', 'runId': run_id, 'runState': run_state, 'totals': totals, 'byType': by_type,
                   'byDevice': by_device, 'zeroLineDevices': zero, 'missingDevices': missing_devices,
                   'unexpectedDevices': unexpected_devices[:SAMPLE], 'unknownTypeFiles': unknown_type_sample,
                   'untailedFiles': untailed_sample, 'strayFilesInRunDir': stray_files[:SAMPLE],
                   'unexpectedItems': unexpected,
                   'hasUnexpectedItems': any(v for v in unexpected.values()) or bool(missing_devices) or bool(zero),
                   'summaryCheck': summary_check, 'diskBudget': budget}
        out.write(json.dumps(summary, ensure_ascii=False) + '\n')
    tmp.replace(out_path)
    summary['path'] = out_path.as_posix()
    summary['manifestBytes'] = out_path.stat().st_size
    return summary


def read(path: Path):
    """Yield records one by one (header, entries/file…, summary). Never loads the whole file."""
    with open(path, 'r', encoding='utf-8') as f:
        for line in f:
            line = line.strip()
            if line:
                yield json.loads(line)


def read_header_and_summary(path: Path) -> tuple[dict, dict]:
    header = summary = None
    for rec in read(path):
        if isinstance(rec, dict) and rec.get('record') == 'header':
            header = rec
        elif isinstance(rec, dict) and rec.get('record') == 'summary':
            summary = rec
    if header is None or summary is None:
        raise ToolError('SOURCE_MANIFEST_INVALID', f'{path} lacks header or summary record (incomplete build?)')
    return header, summary


def run_job(job_path) -> int:
    """Container entry for runsStorage volume (runsstore.build_source_manifest): build from a job file and
    write the summary or the error to the job's result path. Counts and hashes only, never line content."""
    job = json.loads(Path(job_path).read_text(encoding='utf-8'))
    try:
        summary = build(Path(job['runDir']), job['runId'], job['devices'], Path(job['out']), job['byFile'],
                        job['runState'], job['progressSource'], disk_floor=job['diskFloor'])
        result, code = summary, 0
    except ToolError as e:
        result, code = e.to_dict(), 2
    tmp = Path(job['result'] + '.tmp')
    tmp.write_text(json.dumps(result, ensure_ascii=False, default=str), encoding='utf-8')
    tmp.replace(job['result'])
    return code


if __name__ == '__main__':
    sys.exit(run_job(sys.argv[1]))
