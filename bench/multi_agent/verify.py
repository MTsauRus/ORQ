"""`verify` (PC B): compare the source manifest with ClickHouse FINAL rows for one run.

Bounded memory: the manifest is streamed once into an on-disk SQLite index (files + every identity
with its hash); ClickHouse responses are streamed line by line; per-device comparison walks the DB
rows and marks identities in the index. Python memory does not grow with source or DB size, only
fixed-size samples (≤ SAMPLE) are kept. Index space is checked first; too little → DISK_BUDGET, never
a count-only fallback.

Index build detects contradictions inside the source manifest itself: the same (source, offset)
twice with equal hashes (duplicate) or different hashes (conflict), device/source path mismatch,
entries without a file record, file line counts that do not match their entries, malformed rows.
Phase 1  per-source counts (fast failure, drain wait up to --timeout; timeout = DRAIN_INCOMPLETE, not "lost")
Phase 2  per device: every identity (device_id, source, offset) from BOTH STO-403 tables — `logs_v2`
         (normal rows: native JSON + shape, raw is NOT stored) and `log_failures` (rows that failed
         parsing/restore: raw + reason). SHA-256 is compared only where ClickHouse still has the raw line
         (`log_failures`, computed inside the DB as lower(hex(SHA256(raw))) so raw never leaves it);
         for `logs_v2` rows the check is identity + parse_status only (QA-916 2026-11-03: the v1 `logs`
         table the tool used before is empty since STO-403). Missing, extra, hash mismatch,
         parse_status != VALID / failure rows, device_id/source path mismatch, zero-row devices, devices
         outside the list, DB duplicate rows and malformed DB rows are separate counters. Physical vs
         logical shows at-least-once duplicates.
Completeness: COMPLETE | SOURCE_MISMATCH | DRAIN_INCOMPLETE | DATA_MISMATCH | INCONCLUSIVE.
Cause is NOT_DETERMINED here; the operator fills it from LB status/retry/lag observations.
stored_at − collected_at is reported only with an operator clock-sync note; otherwise NOT_MEASURED.
"""
from __future__ import annotations

import datetime as dt
import json
from pathlib import Path
import re
import shutil
import sqlite3
import time
import urllib.parse

from . import httpx, source_manifest
from .errors import ToolError
from .paths import require_under_data
from .resources import NOT_MEASURED

# STO-403 tables. Both are ReplacingMergeTree ORDER BY (device_id, source, offset); FINAL = one row per identity.
TABLE_OK = 'logs_v2'          # normal rows, no raw column
TABLE_FAILED = 'log_failures'  # parse/restore failures, raw kept
_IDENTITIES = (f'SELECT device_id, source FROM {TABLE_OK} FINAL WHERE startsWith(source, {{p:String}}) '
               f'UNION ALL SELECT device_id, source FROM {TABLE_FAILED} FINAL WHERE startsWith(source, {{p:String}})')
SQL_COUNTS = f'SELECT device_id, source, count() AS n FROM ({_IDENTITIES}) GROUP BY device_id, source'
SQL_DEVICES = f'SELECT device_id, count() AS n FROM ({_IDENTITIES}) GROUP BY device_id'
# h is '' for logs_v2 rows (raw not stored → identity-only); failed = 1 marks a log_failures row.
SQL_DEVICE_ROWS = (f'SELECT source, toString(`offset`) AS offset, \'\' AS h, parse_status, device_id, 0 AS failed '
                   f'FROM {TABLE_OK} FINAL WHERE device_id = {{d:String}} AND startsWith(source, {{p:String}}) '
                   f'UNION ALL '
                   f'SELECT source, toString(`offset`) AS offset, lower(hex(SHA256(raw))) AS h, parse_status, device_id, 1 AS failed '
                   f'FROM {TABLE_FAILED} FINAL WHERE device_id = {{d:String}} AND startsWith(source, {{p:String}})')
SQL_DEVICE_PHYSICAL = (f'SELECT (SELECT count() FROM {TABLE_OK} WHERE device_id = {{d:String}} AND startsWith(source, {{p:String}})) '
                       f'+ (SELECT count() FROM {TABLE_FAILED} WHERE device_id = {{d:String}} AND startsWith(source, {{p:String}})) AS n')
SQL_LAG = ('SELECT quantile(0.5)(toFloat64(stored_at - collected_at)) AS p50, '
           'quantile(0.95)(toFloat64(stored_at - collected_at)) AS p95, '
           'max(toFloat64(stored_at - collected_at)) AS mx, count() AS n '
           f'FROM {TABLE_OK} FINAL WHERE startsWith(source, {{p:String}})')
SAMPLE = 20
HEX64 = re.compile(r'^[0-9a-f]{64}$')
INDEX_FACTOR = 2   # SQLite index bytes ≈ manifest bytes × 2 (hash text + btree) — conservative


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec='seconds').replace('+00:00', 'Z')


class ClickHouse:
    def __init__(self, url: str, user: str, password: str, timeout: float = 600, stream=httpx.stream_lines):
        self.url, self.user, self.password, self.timeout, self.stream = url.rstrip('/'), user, password, timeout, stream

    def rows(self, sql: str, **params):
        q = {'user': self.user, 'password': self.password, 'database': 'oht', 'default_format': 'JSONEachRow'}
        q.update({f'param_{k}': v for k, v in params.items()})
        for line in self.stream('POST', f'{self.url}/?{urllib.parse.urlencode(q)}', sql.encode('utf-8'),
                                {'Content-Type': 'text/plain'}, timeout=self.timeout, code='CLICKHOUSE_FAILED'):
            yield json.loads(line)


class Sample:
    """Keeps at most SAMPLE items plus the full count."""

    def __init__(self):
        self.count = 0
        self.items = []

    def add(self, item):
        self.count += 1
        if len(self.items) < SAMPLE:
            self.items.append(item)

    def as_dict(self):
        return {'count': self.count, 'sample': self.items}


# ── index ──────────────────────────────────────────────────────────────────────────────────────

def build_index(manifest_path: Path, index_path: Path) -> tuple[dict, dict, dict]:
    """Stream the manifest into SQLite. Returns (header, summary, integrity stats)."""
    if index_path.exists():
        index_path.unlink()
    db = sqlite3.connect(index_path)
    try:
        return _build_index(db, manifest_path)
    finally:
        db.close()


def _build_index(db, manifest_path: Path) -> tuple[dict, dict, dict]:
    db.execute('PRAGMA journal_mode=OFF')
    db.execute('PRAGMA synchronous=OFF')
    db.execute('CREATE TABLE files(idx INTEGER PRIMARY KEY, source TEXT UNIQUE, device TEXT, lines INTEGER, '
               'stored INTEGER DEFAULT 0)')
    db.execute('CREATE TABLE entries(idx INTEGER, offset INTEGER, hash TEXT, seen INTEGER DEFAULT 0, '
               'PRIMARY KEY(idx, offset)) WITHOUT ROWID')
    header = summary = None
    stats = {'entries': 0, 'duplicateIdentities': Sample(), 'conflictingIdentities': Sample(),
             'structuralErrors': Sample(), 'files': 0}
    devices = None
    prefix = None
    pending_counts: dict[int, int] = {}      # idx → entries seen before its file record (bounded: one file at a time)
    seen_file_idx = set()
    batch = []

    def flush():
        if batch:
            db.executemany('INSERT OR IGNORE INTO entries(idx, offset, hash) VALUES (?, ?, ?)', batch)
            batch.clear()

    for n, rec in enumerate(source_manifest.read(manifest_path), 1):
        if isinstance(rec, list):
            if len(rec) != 4 or rec[0] != 'e' or not isinstance(rec[1], int) or not isinstance(rec[2], int) \
                    or rec[2] < 0 or not isinstance(rec[3], str) or not HEX64.match(rec[3]):
                stats['structuralErrors'].add(f'line {n}: malformed entry')
                continue
            if header is None:
                stats['structuralErrors'].add(f'line {n}: entry before header')
                continue
            if rec[1] in seen_file_idx:
                stats['structuralErrors'].add(f'line {n}: entry after its file record (idx {rec[1]})')
                continue
            # detect duplicates/conflicts exactly: look up before insert (flush keeps the order consistent)
            flush()
            row = db.execute('SELECT hash FROM entries WHERE idx=? AND offset=?', (rec[1], rec[2])).fetchone()
            if row is not None:
                (stats['duplicateIdentities'] if row[0] == rec[3] else stats['conflictingIdentities']).add(
                    [rec[1], rec[2]])
                continue
            batch.append((rec[1], rec[2], rec[3]))
            pending_counts[rec[1]] = pending_counts.get(rec[1], 0) + 1
            stats['entries'] += 1
            if len(batch) >= 5000:
                flush()
            continue
        if not isinstance(rec, dict) or 'record' not in rec:
            stats['structuralErrors'].add(f'line {n}: not a record')
            continue
        kind = rec['record']
        if kind == 'header':
            if header is not None:
                stats['structuralErrors'].add(f'line {n}: second header')
                continue
            header = rec
            devices = header.get('devices')
            prefix = header.get('sourcePrefix')
            if header.get('schemaVersion') != source_manifest.SCHEMA or not isinstance(devices, list) or not devices \
                    or len(set(devices)) != len(devices) or prefix != f'{header.get("runId")}/':
                raise ToolError('SOURCE_MANIFEST_INVALID', 'header is malformed (schema, devices or sourcePrefix)')
        elif kind == 'file':
            flush()
            idx, source, device, lines = rec.get('idx'), rec.get('source'), rec.get('device'), rec.get('lines')
            if not isinstance(idx, int) or not isinstance(source, str) or not isinstance(lines, int) \
                    or not isinstance(device, str) or header is None:
                stats['structuralErrors'].add(f'line {n}: malformed file record')
                continue
            if idx in seen_file_idx:
                stats['structuralErrors'].add(f'line {n}: duplicate file idx {idx}')
                continue
            seen_file_idx.add(idx)
            parts = source.split('/')
            if not source.startswith(prefix) or len(parts) < 3 or parts[1] != device or device not in set(devices):
                stats['structuralErrors'].add(f'line {n}: source/device mismatch for idx {idx}')
            counted = pending_counts.pop(idx, 0)
            if counted != lines:
                stats['structuralErrors'].add(f'line {n}: file idx {idx} declares {lines} lines but has {counted} entries')
            try:
                db.execute('INSERT INTO files(idx, source, device, lines) VALUES (?, ?, ?, ?)', (idx, source, device, lines))
            except sqlite3.IntegrityError:
                stats['structuralErrors'].add(f'line {n}: duplicate source {source[:80]}')
            stats['files'] += 1
        elif kind == 'summary':
            summary = rec
        else:
            stats['structuralErrors'].add(f'line {n}: unknown record {kind}')
    flush()
    for idx in pending_counts:
        stats['structuralErrors'].add(f'entries for idx {idx} have no file record')
    db.commit()
    if header is None or summary is None:
        raise ToolError('SOURCE_MANIFEST_INVALID', 'manifest lacks header or summary record (incomplete build?)')
    return header, summary, {k: (v.as_dict() if isinstance(v, Sample) else v) for k, v in stats.items()}


# ── phases ─────────────────────────────────────────────────────────────────────────────────────

def wait_counts(ch, db, prefix: str, timeout: float, poll: float, sleep, clock) -> dict:
    expected_total = db.execute('SELECT coalesce(sum(lines), 0) FROM files').fetchone()[0]
    started = clock()
    deadline = started + timeout
    while True:
        db.execute('UPDATE files SET stored = 0')
        unexpected = Sample()
        mismatch = Sample()
        logical = 0
        for row in ch.rows(SQL_COUNTS, p=prefix):
            n = int(row['n'])
            logical += n
            hit = db.execute('SELECT device FROM files WHERE source=?', (row['source'],)).fetchone()
            if hit is None:
                unexpected.add(row['source'])
                continue
            if hit[0] != row['device_id']:
                mismatch.add([row['source'], row['device_id']])
            db.execute('UPDATE files SET stored = stored + ? WHERE source=?', (n, row['source']))
        db.commit()
        short = db.execute('SELECT count(*) FROM files WHERE stored < lines').fetchone()[0]
        if short == 0 or clock() >= deadline:
            break
        sleep(poll)
    short_sample = db.execute('SELECT source, lines, stored FROM files WHERE stored < lines LIMIT ?', (SAMPLE,)).fetchall()
    return {'expectedLines': expected_total, 'logicalLines': logical, 'waitedSec': round(clock() - started, 1),
            'timedOut': short > 0, 'shortSources': short,
            'shortSample': {s: [l, st] for s, l, st in short_sample},
            'unexpectedSources': unexpected.items, 'unexpectedSourceCount': unexpected.count,
            'deviceSourceMismatch': mismatch.items, 'deviceSourceMismatchCount': mismatch.count}


def compare_device(ch, db, prefix: str, device: str) -> dict:
    sources = {s: i for i, s in db.execute('SELECT idx, source FROM files WHERE device=?', (device,))}
    expected = db.execute('SELECT coalesce(sum(lines), 0) FROM files WHERE device=?', (device,)).fetchone()[0]
    extra, mismatch, id_mismatch, malformed, dup_rows = Sample(), Sample(), Sample(), Sample(), Sample()
    invalid = 0
    failed = 0
    hashed = 0
    logical = 0
    for row in ch.rows(SQL_DEVICE_ROWS, d=device, p=prefix):
        logical += 1
        source, offset, digest = row.get('source'), row.get('offset'), row.get('h')
        is_failed = str(row.get('failed', 0)) == '1'
        try:
            offset = int(offset)
        except (TypeError, ValueError):
            offset = None
        # '' = logs_v2 row (no raw in the DB, identity-only). A log_failures row must carry a real digest.
        if not isinstance(source, str) or offset is None or offset < 0 or not isinstance(digest, str) \
                or (digest != '' and not HEX64.match(digest)) or (is_failed and digest == ''):
            malformed.add([source, row.get('offset')])
            continue
        key = [source, offset]
        if source.split('/')[1:2] != [device] or row.get('device_id') != device:
            id_mismatch.add(key)
        idx = sources.get(source)
        hit = db.execute('SELECT hash, seen FROM entries WHERE idx=? AND offset=?', (idx, offset)).fetchone() \
            if idx is not None else None
        if hit is None:
            extra.add(key)
            continue
        if hit[1]:
            dup_rows.add(key)
        else:
            db.execute('UPDATE entries SET seen=1 WHERE idx=? AND offset=?', (idx, offset))
        if digest:
            hashed += 1
            if hit[0] != digest:
                mismatch.add(key)
        if is_failed:
            failed += 1
        if is_failed or row.get('parse_status') != 'VALID':
            invalid += 1
    db.commit()
    missing_count = db.execute('SELECT count(*) FROM entries e JOIN files f ON f.idx = e.idx WHERE f.device=? AND e.seen=0',
                               (device,)).fetchone()[0]
    missing_sample = db.execute('SELECT f.source, e.offset FROM entries e JOIN files f ON f.idx = e.idx '
                                'WHERE f.device=? AND e.seen=0 LIMIT ?', (device, SAMPLE)).fetchall()
    physical_row = next(ch.rows(SQL_DEVICE_PHYSICAL, d=device, p=prefix), None)
    physical = int(physical_row['n']) if physical_row else logical
    return {'expected': expected, 'logical': logical, 'physical': physical,
            'physicalDuplicates': max(0, physical - logical), 'missing': missing_count, 'extra': extra.count,
            'hashMismatch': mismatch.count, 'hashChecked': hashed, 'failedRows': failed,
            'invalid': invalid, 'idMismatch': id_mismatch.count,
            'malformedRows': malformed.count, 'duplicateDbRows': dup_rows.count, 'zeroRows': logical == 0,
            'samples': {'missing': [list(m) for m in missing_sample], 'extra': extra.items,
                        'hashMismatch': mismatch.items, 'idMismatch': id_mismatch.items,
                        'malformedRows': malformed.items, 'duplicateDbRows': dup_rows.items}}


def verify(manifest_path: Path, ch, timeout: float, out_path: Path, poll: float = 2.0, sleep=time.sleep,
           clock=time.monotonic, allow_unexpected_source: bool = False, clock_sync: str | None = None,
           keep_index: bool = False) -> dict:
    manifest_path = require_under_data(manifest_path, 'source manifest')
    out_path = require_under_data(out_path, 'verify output')
    out_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_bytes = manifest_path.stat().st_size
    usage = shutil.disk_usage(out_path.parent)
    needed = manifest_bytes * INDEX_FACTOR
    if usage.free < needed:
        raise ToolError('DISK_BUDGET', f'index needs about {needed} bytes free next to {out_path.parent}, free '
                        f'{usage.free}; verification aborted (no count-only fallback)', needed=needed, free=usage.free)
    index_path = out_path.parent / f'.verify-index-{manifest_path.stem}.sqlite'
    db = None
    try:
        header, summary, integrity = build_index(manifest_path, index_path)
        db = sqlite3.connect(index_path)
        prefix = header['sourcePrefix']
        devices = header['devices']
        result = {'schemaVersion': 2, 'runId': header['runId'], 'sourcePrefix': prefix, 'devices': len(devices),
                  'sourceManifest': manifest_path.as_posix(), 'sourceManifestBytes': manifest_bytes,
                  'startedAt': utc_now(), 'completeness': None, 'cause': 'NOT_DETERMINED', 'reasons': [],
                  'sourceIntegrity': integrity,
                  'sourceSummary': {'runState': summary.get('runState'), 'summaryCheck': summary['summaryCheck'],
                                    'unexpectedItems': summary['unexpectedItems'],
                                    'zeroLineDevices': summary['zeroLineDevices'],
                                    'missingDevices': summary['missingDevices']}}
        reasons = result['reasons']
        if integrity['structuralErrors']['count']:
            reasons.append('SOURCE_MANIFEST_STRUCTURE')
        if integrity['conflictingIdentities']['count']:
            reasons.append('SOURCE_CONFLICTING_IDENTITIES')
        if integrity['duplicateIdentities']['count']:
            reasons.append('SOURCE_DUPLICATE_IDENTITIES')
        if summary['summaryCheck']['status'] == 'INCONCLUSIVE':
            reasons.append('SUMMARY_' + summary['summaryCheck'].get('reason', 'INCONCLUSIVE'))
        elif summary['summaryCheck']['status'] != 'OK':
            reasons.append('GENERATOR_SUMMARY_VS_FILES')
        if summary['hasUnexpectedItems'] and not allow_unexpected_source:
            reasons.append('UNEXPECTED_SOURCE_ITEMS')

        drain = wait_counts(ch, db, prefix, timeout, poll, sleep, clock)
        result['drain'] = drain
        device_set = set(devices)
        unexpected_devices = Sample()
        for row in ch.rows(SQL_DEVICES, p=prefix):
            if row['device_id'] not in device_set:
                unexpected_devices.add(row['device_id'])
        result['unexpectedDevices'] = unexpected_devices.items
        result['unexpectedDeviceCount'] = unexpected_devices.count

        per_device = {}
        for device in devices:
            per_device[device] = compare_device(ch, db, prefix, device)
        result['perDevice'] = per_device
        keys = ('expected', 'logical', 'physical', 'physicalDuplicates', 'missing', 'extra', 'hashMismatch', 'hashChecked',
                'failedRows', 'invalid', 'idMismatch', 'malformedRows', 'duplicateDbRows')
        totals = {k: sum(d[k] for d in per_device.values()) for k in keys}
        totals['zeroRowDevices'] = sorted(d for d, v in per_device.items() if v['zeroRows'])
        result['totals'] = totals

        if clock_sync:
            try:
                lag = next(ch.rows(SQL_LAG, p=prefix), None)
                result['lagSeconds'] = ({'p50': lag['p50'], 'p95': lag['p95'], 'max': lag['mx'], 'n': int(lag['n']),
                                         'clockSync': clock_sync} if lag else NOT_MEASURED)
            except (ToolError, KeyError, TypeError):
                result['lagSeconds'] = NOT_MEASURED
        else:
            result['lagSeconds'] = NOT_MEASURED
            result['lagNote'] = 'stored_at - collected_at needs an A/B clock-sync note (--clock-sync); not reported'

        data_problems = any(totals[k] for k in ('missing', 'extra', 'hashMismatch', 'idMismatch', 'malformedRows',
                                                'duplicateDbRows')) \
            or bool(totals['zeroRowDevices']) or unexpected_devices.count > 0 or drain['unexpectedSourceCount'] > 0 \
            or drain['deviceSourceMismatchCount'] > 0
        if 'SOURCE_MANIFEST_STRUCTURE' in reasons or any(r.startswith('SUMMARY_') for r in reasons):
            completeness = 'INCONCLUSIVE'
        elif any(r in reasons for r in ('SOURCE_CONFLICTING_IDENTITIES', 'SOURCE_DUPLICATE_IDENTITIES',
                                        'GENERATOR_SUMMARY_VS_FILES', 'UNEXPECTED_SOURCE_ITEMS')):
            completeness = 'SOURCE_MISMATCH'
        elif drain['timedOut']:
            completeness = 'DRAIN_INCOMPLETE'
            reasons.append('DRAIN_TIMEOUT')
        elif data_problems:
            completeness = 'DATA_MISMATCH'
            reasons.extend(k for k in ('missing', 'extra', 'hashMismatch', 'idMismatch', 'malformedRows',
                                       'duplicateDbRows') if totals[k])
            if totals['zeroRowDevices']:
                reasons.append('zeroRowDevices')
            if unexpected_devices.count:
                reasons.append('unexpectedDevices')
            if drain['unexpectedSourceCount'] or drain['deviceSourceMismatchCount']:
                reasons.append('unexpectedSources')
        else:
            completeness = 'COMPLETE'
        if drain['timedOut'] and completeness != 'DRAIN_INCOMPLETE':
            reasons.append('DRAIN_TIMEOUT')
        result['completeness'] = completeness
        result['ok'] = completeness == 'COMPLETE'
        result['invalidRows'] = totals['invalid']
        result['failedRows'] = totals['failedRows']
        result['tables'] = {'normal': TABLE_OK, 'failed': TABLE_FAILED}
        result['endedAt'] = utc_now()
        result['note'] = ('HTTP 200 counts are not used; this is FINAL-row identity against the source over '
                          f'{TABLE_OK} + {TABLE_FAILED}. SHA-256 of the raw line is compared only for {TABLE_FAILED} '
                          f'rows (hashChecked); {TABLE_OK} does not store raw, so content equality there is not '
                          'verified here. DRAIN_INCOMPLETE is not proof of permanent loss.')
        out_path.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding='utf-8')
        result['resultFile'] = out_path.as_posix()
        return result
    finally:
        if db is not None:
            db.close()
        if not keep_index:
            try:
                index_path.unlink()
            except OSError:
                pass
