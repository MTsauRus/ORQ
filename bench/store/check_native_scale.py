"""Read-only final validation of a manifest-backed native ClickHouse replay.

Run only after the input agents and Kafka have drained. This deliberately scans all
source files, so it should not compete with ingestion for source-disk I/O.
No INSERT, ALTER, DELETE, service changes, or resource tuning are performed.
Detailed evidence and source identities stay under data/. The public report has
counts only. Entire raw bodies are compared only for file endpoints and every
failure row; all rows receive an ordered (offset, raw_bytes) fingerprint check.
"""
from __future__ import annotations

import argparse
from collections import Counter
import datetime as dt
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import struct
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[2]
PAIR = struct.Struct('<QQ')
SETTINGS = ('max_threads=2,max_memory_usage=3221225472,max_execution_time=10,'
            'optimize_move_to_prewhere_if_final=0,output_format_json_quote_64bit_integers=0')


class ValidationError(RuntimeError):
    """Contains stable reason codes only, never log bodies or authentication data."""


def scoped_path(path: Path, base: Path) -> Path:
    resolved = path.resolve()
    if not resolved.is_relative_to(base.resolve()):
        raise ValidationError('PATH_OUTSIDE_ALLOWED_DIRECTORY')
    return resolved


def source_path(runs: Path, source: str) -> Path:
    relative = PurePosixPath(source)
    if relative.is_absolute() or '..' in relative.parts or '\\' in source:
        raise ValidationError('INVALID_MANIFEST_SOURCE_PATH')
    return scoped_path(runs.joinpath(*relative.parts), runs)


def local_fingerprint(stream) -> dict:
    """Bounded memory; line endpoints and hashes contain no retained body copies."""
    digest = hashlib.sha256()
    row_count = offset = raw_bytes = 0
    first_hash = last_hash = None
    last_line = b''
    last_offset = 0
    batch = bytearray()
    line_endings = Counter()
    for line in stream:
        length = len(line)
        while length and line[length - 1] in (10, 13):
            length -= 1
        batch.extend(PAIR.pack(offset, length))
        if len(batch) >= 128 * 1024:
            digest.update(batch)
            batch.clear()
        if row_count == 0:
            first_hash = hashlib.sha256(line[:length]).hexdigest()
        last_line = line
        last_offset = offset
        offset += len(line)
        raw_bytes += length
        row_count += 1
        line_endings['crlf' if line.endswith(b'\r\n') else 'lf' if line.endswith(b'\n') else 'none'] += 1
    digest.update(batch)
    if row_count:
        last_hash = hashlib.sha256(last_line.rstrip(b'\r\n')).hexdigest()
    return {'rows': row_count, 'bytes': offset, 'raw_bytes': raw_bytes,
            'first_sha256': first_hash, 'last_sha256': last_hash, 'last_offset': last_offset,
            'offset_length_sha256': digest.hexdigest(), 'line_endings': dict(line_endings)}


def database_fingerprint(stream) -> dict:
    """Hash RowBinary directly and detect identities present in both FINAL tables."""
    digest = hashlib.sha256()
    rows = raw_bytes = duplicates = 0
    previous = first = last = None
    remainder = b''
    duplicate_examples = []
    while True:
        block = stream.read(128 * 1024)
        if not block:
            break
        data = remainder + block
        complete = len(data) - len(data) % PAIR.size
        aligned = memoryview(data)[:complete]
        digest.update(aligned)
        for offset, length in PAIR.iter_unpack(aligned):
            if previous is not None and offset < previous:
                raise ValidationError('DATABASE_OFFSETS_NOT_ORDERED')
            if offset == previous:
                duplicates += 1
                if len(duplicate_examples) < 20:
                    duplicate_examples.append(offset)
            if first is None:
                first = offset
            previous = last = offset
            rows += 1
            raw_bytes += length
        remainder = data[complete:]
    if remainder:
        raise ValidationError('TRUNCATED_DATABASE_ROWBINARY')
    return {'rows': rows, 'raw_bytes': raw_bytes, 'first_offset': first, 'last_offset': last,
            'cross_table_duplicate_rows': duplicates, 'duplicate_offset_examples': duplicate_examples,
            'offset_length_sha256': digest.hexdigest()}


def body_at(path: Path, offset: int) -> tuple[bytes, bool]:
    with path.open('rb') as stream:
        if offset < 0 or offset >= path.stat().st_size:
            return b'', False
        boundary = True
        if offset:
            stream.seek(offset - 1)
            boundary = stream.read(1) == b'\n'
        stream.seek(offset)
        return stream.readline().rstrip(b'\r\n'), boundary


class Database:
    def __init__(self, endpoint: str):
        self.endpoint = endpoint

    def open(self, sql: str, parameters=None, format='JSONEachRow'):
        if not sql.lstrip().startswith('SELECT '):
            raise ValidationError('ONLY_SELECT_IS_ALLOWED')
        query = {'database': 'oht', 'wait_end_of_query': 0}
        for key, value in (parameters or {}).items():
            if isinstance(value, str):
                value = value.replace('\\', '\\\\').replace('\t', '\\t').replace('\n', '\\n').replace('\r', '\\r')
            query['param_' + key] = value
        request = urllib.request.Request(self.endpoint + '?' + urllib.parse.urlencode(query),
            data=(sql + ' SETTINGS ' + SETTINGS + ' FORMAT ' + format).encode('utf-8'),
            headers={'Content-Type': 'text/plain',
                     'X-ClickHouse-User': os.getenv('OHT_BENCH_CH_USER', 'oht'),
                     'X-ClickHouse-Key': os.getenv('OHT_BENCH_CH_PASSWORD', 'oht_local_dev')}, method='POST')
        try:
            return urllib.request.urlopen(request, timeout=60)
        except urllib.error.HTTPError as error:
            error.close()
            raise ValidationError('CLICKHOUSE_HTTP_' + str(error.code)) from None

    def rows(self, sql, parameters=None):
        with self.open(sql, parameters) as response:
            for line in response:
                if line.strip():
                    try:
                        yield json.loads(line)
                    except (ValueError, UnicodeError):
                        raise ValidationError('CLICKHOUSE_RESPONSE_NOT_JSON') from None

    def inventory(self, devices, prefix):
        found = {}
        for device in sorted(devices):
            for table in ('logs_v2', 'log_failures'):
                sql = ('SELECT device_id,source,count() AS rows,min(`offset`) AS first_offset,'
                       'max(`offset`) AS last_offset,max(toUnixTimestamp64Milli(stored_at)) AS latest_stored_ms '
                       'FROM ' + table + ' FINAL WHERE device_id={device:String} AND startsWith(source,{prefix:String}) '
                       'GROUP BY device_id,source')
                for row in self.rows(sql, {'device': device, 'prefix': prefix}):
                    found[(row['device_id'], row['source'], table)] = row
        return found

    def fingerprint(self, device, source):
        sql = ('SELECT toUInt64(`offset`) AS off,toUInt64(raw_bytes) AS bytes FROM ('
               'SELECT `offset`,raw_bytes FROM logs_v2 FINAL WHERE device_id={device:String} AND source={source:String} '
               'UNION ALL SELECT `offset`,raw_bytes FROM log_failures FINAL '
               'WHERE device_id={device:String} AND source={source:String}) ORDER BY off,bytes')
        with self.open(sql, {'device': device, 'source': source}, 'RowBinary') as response:
            return database_fingerprint(response)


def api_detail(endpoint, device, source, offset, status):
    query = urllib.parse.urlencode({'device_id': device, 'source': source, 'offset': offset, 'storage_status': status})
    request = urllib.request.Request(endpoint + '/api/v1/logs/detail?' + query)
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as error:
        code = error.code
        error.close()
        return code, None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--manifest', type=Path, required=True)
    parser.add_argument('--runs-root', type=Path, required=True)
    parser.add_argument('--report', type=Path, required=True)
    parser.add_argument('--private-output', type=Path, required=True)
    parser.add_argument('--expected-rows', type=int, default=200_000_000)
    parser.add_argument('--source-prefix', default='replay/')
    parser.add_argument('--api', default=os.getenv('OHT_BENCH_API', 'http://127.0.0.1:19080'))
    parser.add_argument('--clickhouse', default=os.getenv('OHT_BENCH_CH', 'http://127.0.0.1:19423'))
    args = parser.parse_args()
    manifest_path = scoped_path(args.manifest, ROOT / 'data')
    runs = scoped_path(args.runs_root, ROOT / 'data')
    private = scoped_path(args.private_output, ROOT / 'data')
    report_path = scoped_path(args.report, ROOT / 'bench/results')
    private.mkdir(parents=True, exist_ok=True)
    report_path.parent.mkdir(parents=True, exist_ok=True)
    if (private / 'file-checks.ndjson').exists() or report_path.exists():
        raise ValidationError('REFUSING_TO_OVERWRITE_PRIOR_VALIDATION')
    manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
    files = manifest.get('files', {})
    if manifest.get('error') or manifest.get('generated') != args.expected_rows or not files:
        raise ValidationError('INCOMPLETE_MANIFEST')
    if sum(item['rows'] for item in files.values()) != args.expected_rows:
        raise ValidationError('MANIFEST_ROW_TOTAL_MISMATCH')
    if not args.source_prefix or any(not source.startswith(args.source_prefix) for source in files):
        raise ValidationError('MANIFEST_PREFIX_MISMATCH')
    devices = {item['device'] for item in files.values()}
    database = Database(args.clickhouse)
    started = time.monotonic()
    report = {'started_at': dt.datetime.now(dt.timezone.utc).isoformat(), 'passed': False,
              'expected_rows': args.expected_rows, 'manifest_files': len(files), 'devices': len(devices),
              'completed_files': 0, 'source_bytes_scanned': 0, 'source_rows_scanned': 0,
              'normal_rows': 0, 'failure_rows': 0, 'cross_table_duplicate_rows': 0,
              'missing_sources': 0, 'extra_sources': 0, 'file_count_mismatches': 0,
              'source_manifest_mismatches': 0, 'offset_length_fingerprint_mismatches': 0,
              'endpoint_samples_expected': 0, 'endpoint_samples_verified': 0,
              'endpoint_sample_failures': 0, 'failure_rows_checked': 0,
              'failure_raw_mismatches': 0, 'failure_offset_boundary_mismatches': 0,
              'failure_reason_counts': {}, 'failure_parse_status_counts': {},
              'failures_with_original_invalid_json': 0, 'failures_with_original_valid_json': 0,
              'checks': {}, 'limitations': [
                  'All manifest rows receive ordered offset/byte-length SHA256 comparison, not full raw restoration.',
                  'Raw byte equivalence covers every file endpoint and every failure row only.',
                  'Counts use FINAL per table; cross-table identities are detected in the ordered union.',
                  'Unrelated fixtures outside manifest device/source prefix scope are excluded.',
                  'A preserved failure row proves retention, not successful normal parsing or conversion.']}
    reasons, parse_statuses = Counter(), Counter()
    try:
        columns = list(database.rows("SELECT name,type,default_kind FROM system.columns WHERE database='oht' "
            "AND table='logs_v2' AND name IN ('raw','raw_input','data_input','data_json','data','shape')"))
        indexes = list(database.rows("SELECT name,type_full FROM system.data_skipping_indices "
            "WHERE database='oht' AND table='logs_v2'"))
        version = next(database.rows('SELECT version() AS version'))['version']
        schema = {row['name']: row for row in columns}
        index_names = {row['name'] for row in indexes}
        schema_ok = (version == '26.8.34.13' and
            {name: row['default_kind'] for name, row in schema.items()} == {
                'raw': 'ALIAS', 'raw_input': 'EPHEMERAL', 'data_input': 'EPHEMERAL',
                'data_json': 'ALIAS', 'data': 'MATERIALIZED', 'shape': ''} and
            schema['data']['type'].startswith('JSON(') and index_names == {
                'st_ng2', 'err_ngrams', 'rsn_ngrams', 'method_eq', 'carrier_ng', 'port_ng',
                'et_minmax', 'err_minmax', 'alarm_minmax', 'type_set'} and
            any(row['name'] == 'st_ng2' and 'ngrams(2)' in row['type_full'] for row in indexes))
        report['checks']['native_schema_and_indexes_present'] = schema_ok
        (private / 'schema.json').write_text(json.dumps({'version': version, 'columns': columns, 'indexes': indexes}, indent=2), encoding='utf-8')
        if not schema_ok:
            raise ValidationError('NATIVE_SCHEMA_OR_INDEX_CONTRACT_CHANGED')
        initial = database.inventory(devices, args.source_prefix)
        expected_sources = {(item['device'], source) for source, item in files.items()}
        actual_sources = {(device, source) for device, source, _ in initial}
        report['missing_sources'] = len(expected_sources - actual_sources)
        report['extra_sources'] = len(actual_sources - expected_sources)
        report['normal_rows'] = sum(row['rows'] for key, row in initial.items() if key[2] == 'logs_v2')
        report['failure_rows'] = sum(row['rows'] for key, row in initial.items() if key[2] == 'log_failures')
        (private / 'inventory-before.json').write_text(json.dumps(list(initial.values()), indent=2), encoding='utf-8')
        (private / 'source-differences.json').write_text(json.dumps({
            'missing': sorted(expected_sources - actual_sources), 'extra': sorted(actual_sources - expected_sources)}, indent=2), encoding='utf-8')
        with (private / 'file-checks.ndjson').open('w', encoding='utf-8') as evidence, \
                (private / 'failure-checks.ndjson').open('w', encoding='utf-8') as failed_evidence, \
                (private / 'endpoint-checks.ndjson').open('w', encoding='utf-8') as sample_evidence:
            for number, (source, expected) in enumerate(sorted(files.items()), 1):
                device = expected['device']
                path = source_path(runs, source)
                before = path.stat()
                with path.open('rb', buffering=1024 * 1024) as stream:
                    local = local_fingerprint(stream)
                after = path.stat()
                manifest_ok = all(local[key] == expected[key] for key in
                    ('rows', 'bytes', 'last_offset', 'first_sha256', 'last_sha256'))
                manifest_ok &= before.st_size == after.st_size and before.st_mtime_ns == after.st_mtime_ns
                report['source_manifest_mismatches'] += not manifest_ok
                report['source_bytes_scanned'] += local['bytes']
                report['source_rows_scanned'] += local['rows']
                remote = database.fingerprint(device, source)
                fingerprint_ok = remote['offset_length_sha256'] == local['offset_length_sha256']
                report['offset_length_fingerprint_mismatches'] += not fingerprint_ok
                report['file_count_mismatches'] += remote['rows'] != expected['rows']
                report['cross_table_duplicate_rows'] += remote['cross_table_duplicate_rows']
                endpoints = sorted({0, expected['last_offset']})
                failed_endpoints = set()
                fail_sql = ('SELECT `offset`,raw,failure_reason,parse_status FROM log_failures FINAL '
                            'WHERE device_id={device:String} AND source={source:String} ORDER BY `offset`')
                for failed in database.rows(fail_sql, {'device': device, 'source': source}):
                    offset = int(failed['offset'])
                    original, boundary = body_at(path, offset)
                    raw = failed['raw'].encode('utf-8')
                    matches = boundary and raw == original
                    report['failure_rows_checked'] += 1
                    report['failure_raw_mismatches'] += raw != original
                    report['failure_offset_boundary_mismatches'] += not boundary
                    reasons[failed['failure_reason']] += 1
                    parse_statuses[failed['parse_status']] += 1
                    try:
                        json.loads(original)
                        original_valid = True
                    except (ValueError, UnicodeError):
                        original_valid = False
                    report['failures_with_original_valid_json' if original_valid else 'failures_with_original_invalid_json'] += 1
                    if offset in endpoints:
                        failed_endpoints.add(offset)
                    failed_evidence.write(json.dumps({'device': device, 'source': source, 'offset': offset,
                        'failure_reason': failed['failure_reason'], 'parse_status': failed['parse_status'],
                        'original_is_json': original_valid, 'is_line_boundary': boundary, 'raw_bytes_equal': matches,
                        'original_sha256': hashlib.sha256(original).hexdigest(), 'stored_sha256': hashlib.sha256(raw).hexdigest()}) + '\n')
                for offset in endpoints:
                    original, boundary = body_at(path, offset)
                    status, detail = api_detail(args.api, device, source, offset, 'stored')
                    if status == 404 and offset in failed_endpoints:
                        status, detail = api_detail(args.api, device, source, offset, 'failed')
                    report['endpoint_samples_expected'] += 1
                    matches = status == 200 and boundary and detail['raw'].encode('utf-8') == original
                    report['endpoint_samples_verified'] += bool(matches)
                    report['endpoint_sample_failures'] += not matches
                    sample_evidence.write(json.dumps({'device': device, 'source': source, 'offset': offset,
                        'http_status': status, 'raw_bytes_equal': matches,
                        'storage_status': detail.get('storage_status') if detail else None}) + '\n')
                evidence.write(json.dumps({'device': device, 'source': source, 'manifest_match': manifest_ok,
                    'fingerprint_match': fingerprint_ok, 'local': local, 'database': remote}) + '\n')
                evidence.flush()
                report['completed_files'] = number
                if number % 16 == 0 or number == len(files):
                    print(json.dumps({'phase': 'native_scale_validation', 'files': number, 'total_files': len(files),
                        'rows_checked': report['source_rows_scanned'], 'fingerprint_mismatches': report['offset_length_fingerprint_mismatches'],
                        'cross_table_duplicate_rows': report['cross_table_duplicate_rows'],
                        'endpoint_sample_failures': report['endpoint_sample_failures']}), flush=True)
        final = database.inventory(devices, args.source_prefix)
        (private / 'inventory-after.json').write_text(json.dumps(list(final.values()), indent=2), encoding='utf-8')
        report['checks'] = {
            'native_schema_and_indexes_present': schema_ok,
            'manifest_and_source_files_agree': report['source_manifest_mismatches'] == 0,
            'all_expected_files_and_no_extra_source': report['missing_sources'] == report['extra_sources'] == 0,
            'all_logical_rows_present': report['normal_rows'] + report['failure_rows'] == args.expected_rows,
            'no_cross_table_duplicate_identity': report['cross_table_duplicate_rows'] == 0,
            'every_file_row_count_matches': report['file_count_mismatches'] == 0,
            'every_offset_and_raw_length_fingerprint_matches': report['offset_length_fingerprint_mismatches'] == 0,
            'all_endpoint_samples_restore_exactly': report['endpoint_sample_failures'] == 0,
            'all_failure_rows_compared': report['failure_rows_checked'] == report['failure_rows'],
            'all_failure_raw_matches_original': report['failure_raw_mismatches'] == report['failure_offset_boundary_mismatches'] == 0,
            'data_stayed_quiescent_during_validation': final == initial,
        }
        report['retention_and_identity_passed'] = all(report['checks'].values())
        # Failure retention is not normal processing success; make manual classification unavoidable.
        report['normal_pipeline_passed'] = report['retention_and_identity_passed'] and report['failure_rows'] == 0
        report['passed'] = report['normal_pipeline_passed']
    except Exception as error:
        report['error_type'] = type(error).__name__
        if isinstance(error, ValidationError):
            report['error_code'] = str(error)
        raise
    finally:
        report['failure_reason_counts'] = dict(reasons)
        report['failure_parse_status_counts'] = dict(parse_statuses)
        report['elapsed_seconds'] = round(time.monotonic() - started, 3)
        report_path.write_text(json.dumps(report, indent=2), encoding='utf-8')
        (private / 'report.json').write_text(json.dumps(report, indent=2), encoding='utf-8')
    print(json.dumps({'phase': 'native_scale_validation_complete', 'passed': report['passed'],
        'rows': report['normal_rows'] + report['failure_rows'], 'failure_rows': report['failure_rows'],
        'endpoint_samples': report['endpoint_samples_verified']}), flush=True)
    if not report['passed']:
        raise SystemExit(1)


if __name__ == '__main__':
    main()
