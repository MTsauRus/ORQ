"""AC3 · AC9 · AC6 verdicts against a fake ClickHouse that serves the exact SQL the verifier sends."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from bench.multi_agent import source_manifest as sm, verify
from bench.multi_agent.errors import ToolError
from bench.multi_agent.test_source_manifest import MAIN_TYPES, SIDE_TYPES, write_device

RUN = 'run-20300101T000000Z-beef'
DEVICES = ['TST-0001', 'TST-0002', 'TST-0003']


class FakeClickHouse:
    """Rows: list of dicts {device_id, source, offset, raw, parse_status[, failed]}. FINAL = dedupe by identity.

    failed=True puts the row in log_failures (raw kept → SHA-256 served); otherwise logs_v2 (h = '').
    """

    def __init__(self, rows):
        self.rows_all = rows
        self.queries = []

    def _final(self):
        seen = {}
        for r in self.rows_all:
            seen[(r['device_id'], r['source'], r['offset'])] = r
        return list(seen.values())

    def rows(self, sql, **params):
        self.queries.append(sql)
        p = params.get('p')
        final = [r for r in self._final() if r['source'].startswith(p)]
        if sql == verify.SQL_COUNTS:
            counts = {}
            for r in final:
                counts[(r['device_id'], r['source'])] = counts.get((r['device_id'], r['source']), 0) + 1
            for (d, s), n in counts.items():
                yield {'device_id': d, 'source': s, 'n': str(n)}
        elif sql == verify.SQL_DEVICES:
            counts = {}
            for r in final:
                counts[r['device_id']] = counts.get(r['device_id'], 0) + 1
            for d, n in counts.items():
                yield {'device_id': d, 'n': str(n)}
        elif sql == verify.SQL_DEVICE_ROWS:
            for r in final:
                if r['device_id'] == params['d']:
                    failed = bool(r.get('failed'))
                    h = (r['h'] if 'h' in r else hashlib.sha256(r['raw']).hexdigest()) if failed else r.get('h', '')
                    yield {'source': r['source'], 'offset': str(r['offset']) if r['offset'] is not None else 'x',
                           'h': h, 'parse_status': r['parse_status'], 'device_id': r['device_id'],
                           'failed': 1 if failed else 0}
        elif sql == verify.SQL_DEVICE_PHYSICAL:
            yield {'n': str(sum(1 for r in self.rows_all if r['device_id'] == params['d'] and r['source'].startswith(p)))}
        elif sql == verify.SQL_LAG:
            yield {'p50': 0.5, 'p95': 0.9, 'mx': 1.2, 'n': str(len(final))}
        else:
            raise AssertionError('unexpected SQL: ' + sql)


def rows_from_run(run_dir: Path, device: str) -> list[dict]:
    rows = []
    for path in sorted((run_dir / device).rglob('*.jsonl')):
        rel = RUN + '/' + path.relative_to(run_dir).as_posix()
        data = path.read_bytes()
        pos = 0
        while True:
            end = data.find(b'\n', pos)
            if end < 0:
                break
            raw = data[pos:end]
            if raw.endswith(b'\r'):
                raw = raw[:-1]
            if raw.strip():
                rows.append({'device_id': device, 'source': rel, 'offset': pos, 'raw': raw, 'parse_status': 'VALID'})
            pos = end + 1
    return rows


class VerifyTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.data = Path(self.tmp.name) / 'data'
        self.run_dir = self.data / 'runs' / RUN
        for d in DEVICES:
            write_device(self.run_dir, d, 3)
        self.rows = [r for d in DEVICES for r in rows_from_run(self.run_dir, d)]
        self.manifest = self.data / 'sm.jsonl'
        self.byfile = {t: 9 for t in MAIN_TYPES + SIDE_TYPES}
        self.out = self.data / 'out' / 'verify.json'
        self.clock = [0.0]

    def tearDown(self):
        self.tmp.cleanup()

    def build(self, byfile='ok', state='finished', source='summary'):
        return sm.build(self.run_dir, RUN, DEVICES, self.manifest, self.byfile if byfile == 'ok' else byfile, state, source)

    def run_verify(self, rows, timeout=5, **kw):
        ch = FakeClickHouse(rows)
        sleep = lambda s: self.clock.__setitem__(0, self.clock[0] + s)
        result = verify.verify(self.manifest, ch, timeout, self.out, poll=1, sleep=sleep, clock=lambda: self.clock[0], **kw)
        return result, ch

    def test_complete(self):
        self.build()
        dup = self.rows + self.rows[:5]                       # at-least-once physical duplicates
        result, ch = self.run_verify(dup)
        self.assertEqual(result['completeness'], 'COMPLETE', result['reasons'])
        self.assertTrue(result['ok'])
        self.assertEqual(result['totals']['expected'], 81)
        self.assertEqual(result['totals']['logical'], 81)
        self.assertEqual(result['totals']['physicalDuplicates'], 5)
        self.assertFalse(result['drain']['timedOut'])
        self.assertEqual(result['lagSeconds'], 'NOT_MEASURED')          # no clock-sync note → no number
        self.assertEqual(result['sourceIntegrity']['entries'], 81)
        self.assertTrue(self.out.is_file())
        self.assertEqual(json.loads(self.out.read_text(encoding='utf-8'))['completeness'], 'COMPLETE')
        self.assertFalse(any(p.name.startswith('.verify-index') for p in self.out.parent.iterdir()))
        self.assertTrue(all('raw' not in q.split('SHA256')[0] for q in ch.queries if 'SHA256' in q))
        self.assertTrue(all('logs_v2' in q and 'log_failures' in q for q in ch.queries if 'FROM' in q and 'collected_at' not in q))
        self.assertFalse(any(' logs ' in q or ' logs\n' in q for q in ch.queries))      # v1 table is never read
        self.assertEqual(result['totals']['hashChecked'], 0)                          # logs_v2 keeps no raw
        self.assertEqual(result['tables'], {'normal': 'logs_v2', 'failed': 'log_failures'})

    def test_lag_only_with_clock_sync_note(self):
        self.build()
        result, _ = self.run_verify(self.rows, clock_sync='both PCs NTP-synced to the same server, offset < 50 ms')
        self.assertEqual(result['lagSeconds']['p95'], 0.9)
        self.assertIn('NTP', result['lagSeconds']['clockSync'])

    def test_missing_rows_after_drain_timeout(self):
        self.build()
        result, _ = self.run_verify(self.rows[:-4], timeout=3)
        self.assertEqual(result['completeness'], 'DRAIN_INCOMPLETE')
        self.assertTrue(result['drain']['timedOut'])
        self.assertEqual(result['totals']['missing'], 4)
        self.assertIn('DRAIN_TIMEOUT', result['reasons'])
        self.assertGreaterEqual(self.clock[0], 3)

    def test_extra_identity_and_hash_mismatch(self):
        self.build()
        rows = [dict(r) for r in self.rows]
        # a failure row keeps raw → its SHA-256 is checked; here the stored raw differs from the source
        rows[0] = dict(rows[0], raw=rows[0]['raw'] + b' ', failed=True, parse_status='INVALID')
        rows.append(dict(rows[1], offset=999999))
        result, _ = self.run_verify(rows)
        self.assertEqual(result['completeness'], 'DATA_MISMATCH')
        self.assertEqual(result['totals']['hashMismatch'], 1)
        self.assertEqual(result['totals']['hashChecked'], 1)
        self.assertEqual(result['totals']['failedRows'], 1)
        self.assertEqual(result['failedRows'], 1)
        self.assertEqual(result['totals']['extra'], 1)
        self.assertEqual(result['totals']['missing'], 0)
        self.assertEqual(result['perDevice']['TST-0001']['samples']['hashMismatch'][0][1], rows[0]['offset'])

    def test_failure_row_with_matching_raw_is_complete_but_counted(self):
        self.build()
        rows = [dict(r) for r in self.rows]
        rows[4] = dict(rows[4], failed=True, parse_status='INVALID')     # stored in log_failures, raw intact
        result, _ = self.run_verify(rows)
        self.assertEqual(result['completeness'], 'COMPLETE')
        self.assertEqual(result['totals']['hashChecked'], 1)
        self.assertEqual(result['totals']['hashMismatch'], 0)
        self.assertEqual(result['failedRows'], 1)
        self.assertEqual(result['invalidRows'], 1)

    def test_logs_v2_content_change_is_not_detected(self):
        """logs_v2 stores no raw: a changed line with the same identity passes (documented limitation)."""
        self.build()
        rows = [dict(r) for r in self.rows]
        rows[0] = dict(rows[0], raw=rows[0]['raw'] + b' ')
        result, _ = self.run_verify(rows)
        self.assertEqual(result['completeness'], 'COMPLETE')
        self.assertEqual(result['totals']['hashMismatch'], 0)
        self.assertIn('does not store raw', result['note'])

    def test_failure_row_without_digest_is_malformed(self):
        self.build()
        rows = [dict(r) for r in self.rows] + [dict(self.rows[0], failed=True, h='')]
        result, _ = self.run_verify(rows)
        self.assertEqual(result['completeness'], 'DATA_MISMATCH')
        self.assertEqual(result['totals']['malformedRows'], 1)

    def test_unexpected_device_and_id_mismatch(self):
        self.build()
        rows = list(self.rows)
        rows.append(dict(rows[0], device_id='TST-0099', source=RUN + '/TST-0099/SideLogger/SIDEA_20300101_00.jsonl'))
        rows.append(dict(rows[3], device_id='TST-0002'))      # row says 0002 but path is 0001
        result, _ = self.run_verify(rows)
        self.assertEqual(result['completeness'], 'DATA_MISMATCH')
        self.assertEqual(result['unexpectedDevices'], ['TST-0099'])
        self.assertEqual(result['perDevice']['TST-0002']['idMismatch'], 1)
        self.assertEqual(result['perDevice']['TST-0002']['extra'], 1)
        self.assertGreaterEqual(result['drain']['unexpectedSourceCount'], 1)
        self.assertGreaterEqual(result['drain']['deviceSourceMismatchCount'], 1)

    def test_zero_row_device(self):
        self.build()
        rows = [r for r in self.rows if r['device_id'] != 'TST-0003']
        result, _ = self.run_verify(rows, timeout=1)
        self.assertIn('TST-0003', result['totals']['zeroRowDevices'])
        self.assertTrue(result['perDevice']['TST-0003']['zeroRows'])
        self.assertEqual(result['perDevice']['TST-0003']['missing'], 27)

    def test_source_summary_states_block_pass_even_when_db_matches(self):
        self.build(byfile={**self.byfile, 'SIDEA': 10})
        result, _ = self.run_verify(self.rows)
        self.assertEqual(result['completeness'], 'SOURCE_MISMATCH')
        self.assertEqual(result['totals']['missing'], 0)
        self.build(byfile=None)
        result, _ = self.run_verify(self.rows)
        self.assertEqual(result['completeness'], 'INCONCLUSIVE')
        self.build(state='stopped')                            # stopped + summary: diagnostic only, never COMPLETE
        result, _ = self.run_verify(self.rows)
        self.assertEqual(result['completeness'], 'INCONCLUSIVE')
        self.assertIn('SUMMARY_RUN_NOT_FINISHED', result['reasons'])

    def test_unexpected_source_items_block_pass_unless_allowed(self):
        p = self.run_dir / 'TST-0001' / 'SideLogger' / 'SIDEA_20300101_00.jsonl'
        p.write_bytes(p.read_bytes() + b'\n\n')
        self.build()
        result, _ = self.run_verify(self.rows)
        self.assertEqual(result['completeness'], 'SOURCE_MISMATCH')
        self.assertIn('UNEXPECTED_SOURCE_ITEMS', result['reasons'])
        result, _ = self.run_verify(self.rows, allow_unexpected_source=True)
        self.assertEqual(result['completeness'], 'COMPLETE')

    def test_invalid_rows_counted_not_hidden(self):
        self.build()
        rows = [dict(r) for r in self.rows]
        rows[2]['parse_status'] = 'INVALID'
        result, _ = self.run_verify(rows)
        self.assertEqual(result['completeness'], 'COMPLETE')
        self.assertEqual(result['invalidRows'], 1)

    def test_other_run_rows_are_excluded(self):
        self.build()
        other = [dict(r, source=r['source'].replace(RUN, 'run-other')) for r in self.rows]
        result, _ = self.run_verify(self.rows + other)
        self.assertEqual(result['completeness'], 'COMPLETE')
        self.assertEqual(result['totals']['logical'], 81)

    # ── source manifest integrity ────────────────────────────────────────────────────────────────

    def inject(self, transform):
        """Rewrite the manifest line by line through transform(parsed) → list of lines (None = drop)."""
        lines = []
        for raw in self.manifest.read_text(encoding='utf-8').splitlines():
            for out in transform(json.loads(raw)):
                lines.append(json.dumps(out, ensure_ascii=False))
        self.manifest.write_text('\n'.join(lines) + '\n', encoding='utf-8')

    def test_conflicting_identity_in_source_manifest_is_a_failure(self):
        self.build()
        bad = '0' * 64

        def transform(rec):
            if isinstance(rec, list) and rec[1] == 0 and rec[2] == 0:
                return [['e', 0, 0, bad], rec]          # wrong hash first, correct hash second, same identity
            return [rec]

        self.inject(transform)
        result, _ = self.run_verify(self.rows)          # DB holds exactly the one correct row
        self.assertEqual(result['completeness'], 'SOURCE_MISMATCH')
        self.assertIn('SOURCE_CONFLICTING_IDENTITIES', result['reasons'])
        self.assertEqual(result['sourceIntegrity']['conflictingIdentities']['count'], 1)
        self.assertEqual(result['sourceIntegrity']['conflictingIdentities']['sample'], [[0, 0]])
        self.assertFalse(result['ok'])

    def test_duplicate_identity_in_source_manifest_is_a_failure(self):
        self.build()
        self.inject(lambda rec: [rec, rec] if isinstance(rec, list) and rec[1] == 1 and rec[2] == 0 else [rec])
        result, _ = self.run_verify(self.rows)
        self.assertEqual(result['completeness'], 'SOURCE_MISMATCH')
        self.assertIn('SOURCE_DUPLICATE_IDENTITIES', result['reasons'])
        self.assertEqual(result['sourceIntegrity']['duplicateIdentities']['count'], 1)

    def test_structural_errors_make_it_inconclusive(self):
        self.build()

        def wrong_lines(rec):
            if isinstance(rec, dict) and rec.get('record') == 'file' and rec['idx'] == 2:
                return [{**rec, 'lines': rec['lines'] + 1}]
            return [rec]

        self.inject(wrong_lines)
        result, _ = self.run_verify(self.rows)
        self.assertEqual(result['completeness'], 'INCONCLUSIVE')
        self.assertIn('SOURCE_MANIFEST_STRUCTURE', result['reasons'])
        self.build()

        def wrong_device(rec):
            if isinstance(rec, dict) and rec.get('record') == 'file' and rec['idx'] == 0:
                return [{**rec, 'device': 'TST-0002'}]
            return [rec]

        self.inject(wrong_device)
        result, _ = self.run_verify(self.rows)
        self.assertEqual(result['completeness'], 'INCONCLUSIVE')
        self.build()
        self.inject(lambda rec: [] if isinstance(rec, dict) and rec.get('record') == 'summary' else [rec])
        with self.assertRaises(ToolError) as ctx:
            self.run_verify(self.rows)
        self.assertEqual(ctx.exception.code, 'SOURCE_MANIFEST_INVALID')
        self.build()
        self.inject(lambda rec: [{**rec, 'sourcePrefix': 'other/'}] if isinstance(rec, dict)
                    and rec.get('record') == 'header' else [rec])
        with self.assertRaises(ToolError) as ctx:
            self.run_verify(self.rows)
        self.assertEqual(ctx.exception.code, 'SOURCE_MANIFEST_INVALID')

    def test_malformed_and_duplicate_db_rows(self):
        self.build()
        rows = list(self.rows) + [dict(self.rows[0], offset=None, h='zz')]
        result, _ = self.run_verify(rows)
        self.assertEqual(result['completeness'], 'DATA_MISMATCH')
        self.assertEqual(result['totals']['malformedRows'], 1)

    def test_paths_and_disk_budget(self):
        self.build()
        with self.assertRaises(ToolError) as ctx:
            verify.verify(self.manifest, FakeClickHouse(self.rows), 1, Path(self.tmp.name) / 'elsewhere.json')
        self.assertEqual(ctx.exception.code, 'PATH_OUTSIDE_DATA')
        tiny = mock.Mock(return_value=mock.Mock(free=10, total=100))
        with mock.patch.object(verify.shutil, 'disk_usage', tiny):
            with self.assertRaises(ToolError) as ctx:
                self.run_verify(self.rows)
        self.assertEqual(ctx.exception.code, 'DISK_BUDGET')
        self.assertFalse(self.out.exists())


if __name__ == '__main__':
    unittest.main()
