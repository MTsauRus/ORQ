"""AC9 · AC6: source manifest line rules, type mapping, generator-summary comparison, placement. Synthetic lines only."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from bench.multi_agent import source_manifest as sm
from bench.multi_agent.errors import ToolError

MAIN_TYPES = ['MAIN_A', 'MAIN_B', 'MAIN_C', 'MAIN_D']
SIDE_TYPES = ['SIDEA', 'SIDEB', 'SIDEC', 'SIDED', 'SIDEE']


def line(i: int, note: str = 'synthetic') -> bytes:
    return json.dumps({'time': '2030-01-01T00:00:00.000Z', 'lvl': 'INFO', 'grp': 'DEV', 'ev': 'NOTES',
                       'data': {'mth': note, 'i': i}}, ensure_ascii=False, separators=(',', ':')).encode('utf-8')


def write_device(run_dir: Path, device: str, per_file: int = 3, hour: str = '20300101_00') -> dict:
    """Returns {source_rel: [(offset, sha256)]} for the files written."""
    expected = {}
    for t in MAIN_TYPES:
        rel = f'{device}/MainLogger/{t}/{hour}_{t}.jsonl'
        expected[rel] = write_file(run_dir / rel, [line(i, t) for i in range(per_file)])
    for t in SIDE_TYPES:
        rel = f'{device}/SideLogger/{t}_{hour}.jsonl'
        expected[rel] = write_file(run_dir / rel, [line(i, t) for i in range(per_file)])
    return expected


def write_file(path: Path, lines: list[bytes], endings=None, tail: bytes = b'') -> list[tuple[int, str]]:
    path.parent.mkdir(parents=True, exist_ok=True)
    out = []
    data = b''
    for i, raw in enumerate(lines):
        ending = (endings or {}).get(i, b'\n')
        if raw.strip():
            out.append((len(data), hashlib.sha256(raw).hexdigest()))
        data += raw + ending
    data += tail
    path.write_bytes(data)
    return out


def entries_by_source(manifest_path: Path) -> dict:
    """Test helper: {source: [(offset, hash)]} rebuilt from the streamed entry lines."""
    pending = {}
    out = {}
    for rec in sm.read(manifest_path):
        if isinstance(rec, list):
            pending.setdefault(rec[1], []).append((rec[2], rec[3]))
        elif rec['record'] == 'file':
            out[rec['source']] = pending.pop(rec['idx'], [])
    assert not pending
    return out


def scan(path: Path):
    entries = []
    stats = sm.scan_file(path, lambda o, h: entries.append((o, h)))
    return entries, stats


class ClassifyTest(unittest.TestCase):
    def test_matches_backend_rules(self):
        self.assertEqual(sm.classify('run-1/OHT-0001/MainLogger/MAIN_A/20300101_09_MAIN_A.jsonl'),
                         ('MainLogger', 'MAIN_A'))
        self.assertEqual(sm.classify('run-1/OHT-0001/SideLogger/SIDEA_20300101_09.jsonl'), ('SideLogger', 'SIDEA'))
        self.assertEqual(sm.classify('run-1/OHT-0001/MainLogger/MAIN_A/20300101_09_MAIN_D.jsonl'),
                         ('MainLogger', 'UNKNOWN'))
        self.assertEqual(sm.classify('run-1/OHT-0001/SideLogger/lower_20300101_09.jsonl'), ('SideLogger', 'UNKNOWN'))
        self.assertEqual(sm.classify('run-1/OHT-0001/x.jsonl'), ('UNKNOWN', 'UNKNOWN'))


class ScanTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def test_line_rules(self):
        p = self.root / 'f.jsonl'
        lines = [line(0), line(1, 'crlf'), b'', b'   \t', line(2, '한글 · 공백  두 칸'), b'\xff\xfebad']
        expected = write_file(p, lines, endings={1: b'\r\n'}, tail=b'{"unterminated":')
        entries, scanned = scan(p)
        self.assertEqual(entries, expected)
        self.assertEqual((scanned['lines'], scanned['blank'], scanned['invalidUtf8'], scanned['incomplete'],
                          scanned['crlf']), (4, 2, 1, 1, 1))
        self.assertEqual(scanned['incompleteBytes'], len(b'{"unterminated":'))
        self.assertEqual(scanned['bytes'], p.stat().st_size)
        self.assertEqual(entries[1][1], hashlib.sha256(line(1, 'crlf')).hexdigest())

    def test_chunk_boundary(self):
        p = self.root / 'big.jsonl'
        raw = [line(i, 'x' * 50) for i in range(30000)]       # > 1 MiB so lines straddle chunk boundaries
        expected = write_file(p, raw)
        entries, scanned = scan(p)
        self.assertEqual(scanned['lines'], 30000)
        self.assertEqual(entries[-1], expected[-1])
        self.assertEqual(entries[12345], expected[12345])


class BuildTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.data = Path(self.tmp.name) / 'data'
        self.runs = self.data / 'runs'
        self.run_id = 'run-20300101T000000Z-abcd'
        self.run_dir = self.runs / self.run_id
        self.run_dir.mkdir(parents=True)
        self.devices = ['TST-0001', 'TST-0002', 'TST-0003']
        self.out = self.data / 'sm.jsonl'

    def tearDown(self):
        self.tmp.cleanup()

    def byfile(self, per_file, devices=3):
        return {t: per_file * devices for t in MAIN_TYPES + SIDE_TYPES}

    def build(self, byfile=None, state=None, source=None, devices=None, run_dir=None, run_id=None, out=None, **kw):
        return sm.build(run_dir or self.run_dir, run_id or self.run_id, devices or self.devices, out or self.out,
                        byfile, state, source, **kw)

    def test_complete_run_matches_summary(self):
        expected = {}
        for d in self.devices:
            expected.update(write_device(self.run_dir, d, 3))
        summary = self.build(self.byfile(3), 'finished', 'summary')
        self.assertEqual(summary['summaryCheck']['status'], 'OK')
        self.assertFalse(summary['hasUnexpectedItems'])
        self.assertEqual(summary['totals']['files'], 27)
        self.assertEqual(summary['totals']['lines'], 81)
        self.assertEqual(summary['byDevice'], {d: 27 for d in self.devices})
        self.assertEqual(set(summary['byType']), set(MAIN_TYPES + SIDE_TYPES))
        self.assertTrue(summary['diskBudget']['ok'])
        records = list(sm.read(self.out))
        self.assertEqual(records[0]['record'], 'header')
        self.assertEqual(records[0]['sourcePrefix'], self.run_id + '/')
        self.assertEqual(records[0]['schemaVersion'], sm.SCHEMA)
        files = [r for r in records if isinstance(r, dict) and r['record'] == 'file']
        self.assertEqual([r['device'] for r in files], sorted(r['device'] for r in files))   # grouped by device
        self.assertEqual([r['idx'] for r in files], list(range(27)))
        by_source = entries_by_source(self.out)
        for r in files:
            rel = r['source'][len(self.run_id) + 1:]
            self.assertEqual(by_source[r['source']], expected[rel])
            self.assertEqual(r['type'], sm.classify(r['source'])[1])
            self.assertEqual(r['lines'], len(expected[rel]))
        self.assertEqual(records[-1]['record'], 'summary')
        # entry lines carry only idx/offset/hash: no line content leaves the run folder
        entry_lines = [r for r in records if isinstance(r, list)]
        self.assertEqual(len(entry_lines), 81)
        self.assertTrue(all(len(e) == 4 and e[0] == 'e' and len(e[3]) == 64 for e in entry_lines))

    def test_summary_states(self):
        for d in self.devices:
            write_device(self.run_dir, d, 3)
        s = self.build({**self.byfile(3), 'SIDEA': 10}, 'finished', 'summary')
        self.assertEqual((s['summaryCheck']['status'], s['summaryCheck']['reason']), ('SOURCE_MISMATCH', 'TYPE_COUNT_DIFFERS'))
        self.assertEqual(s['summaryCheck']['diffs'], {'SIDEA': {'summary': 10, 'files': 9}})
        s = self.build(self.byfile(3), 'stopped', 'summary')        # r3: only finished+summary can be OK
        self.assertEqual((s['summaryCheck']['status'], s['summaryCheck']['reason']), ('INCONCLUSIVE', 'RUN_NOT_FINISHED'))
        self.assertEqual(s['summaryCheck']['diagnosticDiffs'], {})
        s = self.build(self.byfile(3), 'failed', 'summary')
        self.assertEqual(s['summaryCheck']['status'], 'INCONCLUSIVE')
        s = self.build(None, 'finished', 'summary')
        self.assertEqual(s['summaryCheck']['status'], 'INCONCLUSIVE')
        renamed = {('SEQ' if k == 'MAIN_A' else k): v for k, v in self.byfile(3).items()}
        s = self.build(renamed, 'finished', 'summary')
        self.assertEqual((s['summaryCheck']['status'], s['summaryCheck']['reason']), ('INCONCLUSIVE', 'TYPE_SET_UNMAPPED'))
        s = self.build({**self.byfile(3), 'EXTRA': 0}, 'finished', 'summary')
        self.assertEqual(s['summaryCheck']['status'], 'OK')

    def test_active_run_is_never_scanned(self):
        write_device(self.run_dir, 'TST-0001', 1)
        for state in ('running', 'posting', 'posting-ambiguous'):
            with self.subTest(state=state), self.assertRaises(ToolError) as ctx:
                self.build(self.byfile(1), state, 'progress', devices=['TST-0001'])
            self.assertEqual(ctx.exception.code, 'RUN_ACTIVE')
        self.assertFalse(self.out.exists())

    def test_zero_line_device_missing_and_unexpected_devices(self):
        write_device(self.run_dir, 'TST-0001', 3)
        write_device(self.run_dir, 'TST-0002', 0)
        write_device(self.run_dir, 'TST-0009', 1)
        s = self.build()
        self.assertEqual(s['zeroLineDevices'], ['TST-0002'])
        self.assertEqual(s['missingDevices'], ['TST-0003'])
        self.assertEqual(s['unexpectedDevices'], ['TST-0009'])
        self.assertTrue(s['hasUnexpectedItems'])
        self.assertEqual(s['totals']['lines'], 27)

    def test_untailed_unknown_and_stray_files_are_flagged(self):
        write_device(self.run_dir, 'TST-0001', 2)
        write_file(self.run_dir / 'TST-0001' / 'notes.txt', [b'x'])
        write_file(self.run_dir / 'TST-0001' / 'SideLogger' / 'SIDEA-X_20300101_00.jsonl', [line(0)])
        write_file(self.run_dir / 'meta.json', [b'{}'])
        s = self.build(devices=['TST-0001'])
        self.assertEqual(s['untailedFiles'], ['TST-0001/notes.txt'])
        self.assertEqual(s['unknownTypeFiles'], [f'{self.run_id}/TST-0001/SideLogger/SIDEA-X_20300101_00.jsonl'])
        self.assertEqual(s['strayFilesInRunDir'], ['meta.json'])
        self.assertTrue(s['hasUnexpectedItems'])
        self.assertEqual(s['byType']['UNKNOWN'], 1)

    def test_other_runs_in_the_root_make_it_inconclusive(self):
        write_device(self.run_dir, 'TST-0001', 2)
        self.assertEqual(self.build(devices=['TST-0001'])['totals']['lines'], 18)
        write_device(self.runs / 'run-other', 'TST-0001', 5)
        with self.assertRaises(ToolError) as ctx:
            self.build(devices=['TST-0001'])
        self.assertEqual(ctx.exception.code, 'RUN_DIR_MISMATCH')
        with self.assertRaises(ToolError) as ctx:
            self.build(run_dir=self.runs / 'run-other', devices=['TST-0001'])
        self.assertEqual(ctx.exception.code, 'RUN_ID_MISMATCH')
        with self.assertRaises(ToolError) as ctx:
            self.build(run_dir=self.runs / 'nope', run_id='nope', devices=['TST-0001'])
        self.assertEqual(ctx.exception.code, 'RUN_DIR_MISSING')

    def test_outputs_must_stay_under_data(self):
        write_device(self.run_dir, 'TST-0001', 1)
        with self.assertRaises(ToolError) as ctx:
            self.build(devices=['TST-0001'], out=Path(self.tmp.name) / 'elsewhere' / 'sm.jsonl')
        self.assertEqual(ctx.exception.code, 'PATH_OUTSIDE_DATA')
        outside = Path(self.tmp.name) / 'runs2' / self.run_id
        write_device(outside, 'TST-0001', 1)
        with self.assertRaises(ToolError) as ctx:
            self.build(run_dir=outside, devices=['TST-0001'])
        self.assertEqual(ctx.exception.code, 'PATH_OUTSIDE_DATA')

    def test_disk_budget_aborts_instead_of_degrading(self):
        write_device(self.run_dir, 'TST-0001', 3)
        tiny = mock.Mock(return_value=mock.Mock(free=10, total=100))
        with mock.patch.object(sm.shutil, 'disk_usage', tiny):
            with self.assertRaises(ToolError) as ctx:
                self.build(devices=['TST-0001'], disk_floor=1024)
        self.assertEqual(ctx.exception.code, 'DISK_BUDGET')
        self.assertFalse(self.out.exists())

    def test_conflicting_content_same_identity_is_detectable(self):
        write_device(self.run_dir, 'TST-0001', 2)
        self.build(devices=['TST-0001'])
        first = entries_by_source(self.out)
        src = 'TST-0001/SideLogger/SIDEA_20300101_00.jsonl'
        p = self.run_dir / src
        data = bytearray(p.read_bytes())
        idx = data.find(b'"i":1')
        data[idx:idx + 5] = b'"i":7'                            # same byte length → same offsets, different content
        p.write_bytes(bytes(data))
        self.build(devices=['TST-0001'])
        second = entries_by_source(self.out)
        key = f'{self.run_id}/{src}'
        self.assertEqual([e[0] for e in first[key]], [e[0] for e in second[key]])
        self.assertNotEqual(first[key][1][1], second[key][1][1])
        self.assertEqual(first[key][0][1], second[key][0][1])


if __name__ == '__main__':
    unittest.main()
