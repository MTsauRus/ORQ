"""QA-916 key_metrics: 구간 · 활동 칸 · 질의 모양 · 표 · 요약 파일을 가짜 Prometheus 응답으로 확인한다. 합성 값만 쓴다."""
from __future__ import annotations

import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import key_metrics as km  # noqa: E402

T0 = 1_800_000_000.0          # 15의 배수
BUSY = (T0 + 60, T0 + 300)    # 합성 활동 구간(양 끝 포함)


class FakeProm:
    """query_range: 활동 구간엔 저장 1,000 · 수신 900, 밖엔 저장 바닥 50 · 수신 0. 그 밖의 지표는 활동 구간에서 t 에 따라
    10 → 20(밖에선 99 — 평균 · 상한에 들어가면 안 되는 값). instant(유실 합계)는 3."""

    def __init__(self, empty=(), multi=(), idle=False):
        self.ranges, self.instants = [], []
        self.empty, self.multi, self.idle = empty, multi, idle

    def query_range(self, expr, start, end, step):
        self.ranges.append((expr, start, end, step))
        if any(s in expr for s in self.empty):
            return []
        values = []
        t = start
        while t <= end:
            busy = BUSY[0] <= t <= BUSY[1] and not self.idle
            if 'InsertedRows' in expr and 'clamp_min' not in expr:
                v = 1000 if busy else 50
            elif 'kafka_topic_partition_current_offset' in expr:
                v = 900 if busy else 0
            else:
                v = (10 + 10 * (t - BUSY[0]) / (BUSY[1] - BUSY[0])) if busy else 99
            values.append([t, str(v)])
            t += step
        series = [{'metric': {}, 'values': values}]
        return series * (2 if any(s in expr for s in self.multi) else 1)

    def _post(self, path, params):
        self.instants.append((params['query'], float(params['time'])))
        return {'result': [{'metric': {}, 'value': [params['time'], '3']}]}


def record(label, scale, active_seconds=255):
    rows, _ = km.measure(FakeProm(), (T0, T0 + 600), (T0, T0 + 600), 'host=~".*"')
    for r in rows:
        for k in ('avg', 'max', 'total'):
            if r.get(k) is not None:
                r[k] *= scale
    w = {'start': f'2026-11-0{scale}T00:00:00Z', 'end': f'2026-11-0{scale}T00:10:00Z', 'seconds': 600}
    return {'tool': 'key_metrics', 'label': label, 'note': 'n|x', 'host': '.*', 'run': {'vehicles': 1000 * scale},
            'window': w, 'active': {'basis': 'pipeline', 'seconds': active_seconds}, 'metrics': rows}


class WindowTest(unittest.TestCase):
    def test_run_json_windows(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / 'x-run.json'
            p.write_text(json.dumps({'namespace': 'rt10-x', 'request': {'vehicles': 10},
                                     'phases': {'generatorPostedAt': '2026-11-03T04:39:26Z', 'generatorEndedAt': '2026-11-03T04:40:36Z'},
                                     'measurement': {'from': '2026-11-03T04:39:26Z', 'to': '2026-11-03T04:45:36Z'}}),
                         encoding='utf-8')
            full, gen, info = km.window_from_run(p)
        self.assertEqual(full[1] - full[0], 370, '전체 = 소진 마감까지')
        self.assertEqual(gen[1] - gen[0], 70, '발생 구간(서버 지표가 없을 때의 대체 칸)')
        self.assertEqual(info['vehicles'], 10)

    def test_warmup_and_minimum(self):
        a = km.build_parser().parse_args(['record', '--label', 'x', '--start', '2026-11-03T04:00:00Z',
                                          '--end', '2026-11-03T04:10:00Z', '--skip-warmup', '2m'])
        full, gen, _ = km.resolve_window(a)
        self.assertEqual(full[1] - full[0], 480)
        self.assertEqual(gen, full)
        a = km.build_parser().parse_args(['record', '--label', 'x', '--start', '2026-11-03T04:00:00Z',
                                          '--end', '2026-11-03T04:00:30Z'])
        with self.assertRaises(SystemExit):
            km.resolve_window(a)


class MeasureTest(unittest.TestCase):
    def test_average_and_max_only_over_active_slots(self):
        fake = FakeProm()
        rows, info = km.measure(fake, (T0 + 7, T0 + 600), (T0, T0 + 30), 'host=~".*"')
        by = {r['id']: r for r in rows}
        self.assertEqual(info['basis'], 'pipeline')
        self.assertEqual(info['slots'], 17, '60s~300s 의 15초 칸 17개(양 끝 포함)')
        self.assertEqual((by['stored']['avg'], by['stored']['max']), (1000.0, 1000.0), '바닥 50 인 놀던 칸은 빠진다')
        self.assertEqual(by['ingest_p95']['avg'], 15.0)
        self.assertEqual(by['ingest_p95']['max'], 20.0, '활동 칸 밖의 99 는 상한에 들어가지 않는다')
        self.assertEqual(by['ingest_p95']['coverage'], 1.0)
        self.assertEqual(by['lost']['total'], 3.0)
        self.assertTrue(all(start % 15 == 0 for _, start, _, _ in fake.ranges), '격자를 15초에 맞춘다')
        self.assertEqual(fake.instants[0][1], T0 + 600, '유실 합계는 전체 구간 끝 시각')
        self.assertIn('[593s])', fake.instants[0][0])
        self.assertFalse(any('$__' in q for q, *_ in fake.ranges + fake.instants), 'Grafana 변수가 남으면 안 된다')

    def test_generator_window_when_no_server_metrics(self):
        rows, info = km.measure(FakeProm(empty=('InsertedRows', 'kafka_topic')), (T0, T0 + 600), (T0, T0 + 90), 'host=~".*"')
        self.assertEqual(info['basis'], 'generator')
        self.assertEqual(info['slots'], 7)
        self.assertIsNone({r['id']: r for r in rows}['stored']['avg'])

    def test_missing_and_multi_series(self):
        rows, _ = km.measure(FakeProm(empty=('container_cpu',), multi=('kafka_consumergroup_lag_sum',)),
                             (T0, T0 + 600), (T0, T0 + 600), 'host=~".*"')
        by = {r['id']: r for r in rows}
        self.assertIsNone(by['app_cpu']['avg'])
        self.assertIsNone(by['rows_per_core']['max'])
        self.assertEqual(by['app_cpu']['coverage'], 0.0)
        self.assertIn('error', by['kafka_lag'])


class TableTest(unittest.TestCase):
    def test_record_table(self):
        text = km.record_table(record('spring', 1))
        self.assertIn('| 1 | 빠른가 | 저장(DB) | 저장 처리량 ↑ | 행/초 | 1,000 | 1,000 | 100% |', text)
        self.assertIn('3.0 (합계)', text)
        self.assertIn('활동 255초', text)

    def test_compare_ratio(self):
        text = km.compare_table([record('spring', 1), record('rust', 2)])
        self.assertIn('spring 평균 / 상한 | rust 평균 / 상한', text)
        self.assertIn('2,000 (×2.00) / 2,000 (×2.00)', text)

    def test_summary_files(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            for doc in (record('rust', 2), record('spring', 1)):
                (root / f"{doc['label']}.json").write_text(json.dumps(doc, ensure_ascii=False), encoding='utf-8')
            (root / 'other.json').write_text('{"tool": "x"}', encoding='utf-8')
            written = km.write_summary(root, log=lambda *_: None)
            md = (root / '요약.md').read_text(encoding='utf-8')
            csv_text = (root / '요약.csv').read_text(encoding='utf-8-sig')
        self.assertIn(root / '요약.csv', written)
        self.assertLess(md.index('## rust'), md.index('## spring'), '최근 실험이 위')
        self.assertIn('| 1 | 저장 처리량 ↑ | 행/초 | 2,000 | 2,000 |', md)
        self.assertIn('n/x', md, '메모의 | 는 표를 깨지 않게 바꾼다')
        lines = csv_text.splitlines()
        self.assertEqual(len(lines), 3)
        self.assertIn('1. 저장 처리량 (행/초) 평균', lines[0])
        self.assertIn('10. 유실 확정 (레코드) (건) 합계', lines[0])
        self.assertTrue(lines[1].startswith('spring,'), '파일 안은 시간 순')

    def test_fmt_units(self):
        self.assertEqual(km.fmt(512 * 1024 * 1024, 'MiB'), '512')
        self.assertEqual(km.fmt(0.01234, '초'), '0.012')
        self.assertEqual(km.fmt(43028.4, '행/초'), '43,028')
        self.assertEqual(km.fmt(None, '건'), '—')


if __name__ == '__main__':
    unittest.main()
