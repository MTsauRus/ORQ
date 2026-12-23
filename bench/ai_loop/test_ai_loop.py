"""CHORE-1114 ai_loop: 합성 보관본 하나로 통계 · 스냅샷 · 판정 · 채점 · 보고서 검증 · 회차 흐름(manual 실행기)을 확인한다. 합성 값만 쓴다.

실행 (프로젝트 루트):  python -X utf8 -m unittest bench/ai_loop/test_ai_loop.py
"""
from __future__ import annotations

import contextlib
import gzip
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import claims  # noqa: E402
import evidence  # noqa: E402
import loop  # noqa: E402
import series as sx  # noqa: E402
import snapshot  # noqa: E402

T0 = 1_800_000_000        # 15의 배수
N = 21                    # 표본 21개 = 300초


def iso(t: float) -> str:
    import datetime as dt
    return dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


def write_archive(root: Path, db_cores: float = 8.0, poll: int = 6000, lag: float = 1000.0) -> Path:
    """가짜 보관본. host 는 fake-s(서버) · fake-d(DB) · fake-g(발생기). 값은 전부 지어낸 것."""
    samples = root / 'samples'
    samples.mkdir(parents=True)
    ts = [T0 + 15 * i for i in range(N)]

    def put(metric: str, rows: list[tuple[dict, list[float]]]) -> None:
        with gzip.open(samples / f'{metric}.jsonl.gz', 'wt', encoding='utf-8') as f:
            for labels, values in rows:
                f.write(json.dumps({'metric': metric, 'labels': labels, 't': ts, 'v': values}) + '\n')

    counter = lambda per_s: [per_s * 15 * i for i in range(N)]  # noqa: E731
    put('node_cpu_seconds_total', [({'host': 'fake-d', 'cpu': str(c), 'mode': m}, counter(db_cores / 4 if m == 'user' else 0.1))
                                   for c in range(4) for m in ('user', 'idle')])
    put('container_cpu_usage_seconds_total', [
        ({'host': 'fake-d', 'id': '/docker/aaa', 'cpu': 'total'}, counter(db_cores)),
        ({'host': 'fake-g', 'id': '/docker/g1', 'cpu': 'total'}, counter(1.0)),
        ({'host': 'fake-g', 'id': '/docker/g2', 'cpu': 'total'}, counter(2.0))])
    put('oht_container_info', [
        ({'host': 'fake-d', 'id': '/docker/aaa', 'compose_service': 'clickhouse', 'compose_project': 'p'}, [1.0] * N),
        ({'host': 'fake-g', 'id': '/docker/g1', 'compose_service': 'agent-0001', 'compose_project': 'p'}, [1.0] * N),
        ({'host': 'fake-g', 'id': '/docker/g2', 'compose_service': 'agent-0101', 'compose_project': 'p'}, [1.0] * N)])
    put('oht_pipeline_max_poll_records', [({'host': 'fake-s', 'role': 'store'}, [float(poll)] * N)])
    put('oht_pipeline_workers', [({'host': 'fake-s', 'role': 'store'}, [12.0] * N)])
    put('kafka_consumergroup_lag', [({'host': 'fake-s', 'partition': str(p)}, [lag] * N) for p in range(2)])
    put('oht_store_batch_rows_sum', [({'host': 'fake-s'}, counter(40_000.0))])
    put('oht_store_batch_rows_count', [({'host': 'fake-s'}, counter(2.0))])
    put('oht_sim_vehicles', [({'host': 'fake-g'}, [100.0] * N)])
    put('up', [({'host': 'fake-s', 'job': 'oht-backend', 'role': 'store', 'device': 'SECRET-DEVICE-0001'}, [1.0] * N),
               ({'host': 'fake-g', 'job': 'fluentbit', 'device': 'SECRET-DEVICE-0002'}, [1.0] * N)])
    names = sorted(p.name[:-len('.jsonl.gz')] for p in samples.iterdir())
    (root / 'series_index.json').write_text(json.dumps({n: {'series': 1, 'samples': N} for n in names}), encoding='utf-8')
    (root / 'runs.json').write_text(json.dumps([{'host': 'fake-g', 'start': iso(T0), 'end': iso(T0 + 300), 'seconds': 300}]), encoding='utf-8')
    (root / 'signals').mkdir()
    (root / 'signals' / 'definitions.json').write_text(json.dumps({'signals': [
        {'id': 'db.parts', 'stage': 'db', 'rule': '주의 ≥300', 'kind': '포화', 'what': 'w', 'risk': 'r', 'action': 'a'}]}), encoding='utf-8')
    (root / 'summary.json').write_text(json.dumps({
        'stages': [{'stage': s, 'title': s, 'worst': '위험' if s == 'db' else '정상', 'first_warn': None,
                    'first_crit': iso(T0 + 60) if s == 'db' else None, 'last': '정상', 'points': {}}
                   for s in ('gen', 'agent', 'lb', 'ingest', 'kafka', 'store', 'db', 'api')],
        'signals': [{'id': 'db.parts', 'stage': 'db', 'title': 'parts', 'worst': '위험', 'first_crit': iso(T0 + 60),
                     'crit_points': 3, 'warn_points': 1, 'min': 1.0, 'max': 700.0, 'last': 5.0},
                    {'id': 'gen.down', 'stage': 'gen', 'title': 'gen', 'worst': '정상', 'first_crit': None,
                     'crit_points': 0, 'warn_points': 0, 'min': 1.0, 'max': 1.0, 'last': 1.0}]}), encoding='utf-8')
    return root


def write_key(path: Path, label: str, stored: float, lag: float, lost: float = 0.0) -> Path:
    rows = [
        {'n': 1, 'id': 'stored', 'group': '빠른가', 'part': 'DB', 'title': '저장 처리량', 'unit': '행/초', 'better': 'up', 'kind': 'gauge',
         'avg': stored, 'max': stored * 1.2, 'coverage': 1.0},
        {'n': 4, 'id': 'reject_pct', 'group': '버티는가', 'part': 'LB', 'title': '거절률', 'unit': '%', 'better': 'down', 'kind': 'gauge',
         'avg': 0.1, 'max': 0.2, 'coverage': 1.0},
        {'n': 6, 'id': 'kafka_lag', 'group': '버티는가', 'part': 'Kafka', 'title': '밀림', 'unit': '건', 'better': 'down', 'kind': 'gauge',
         'avg': lag, 'max': lag * 3, 'coverage': 1.0},
        {'n': 10, 'id': 'lost', 'group': '맞는가', 'part': 'FB', 'title': '유실', 'unit': '건', 'better': 'down', 'kind': 'total', 'total': lost}]
    doc = {'tool': 'key_metrics', 'version': 3, 'label': label, 'note': 'synthetic',
           'window': {'start': iso(T0), 'end': iso(T0 + 300), 'seconds': 300.0, 'step': '15s'},
           'active': {'basis': 'pipeline', 'slots': N, 'seconds': 300, 'from': iso(T0), 'to': iso(T0 + 300)}, 'metrics': rows}
    path.write_text(json.dumps(doc, ensure_ascii=False), encoding='utf-8')
    return path


REPORT = '''# 가짜 실험 2차 — 결과와 다음 실험 제안

**한 줄 결론**: 목표 미달. DB 가 막고 있고, 다음은 poll 을 올린다.

## 1. 현재 문제
DB CPU 12.0코어.
## 2. 이전 실험 대비
저장 처리량 평균 1,500 행/초.
- 지난 제안: 채택됨 · 적중.
## 3. 병목
- **지금의 병목**: DB.
## 4. 다음 실험 제안
**제안: store 의 poll 을 6000 → 15000 으로 바꾼다.**
## 5. 근거 숫자
```json loop-claims
{"round": "2차", "baseline": "1차", "goal": {"met": false, "missing": ["30분 지속 미확인"]}, "resolved": [],
 "bottleneck": {"stage": "db", "where": "fake-d", "summary": "DB CPU 가 찼다", "confidence": "높음"},
 "claims": [
  {"ref": "key/stored/avg", "value": 1500, "for": "verdict"},
  {"ref": "drill/service_cpu/fake-d|clickhouse/max", "value": %(cpu)s, "for": "bottleneck"},
  {"ref": "series", "spec": {"metric": "oht_pipeline_max_poll_records", "by": ["host"]}, "group": "fake-s", "stat": "last", "value": 6000, "for": "bottleneck"}],
 "proposals": [{"id": "A", "title": "poll 키우기", "kind": "설정", "change": "poll 6000 → 15000", "effect": "밀림 최대가 2,000 아래로",
                "expect": [{"metric": "kafka_lag", "field": "max", "op": "<=", "value": 2000}]}]}
```
'''


class SeriesTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.archive = write_archive(Path(self.tmp.name) / 'a')

    def tearDown(self):
        self.tmp.cleanup()

    def test_rate_sum_by_host_and_where(self):
        rows = sx.group_stats(self.archive, {'metric': 'node_cpu_seconds_total', 'rate': True, 'by': ['host'], 'where': {'mode': '!idle|iowait'}})
        self.assertEqual([r['key'] for r in rows], ['fake-d'])
        self.assertAlmostEqual(rows[0]['avg'], 8.0, places=6)      # 4코어 × user 2.0/초
        self.assertEqual(rows[0]['n'], N - 1)                       # rate 는 첫 표본에 값이 없다

    def test_count_and_ratio(self):
        cores = sx.group_stats(self.archive, {'metric': 'node_cpu_seconds_total', 'by': ['host'], 'where': {'mode': 'idle'}, 'combine': 'count'})
        self.assertEqual(cores[0]['max'], 4.0)
        rows = sx.group_stats(self.archive, {'metric': 'oht_store_batch_rows_sum', 'per': 'oht_store_batch_rows_count', 'rate': True, 'by': ['host']})
        self.assertAlmostEqual(rows[0]['avg'], 20_000.0, places=3)

    def test_container_service_join_merges_numbered_services(self):
        rows = sx.group_stats(self.archive, {'metric': 'container_cpu_usage_seconds_total', 'rate': True, 'by': ['host', 'service']})
        got = {r['key']: r['avg'] for r in rows}
        self.assertAlmostEqual(got['fake-g|agent'], 3.0, places=6)  # agent-0001 + agent-0101
        self.assertAlmostEqual(got['fake-d|clickhouse'], 8.0, places=6)

    def test_unsafe_label_is_refused_and_never_printed(self):
        with self.assertRaises(sx.SeriesError):
            sx.group_stats(self.archive, {'metric': 'up', 'by': ['device']})
        summary = sx.label_summary(self.archive, 'up')
        self.assertNotIn('SECRET-DEVICE', json.dumps(summary, ensure_ascii=False))
        self.assertEqual(summary['labels']['host'], ['fake-g', 'fake-s'])

    def test_window_limits_points(self):
        rows = sx.group_stats(self.archive, {'metric': 'oht_pipeline_workers', 'by': ['host']}, window=(T0 + 30, T0 + 60))
        self.assertEqual(rows[0]['n'], 3)

    def test_missing_metric(self):
        with self.assertRaises(sx.SeriesError):
            sx.load_series(self.archive, 'no_such_metric')


class SnapshotJudgeTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        root = Path(self.tmp.name)
        self.a1 = write_archive(root / 'a1', poll=6000)
        self.a2 = write_archive(root / 'a2', poll=15000, db_cores=12.0)

    def tearDown(self):
        self.tmp.cleanup()

    def test_snapshot_and_diff(self):
        s1, s2 = snapshot.build(self.a1), snapshot.build(self.a2)
        self.assertEqual(s1['knobs']['store_max_poll_records']['values'], {'fake-s': 6000.0})
        self.assertEqual(s1['services']['fake-g'], {'agent': 2})
        self.assertEqual(s1['generator']['vehicles'], 100)
        self.assertEqual(s1['hosts']['fake-s']['roles'], ['store'])
        self.assertEqual(snapshot.diff(s1, s2), [{'path': 'knobs.store_max_poll_records.fake-s', 'before': 6000.0, 'after': 15000.0}])

    def test_env_file_drops_secrets(self):
        env = Path(self.tmp.name) / 's.env'
        env.write_text('OHT_DIST_STORE_MAX_POLL_RECORDS=15000\nOHT_DIST_CLICKHOUSE_PASSWORD=hunter2\nPATH=/x\n# c\n', encoding='utf-8')
        self.assertEqual(snapshot.read_env(env), {'OHT_DIST_STORE_MAX_POLL_RECORDS': '15000'})

    def test_judge_directions_and_guardrails(self):
        self.assertEqual(evidence.judge_value(110, 100, 'up')['verdict'], '개선')
        self.assertEqual(evidence.judge_value(110, 100, 'down')['verdict'], '악화')
        self.assertEqual(evidence.judge_value(103, 100, 'up')['verdict'], '동일')
        self.assertEqual(evidence.judge_value(0, 0, 'down')['verdict'], '동일')
        self.assertEqual(evidence.judge_value(5, 0, 'down')['verdict'], '악화')
        self.assertEqual(evidence.judge_value(None, 1, 'up')['verdict'], '판정 불가')
        key = {'lost': {'kind': 'total', 'better': 'down', 'total': 3.0}, 'reject_pct': {'kind': 'gauge', 'better': 'down', 'avg': 2.0, 'max': 3.0}}
        states = {g['id']: g['state'] for g in evidence.judge(key, None)['guardrails']}
        self.assertEqual(states, {'lost': '위반', 'reject_pct': '주의'})

    def test_grade_previous_proposals(self):
        prev = {'proposals': [{'id': 'A', 'title': 't', 'expect': [{'metric': 'kafka_lag', 'field': 'max', 'op': '<=', 'value': 2000},
                                                                   {'metric': 'stored', 'field': 'avg', 'op': '>=', 'value': 9999}]}]}
        key = {'kafka_lag': {'max': 1500.0}, 'stored': {'avg': 1500.0}}
        self.assertEqual(evidence.grade(prev, key)[0]['result'], '부분 적중')


class FlowTest(unittest.TestCase):
    """start → collect → prepare → (사람/에이전트가 report.md) → check → publish, 그리고 다음 회차의 자기 채점."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self._data, loop.DATA = loop.DATA, self.root / 'data' / 'ai-loop'
        self.exp = self.root / 'exp'
        self.exp.mkdir()

    def tearDown(self):
        loop.DATA = self._data
        self.tmp.cleanup()

    def run_cmd(self, *argv: str) -> tuple[int, str]:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            code = loop.main(list(argv))
        return code, buf.getvalue()

    def collect(self, rid: str, started: str, **archive_kw) -> Path:
        plan = self.exp / f'{rid}-계획.md'
        plan.write_text('자유 형식 계획', encoding='utf-8')
        archive = write_archive(self.root / f'arch-{rid}', **archive_kw)
        key = write_key(self.root / f'key-{rid}.json', rid, stored=1000.0 if rid == '1차' else 1500.0, lag=5000.0 if rid == '1차' else 500.0)
        self.assertEqual(self.run_cmd('start', '--plan', str(plan), '--started-at', started)[0], 0)
        self.assertEqual(self.run_cmd('collect', '--archive', str(archive), '--key-metrics', str(key))[0], 0)
        return loop.DATA / 'exp' / rid

    def test_full_loop_two_rounds(self):
        r1 = self.collect('1차', '2026-01-01T00:00:00Z')
        code, out = self.run_cmd('run', '--runner', 'manual')
        self.assertEqual(code, 2, out)                              # report.md 가 아직 없다 → 에이전트에게 넘김
        self.assertIn('이번 회차 안내', (r1 / 'briefing.md').read_text(encoding='utf-8'))
        ev1 = json.loads((r1 / 'evidence.json').read_text(encoding='utf-8'))
        self.assertIsNone(ev1['baseline'])
        self.assertEqual(ev1['stage_order'][0]['stage'], 'db')
        self.assertIn('db.parts', ev1['signals'])
        self.assertEqual(ev1['signals_normal'], ['gen.down'])

        report1 = REPORT.replace('"round": "2차", "baseline": "1차"', '"round": "1차", "baseline": null').replace('1,500', '1,000') \
            .replace('"value": 1500', '"value": 1000') % {'cpu': '8.0'}
        (r1 / 'report.md').write_text(report1.replace('12.0코어', '8.0코어'), encoding='utf-8')
        code, out = self.run_cmd('run', '--runner', 'manual')
        self.assertEqual(code, 0, out)
        self.assertIn('목표: 미달 — 30분 지속 미확인', out)
        published = (self.exp / '1차-결과-및-제안.md').read_text(encoding='utf-8')
        self.assertIn('검증 요약 (코드가 작성)', published)
        self.assertIn('1차-근거.json', published)
        self.assertNotIn('loop-claims', published)                  # 사람이 읽는 문서에는 근거 블록이 없다
        side = json.loads((self.exp / '1차-근거.json').read_text(encoding='utf-8'))
        self.assertEqual(len(side['checked']), 3)
        self.assertTrue(all(c['ok'] for c in side['checked']))
        self.assertIn('최종 목표', (r1 / 'briefing.md').read_text(encoding='utf-8'))   # 목표가 안내에 실린다
        self.assertFalse((loop.DATA / 'current.json').exists())     # 게시하면 회차가 닫힌다

        r2 = self.collect('2차', '2026-01-02T00:00:00Z', poll=15000, db_cores=12.0)
        self.assertEqual(self.run_cmd('prepare')[0], 0)
        ev2 = json.loads((r2 / 'evidence.json').read_text(encoding='utf-8'))
        self.assertEqual(ev2['baseline']['id'], '1차')
        self.assertEqual(ev2['verdict']['metrics']['stored']['verdict'], '개선')
        self.assertEqual(ev2['verdict']['metrics']['kafka_lag']['verdict'], '개선')
        self.assertEqual(ev2['snapshot_diff'][0]['after'], 15000.0)
        self.assertEqual(ev2['prev']['grades'][0]['result'], '적중')   # 1차 제안의 예상(밀림 최대 ≤ 2000)이 2차에서 1500

        # 틀린 숫자는 반려되고 게시되지 않는다
        report2 = REPORT.replace('"stat": "last", "value": 6000', '"stat": "last", "value": 15000')   # 2차는 poll 15000 으로 띄웠다
        (r2 / 'report.md').write_text(report2 % {'cpu': '9.9'}, encoding='utf-8')
        code, out = self.run_cmd('check')
        self.assertEqual(code, 1)
        self.assertIn('값이 실제와 다르다', out)
        self.assertEqual(self.run_cmd('publish')[0], 1)
        self.assertFalse((self.exp / '2차-결과-및-제안.md').exists())
        (r2 / 'report.md').write_text(report2 % {'cpu': '12.0'}, encoding='utf-8')
        self.assertEqual(self.run_cmd('check')[0], 0)
        self.assertEqual(self.run_cmd('publish')[0], 0)
        code, out = self.run_cmd('status')
        self.assertIn('published', out)

    def test_series_tool_prints_citable_spec(self):
        r1 = self.collect('1차', '2026-01-01T00:00:00Z')
        code, out = self.run_cmd('series', '--round-dir', str(r1), '--metric', 'kafka_consumergroup_lag', '--by', 'host')
        doc = json.loads(out)
        self.assertEqual(code, 0)
        self.assertEqual(doc['rows'][0]['max'], 2000.0)             # 파티션 2개 합
        self.assertEqual(doc['cite']['spec'], {'metric': 'kafka_consumergroup_lag', 'by': ['host']})
        code, out = self.run_cmd('series', '--round-dir', str(r1), '--metric', 'up', '--by', 'device')
        self.assertEqual(code, 1)
        self.assertNotIn('SECRET-DEVICE', out)

    def test_after_run_without_open_round_is_noop(self):
        code, out = self.run_cmd('after-run', '--run', 'nope.json')
        self.assertEqual(code, 0)
        self.assertIn('열린 회차가 없어', out)


class ClaimsTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        root = Path(self.tmp.name)
        self.archive = write_archive(root / 'a', db_cores=12.0)
        key = write_key(root / 'k.json', '2차', stored=1500.0, lag=500.0)
        self.ev = evidence.build({'id': '2차', 'archive': self.archive, 'key_metrics': key, 'snapshot': snapshot.build(self.archive)}, None)
        self.kw = {'archives': {'cur': self.archive}, 'windows': {'cur': (T0, T0 + 300)}}

    def tearDown(self):
        self.tmp.cleanup()

    def test_close_respects_written_precision(self):
        self.assertTrue(claims.close(13.3, 13.2764))
        self.assertTrue(claims.close(0.35, 0.346))
        self.assertTrue(claims.close(14_300_000, 14_297_461))       # 1% 안
        self.assertFalse(claims.close(13.9, 13.2764))
        self.assertFalse(claims.close(100, 250))

    def test_good_report_passes(self):
        result = claims.check(REPORT % {'cpu': '12.0'}, self.ev, **self.kw)
        self.assertEqual(result['errors'], [])
        self.assertTrue(result['ok'])
        self.assertEqual(result['warnings'], [])

    def test_wrong_number_missing_section_and_single_source(self):
        bad = (REPORT % {'cpu': '12.0'}).replace('## 3. 병목', '## 3. 결론').replace('"value": 6000, "for": "bottleneck"', '"value": 6000, "for": "other"')
        result = claims.check(bad, self.ev, **self.kw)
        text = ' / '.join(result['errors'])
        self.assertIn("'병목'", text)
        self.assertIn('서로 다른 출처 2개', text)
        result = claims.check((REPORT % {'cpu': '12.0'}).replace('"value": 1500, "for"', '"value": 1700, "for"'), self.ev, **self.kw)
        self.assertIn('값이 실제와 다르다', ' / '.join(result['errors']))

    def test_unknown_ref_stage_and_proposal_shape(self):
        bad = (REPORT % {'cpu': '12.0'}).replace('key/stored/avg', 'key/nope/avg').replace('"stage": "db"', '"stage": "wifi"') \
            .replace('"metric": "kafka_lag", "field": "max"', '"metric": "kafka_lag", "field": "total"')
        text = ' / '.join(claims.check(bad, self.ev, **self.kw)['errors'])
        self.assertIn('증거 묶음에 없는 경로', text)
        self.assertIn('bottleneck.stage', text)
        self.assertIn('field 는', text)

    def test_no_block_and_unverified_numbers(self):
        self.assertIn('loop-claims 블록이 없다', ' '.join(claims.check('# x\n', self.ev, **self.kw)['errors']))
        loose = (REPORT % {'cpu': '12.0'}).replace('DB CPU 12.0코어.', 'DB CPU 12.0코어, 병합 987,654 행/초.')
        result = claims.check(loose, self.ev, **self.kw)
        self.assertTrue(result['ok'])
        self.assertIn('987,654', result['warnings'][0])

    def test_readable_shape_is_enforced(self):
        good = REPORT % {'cpu': '12.0'}
        filler = '\n'.join(f'군더더기 {i}' for i in range(80))
        long_report = good.replace('DB CPU 12.0코어.', 'DB CPU 12.0코어.\n' + filler)
        self.assertIn('본문이 너무 길다', ' / '.join(claims.check(long_report, self.ev, **self.kw)['errors']))
        self.assertIn('한 줄 결론', ' / '.join(claims.check(good.replace('**한 줄 결론**', '결론'), self.ev, **self.kw)['errors']))
        no_goal = good.replace('"goal": {"met": false, "missing": ["30분 지속 미확인"]}, ', '')
        self.assertIn('goal.met', ' / '.join(claims.check(no_goal, self.ev, **self.kw)['errors']))
        no_effect = good.replace('"effect": "밀림 최대가 2,000 아래로",', '')
        self.assertIn('effect', ' / '.join(claims.check(no_effect, self.ev, **self.kw)['errors']))
        extra = '{"id": "X", "title": "t", "change": "c", "effect": "e", "expect": [{"metric": "stored", "field": "avg", "op": ">=", "value": 1}]}, '
        three = good.replace('"proposals": [', '"proposals": [' + extra + extra.replace('"X"', '"Y"'))
        self.assertIn('제안은 1개', ' / '.join(claims.check(three, self.ev, **self.kw)['errors']))
        body, tail = claims.split_report(good)
        self.assertIn('다음 실험 제안', body)
        self.assertNotIn('loop-claims', body)
        self.assertIn('loop-claims', tail)


if __name__ == '__main__':
    unittest.main()
