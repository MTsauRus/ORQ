"""OPS-806 · 대시보드 생성기 검사(합성 · Docker 불필요).

    python -m unittest discover -s infra/observability/grafana/dashgen
"""
from __future__ import annotations

import json
import re
import unittest

import boards
import build
from signals import SIGNALS, STAGES, KNOWN_METRICS, H_ANY

DASHBOARDS = boards.all_boards()
DATA_PANELS = {'stat', 'timeseries', 'bargauge', 'table'}
METRIC_RE = re.compile(r'(?<![A-Za-z0-9_:"])([A-Za-z_:][A-Za-z0-9_:]*)\{')
LABEL_REPLACE_RE = re.compile(r'label_replace\(.*?,\s*"([^"]+)",\s*"([^"]*)",\s*"",\s*""\)')


def panels():
    for d in DASHBOARDS.values():
        for p in d['panels']:
            yield d, p


class StructureTest(unittest.TestCase):
    def test_uids_and_files(self):
        uids = [d['uid'] for d in DASHBOARDS.values()]
        self.assertEqual(len(uids), len(set(uids)))
        self.assertEqual(set(uids), set(boards.BOARDS))
        self.assertEqual(len(DASHBOARDS), 8)

    def test_serializable_and_classic(self):
        for d in DASHBOARDS.values():
            json.loads(build.render(d))
            self.assertEqual(d['schemaVersion'], 39)
            self.assertFalse(d['editable'])

    def test_panel_ids_unique_and_grid_inside(self):
        for d in DASHBOARDS.values():
            ids = [p['id'] for p in d['panels']]
            self.assertEqual(len(ids), len(set(ids)), d['uid'])
            cells = set()
            for p in d['panels']:
                gp = p['gridPos']
                self.assertLessEqual(gp['x'] + gp['w'], 24, (d['uid'], p['title']))
                for x in range(gp['x'], gp['x'] + gp['w']):
                    for y in range(gp['y'], gp['y'] + gp['h']):
                        self.assertNotIn((x, y), cells, f'겹침 {d["uid"]} {p["title"]}')
                        cells.add((x, y))

    def test_every_data_panel_readable(self):
        for d, p in panels():
            if p['type'] not in DATA_PANELS:
                continue
            named = p.get('title') or all(t.get('legendFormat') not in ('', '__auto') for t in p['targets'])
            self.assertTrue(named, f"이름이 안 보임: {d['uid']} {p.get('description', '')[:30]}")
            self.assertGreaterEqual(len(p.get('description', '')), 15, f'설명 없음: {d["uid"]} {p["title"]}')
            for t in p['targets']:
                self.assertEqual(t['datasource']['uid'], 'oht-prometheus')
            if p['type'] in ('stat', 'timeseries', 'bargauge'):
                self.assertIn('unit', p['fieldConfig']['defaults'], f'단위 없음: {p["title"]}')

    def test_reviewed_boards_have_hover_guides(self):
        # 검토를 마친 장은 패널마다 무엇 · 읽는 법이 있어야 한다(패널 정보 아이콘에 뜬다).
        for d in (DASHBOARDS['02-agent.json'], DASHBOARDS['03-entry.json'], DASHBOARDS['04-queue-store.json'],
                  DASHBOARDS['05-clickhouse.json'], DASHBOARDS['06-resources.json']):
            for p in d['panels']:
                if p['type'] not in DATA_PANELS:
                    continue
                name = boards.panel_name(p)
                self.assertIn('**무엇**', p['description'], f"{d['uid']} {name}")
                self.assertIn('**읽는 법**', p['description'], f"{d['uid']} {name}")

    def test_lb_panels_split_front_and_upstream(self):
        lb = json.dumps(DASHBOARDS['03-entry.json'], ensure_ascii=False)
        for metric in ('oht_lb_http_client_seconds_sum', 'oht_lb_http_upstream_seconds_sum', 'nginx_connections_active',
                       'oht_lb_http_request_bytes_sum'):
            self.assertIn(metric, lb)

    def test_entry_explains_ingest_slowness_and_duplicates(self):
        # 2026-11-11: ingest 가 Rust 로 바뀌어 JVM · Tomcat · Kafka 프로듀서 지표가 없다(빈 패널이 되므로 03 에 두지 않는다).
        entry = json.dumps(DASHBOARDS['03-entry.json'], ensure_ascii=False)
        for metric in ('oht_ingest_busy_total', 'oht_ingest_inflight_limit_bytes', 'oht_ingest_requests_total',
                       'fluentbit_output_proc_records_total', 'oht_query_rejected_total', 'oht_sse_rejected_total'):
            self.assertIn(metric, entry)
        for gone in ('jvm_', 'tomcat_', 'kafka_producer_'):
            self.assertNotIn(gone, entry)

    def test_queue_store_explains_store_ceiling(self):
        # 저장이 워커 한계로 막히면 04 에서 보여야 한다.
        qs = json.dumps(DASHBOARDS['04-queue-store.json'], ensure_ascii=False)
        for metric in ('kafka_consumer_poll_idle_ratio_avg', 'oht_pipeline_stage_seconds_sum', 'oht_pipeline_workers',
                       'oht_pipeline_max_poll_records', 'ClickHouseProfileEvents_InsertQueryTimeMicroseconds', 'system_cpu_count'):
            self.assertIn(metric, qs)
        for p in DASHBOARDS['04-queue-store.json']['panels']:
            exprs = ' '.join(t['expr'] for t in p.get('targets', []))
            if 'rebalance_total' in exprs:
                self.assertNotIn('commit_latency', exprs, p['title'])

    def test_db_and_resources_cover_basic_health(self):
        # 사용률 · 포화 · 오류 · 재시작을 05 · 06 에서 본다.
        ch = json.dumps(DASHBOARDS['05-clickhouse.json'], ensure_ascii=False)
        for metric in ('ClickHouseAsyncMetrics_OSUserTimeNormalized', 'ClickHouseMetrics_BackgroundMergesAndMutationsPoolSize',
                       'ClickHouseProfileEvents_SelectedRows', 'ClickHouseAsyncMetrics_TotalBytesOfMergeTreeTables',
                       'ClickHouseAsyncMetrics_Uptime', 'ClickHouseProfileEvents_WriteBufferFromFileDescriptorWriteBytes'):
            self.assertIn(metric, ch)
        res = json.dumps(DASHBOARDS['06-resources.json'], ensure_ascii=False)
        # 2026-11-11: 06 정리 — PSI · 네트워크 오류 · 파일 핸들 · JVM 은 뺐다(Rust 표준, Docker Desktop 에서 늘 0).
        for metric in ('node_disk_io_time_seconds_total', 'container_start_time_seconds', 'logback_events_total',
                       'process_uptime_seconds', 'process_cpu_usage'):
            self.assertIn(metric, res)
        self.assertNotIn('jvm_', res)
        for d in (DASHBOARDS['05-clickhouse.json'], DASHBOARDS['06-resources.json']):
            for p in d['panels']:
                exprs = ' '.join(t['expr'] for t in p.get('targets', []))
                if 'jvm_threads_live_threads' in exprs:
                    self.assertNotIn('process_cpu_usage', exprs, p['title'])
                if 'InsertedRows' in exprs:
                    self.assertNotIn('InsertedBytes', exprs, p['title'])

    def test_db_memory_uses_container_limit_when_set(self):
        self.assertIn('CGroupMemoryTotal', next(s for s in SIGNALS if s.id == 'db.memory').expr)

    def test_kafka_rates_and_times_not_on_one_axis(self):
        # 레코드/초와 ms 를 한 축에 그리면 처리량에 눌려 대기 변화가 안 보인다.
        for p in DASHBOARDS['03-entry.json']['panels']:
            exprs = ' '.join(t['expr'] for t in p.get('targets', []))
            if 'kafka_producer_record_send_total' in exprs:
                self.assertNotIn('queue_time', exprs, p['title'])
                self.assertNotIn('request_latency', exprs, p['title'])

    def test_state_instant_and_trend_rate_interval(self):
        """현재 상태 패널은 instant. 추세 그래프의 rate 는 $__rate_interval(고정 창 rate 금지, 검토 R16)."""
        for d, p in panels():
            for t in p.get('targets', []):
                if p['type'] in ('stat', 'table', 'bargauge'):
                    self.assertTrue(t['instant'], f'현재 상태는 instant: {p["title"]}')
                if p['type'] == 'timeseries':
                    self.assertFalse(re.search(r'(?<![a-z_])rate\([^\[]*\[\d+[smh]\]', t['expr']),
                                     f'추세 rate 는 $__rate_interval: {d["uid"]} {p["title"]}')

    def test_links_and_nav(self):
        ov = DASHBOARDS['01-overview.json']
        tiles = [p for p in ov['panels'] if p['type'] == 'stat' and p.get('links')]
        self.assertEqual(len(tiles), len(STAGES))
        for p in tiles:
            self.assertTrue(p['links'][0]['url'].startswith('/d/oht-'))
            self.assertIn('${host:queryparam}', p['links'][0]['url'])
        for d in DASHBOARDS.values():
            self.assertEqual(len(d["links"]), len(boards.BOARDS) + 1)
            self.assertEqual(d["links"][-1]["url"], "/public/oht-pipeline/index.html")

    def test_overview_first_screen(self):
        """1366×768 첫 화면(약 21칸)에 신호등 · 지금 문제 · 처리량 · 대기열이 들어간다."""
        ov = DASHBOARDS['01-overview.json']
        cut = next(p['gridPos']['y'] for p in ov['panels'] if p['type'] == 'row')
        above = [(p['title'] or (p['targets'][0]['legendFormat'] if p.get('targets') else ''))
                 for p in ov['panels'] if p['gridPos']['y'] < cut]
        for must in ('지금 문제', '관측 범위', '처리량 (줄/초)'):
            self.assertIn(must, above)
        self.assertLessEqual(cut, 22)

    def test_state_tiles_use_mappings_and_background(self):
        ov = DASHBOARDS['01-overview.json']
        for p in ov['panels']:
            if p['type'] == 'stat' and p.get('links'):
                self.assertEqual(p['options']['colorMode'], 'background')
                opts = p['fieldConfig']['defaults']['mappings'][0]['options']
                self.assertEqual({opts[k]['text'] for k in opts}, {'정상', '주의', '위험', '미배치'})
                self.assertEqual(p['options']['textMode'], 'value_and_name')
                self.assertEqual(p['fieldConfig']['defaults']['thresholds']['steps'][0]['color'], '#6e7079')
                self.assertEqual(p['fieldConfig']['defaults']['noValue'], '미배치')


class SignalTest(unittest.TestCase):
    def test_ids_unique_and_every_stage_has_signals(self):
        ids = [s.id for s in SIGNALS]
        self.assertEqual(len(ids), len(set(ids)))
        for st in STAGES:
            self.assertTrue(st.signals, st.id)

    def test_thresholds_direction(self):
        for s in SIGNALS:
            self.assertTrue(s.warn is not None or s.crit is not None, s.id)
            if s.warn is not None and s.crit is not None:
                if s.direction == 'up':
                    self.assertLessEqual(s.warn, s.crit, s.id)
                else:
                    self.assertGreaterEqual(s.warn, s.crit, s.id)

    def test_zero_warn_is_strict(self):
        """주의 기준 0 은 '> 0' 이어야 한다('>= 0' 이면 항상 노랑). 실제 화면 검증에서 잡은 결함(2026-10-28)."""
        for s in SIGNALS:
            if s.direction == 'up' and s.warn == 0:
                self.assertTrue(s.strict, s.id)

    def test_titles_safe_for_label_replace(self):
        for s in SIGNALS:
            for text in (s.title, s.rule_text(), s.kind):
                self.assertNotIn('$', text, s.id)
                self.assertNotIn('"', text, s.id)

    def test_descriptions_have_four_parts(self):
        for s in SIGNALS:
            d = s.description()
            for part in ('**무엇**', '**정상**', '**주의·위험**', '**먼저 볼 곳**'):
                self.assertIn(part, d, s.id)
            self.assertTrue(s.what and s.normal and s.risk and s.action, s.id)

    def test_ingest_busy_red_only_when_sustained(self):
        # 5분 창 비율은 짧은 몰림도 5분간 남으므로 주의까지만, 위험은 3분 지속 신호가 맡는다.
        by_id = {s.id: s for s in SIGNALS}
        self.assertIsNone(by_id['ingest.busy'].crit)
        self.assertIn('min_over_time', by_id['ingest.busysustained'].expr)
        self.assertEqual(by_id['ingest.busysustained'].crit, 5)

    def test_ingest_latency_counts_accepted_only(self):
        # 바로 돌려보낸 503 이 섞이면 p95 가 낮게 나온다.
        self.assertIn('status="200"', next(s for s in SIGNALS if s.id == 'ingest.p95').expr)

    def test_query_latency_includes_post_search(self):
        # 검색은 POST 다. GET 만 세면 주력 검색이 빠진다(조회 부하를 같이 돌려 확인).
        expr = next(s for s in SIGNALS if s.id == 'api.p95').expr
        # 2026-11-11: 조회는 /api/v1/* 전부(프론트 장비 목록 · 요약 포함). 수집 POST /api/v1/logs 와 스트림만 뺀다.
        self.assertIn('uri=~"/api/v1/.+",uri!="/api/v1/logs"', expr)
        self.assertIn('uri="/api/v1/logs",method="GET"', expr)

    def test_preflight_probe_not_counted_as_dropped(self):
        # 발생기 연결 확인의 빈 요청이 유실 위험을 띄우지 않는다. LB 는 route=probe, ingest 는 empty_body 로 빠진다.
        by_id = {s.id: s for s in SIGNALS}
        self.assertIn('route="ingest"', by_id['lb.4xx'].expr)
        self.assertIn('rejected_4..', by_id['ingest.rej4xx'].expr)

    def test_loss_kind_is_narrow(self):
        """유실 확정은 Fluent Bit 포기 · 폐기 · Kafka 보존 삭제뿐(검토 R06)."""
        self.assertEqual({s.id for s in SIGNALS if s.kind == '유실 확정'}, {'agent.lost', 'agent.dropped', 'kafka.retention'})

    def test_state_expr_shape(self):
        s = next(x for x in SIGNALS if x.id == 'ingest.satreq')
        self.assertIn('>= bool 70', s.state(H_ANY))
        self.assertIn('>= bool 90', s.state(H_ANY))
        d = next(x for x in SIGNALS if x.id == 'db.disk')
        self.assertIn('<= bool 15', d.state(H_ANY))


class QueryTest(unittest.TestCase):
    def test_metric_names_known(self):
        unknown = set()
        for _, e in build.all_exprs(DASHBOARDS):
            for m in METRIC_RE.findall(e):
                if m not in KNOWN_METRICS and not m.startswith('ops806'):
                    unknown.add(m)
        self.assertEqual(unknown, set(), f'알 수 없는 지표(오타?): {sorted(unknown)}')

    def test_no_placeholder_left_and_parens_balanced(self):
        for name, e in build.all_exprs(DASHBOARDS):
            self.assertNotRegex(e, r'\{H[,}]|\{\{H', name)
            self.assertEqual(e.count('('), e.count(')'), name)
            self.assertEqual(e.count('{'), e.count('}'), name)

    def test_label_replace_names_valid(self):
        for _, e in build.all_exprs(DASHBOARDS):
            for label, _ in LABEL_REPLACE_RE.findall(e):
                self.assertRegex(label, r'^[a-zA-Z_][a-zA-Z0-9_]*$')

    def test_all_queries_filter_host(self):
        for d, p in panels():
            for t in p.get('targets', []):
                if 'time()' in t['expr'] and 'up{' not in t['expr']:
                    continue
                self.assertIn('host=~"$host"', t['expr'], f'{d["uid"]} {p["title"]}')


class GeneratedFilesTest(unittest.TestCase):
    def test_committed_files_match_generator(self):
        self.assertEqual(build.main(['--check']), 0)


class KeyMetricsTest(unittest.TestCase):
    """QA-916 · 08 핵심 지표 10: 정의 하나를 보드와 기록 도구(bench/obs/key_metrics.py)가 같이 쓴다."""

    def test_ten_metrics_in_groups(self):
        from keymetrics import GROUPS, KEY_METRICS
        self.assertEqual([m.n for m in KEY_METRICS], list(range(1, 11)))
        self.assertEqual(len({m.id for m in KEY_METRICS}), 10)
        for m in KEY_METRICS:
            self.assertIn(m.group, GROUPS)
            self.assertIn(m.better, ('up', 'down'))
            self.assertIn(m.kind, ('gauge', 'total'))
            self.assertNotRegex(m.expr, r'oht_(ingest|store|queue|pipeline)_', '구현 전용 지표는 비교에 쓰지 않는다')
            self.assertEqual('$__range' in m.expr, m.kind == 'total', m.id)

    def test_board_shows_average_and_max(self):
        from keymetrics import KEY_METRICS
        d = DASHBOARDS['08-key.json']
        stats = [p for p in d['panels'] if p['type'] == 'stat']
        self.assertEqual(len(stats), len(KEY_METRICS))
        for p, m in zip(stats, KEY_METRICS):
            exprs = [t['expr'] for t in p['targets']]
            if m.kind == 'gauge':
                self.assertEqual([t['legendFormat'] for t in p['targets']], ['평균', '상한'])
                self.assertTrue(exprs[0].startswith('avg_over_time((') and exprs[1].startswith('max_over_time(('), p['title'])
                self.assertTrue(all(e.endswith('[$__range:15s])') for e in exprs), p['title'])
            else:
                self.assertEqual(len(exprs), 1)
                self.assertIn('[$__range]', exprs[0])

    def test_record_window_substitution(self):
        from keymetrics import BY_ID
        self.assertEqual(BY_ID['lost'].total(H_ANY, '600s').count('[600s]'), 1)
        self.assertTrue(BY_ID['stored'].over('max', H_ANY, '600s').endswith('[600s:15s])'))


if __name__ == '__main__':
    unittest.main()
