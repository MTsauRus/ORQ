"""QA-901 도구 단위 시험 — 계산 · 판정 · 계획 · 안전장치 · 프로세스 정리. Docker · 네트워크 없이 돈다.

    python -m unittest discover -s bench/throughput -p 'test_*.py' -v
"""

from __future__ import annotations

import csv
import json
import pathlib
import subprocess
import sys
import tempfile
import time
import unittest

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import ch_observe  # noqa: E402
import common  # noqa: E402
import judge  # noqa: E402
import kafka_offsets  # noqa: E402
import step_load  # noqa: E402


class CommonTest(unittest.TestCase):
    def test_percentile_nearest_rank(self):
        self.assertIsNone(common.percentile([], 0.5))
        self.assertEqual(common.percentile([5, 1, 3, 2, 4], 0.5), 3)
        self.assertEqual(common.percentile(list(range(1, 101)), 0.95), 95)
        self.assertEqual(common.percentile([7], 0.95), 7)

    def test_slope(self):
        self.assertAlmostEqual(common.slope([(0, 1), (1, 3), (2, 5)]), 2.0)
        self.assertAlmostEqual(common.slope([(0, 4), (1, 4), (2, 4)]), 0.0)
        self.assertIsNone(common.slope([(0, 1)]))
        self.assertIsNone(common.slope([(1, 1), (1, 2)]))

    def test_rate_between_counter_reset(self):
        self.assertAlmostEqual(common.rate_between([(0, 100), (5, 600), (10, 1100)]), 100.0)
        self.assertIsNone(common.rate_between([(0, 100), (10, 50)]))  # 계수가 줄면(재시작) 계산하지 않는다

    def test_read_only_guard(self):
        for ok in ("SELECT 1", " with x as (select 1) select * from x", "EXISTS TABLE system.part_log", "SHOW TABLES"):
            common.check_read_only(ok)
        for bad in ("INSERT INTO oht.logs VALUES (1)", "DROP TABLE oht.logs", "SELECT 1; DROP TABLE x",
                    "ALTER TABLE oht.logs DELETE WHERE 1", "OPTIMIZE TABLE oht.logs", "SYSTEM FLUSH LOGS"):
            with self.assertRaises(common.ReadOnlyViolation, msg=bad):
                common.check_read_only(bad)

    def test_parse_ts_formats(self):
        a = common.parse_ts("2026-10-27T10:00:00.500000Z")
        self.assertAlmostEqual(common.parse_ts("2026-10-27 10:00:00.5"), a)
        self.assertAlmostEqual(common.parse_ts("2026-10-27T10:00:01Z") - a, 0.5)

    def test_heap_and_percent(self):
        self.assertEqual(common.heap_max_bytes("-Xms128m -Xmx512m"), 512 * 1024 ** 2)
        self.assertEqual(common.heap_max_bytes("-Xmx2g"), 2 * 1024 ** 3)
        self.assertIsNone(common.heap_max_bytes(""))
        self.assertEqual(common.docker_percent("12.5%"), 12.5)
        self.assertIsNone(common.docker_percent("--"))


class ChObserveTest(unittest.TestCase):
    def rows(self):
        out = []
        for s in range(10):  # 10초 동안 초당 INSERT 2번 × 500행, 지연 10~19ms
            for k in range(2):
                out.append({"ts": 100.0 + s + k * 0.5, "type": "QueryFinish", "duration_ms": str(10 + s),
                            "written_rows": "500", "written_bytes": "1000", "exception_code": "0"})
        out.append({"ts": 105.2, "type": "ExceptionWhileProcessing", "duration_ms": "30000", "written_rows": "0",
                    "written_bytes": "0", "exception_code": "159"})
        out.append({"ts": 99.0, "type": "QueryFinish", "duration_ms": "1", "written_rows": "9999",
                    "written_bytes": "1", "exception_code": "0"})  # 구간 밖
        return out

    def test_summarize_inserts(self):
        s = ch_observe.summarize_inserts(self.rows(), 100.0, 110.0)
        self.assertEqual(s["inserts"], 20)
        self.assertEqual(s["failed_inserts"], 1)
        self.assertAlmostEqual(s["rows_per_s"], 1000.0)
        self.assertAlmostEqual(s["inserts_per_s"], 2.0)
        self.assertEqual(s["batch_rows"]["p50"], 500)
        self.assertEqual(s["latency_ms"]["max"], 19.0)
        self.assertEqual(s["batch_histogram"]["<=500"], 20)
        self.assertEqual(s["rows_per_s_p5"], 1000)

    def test_histogram_edges(self):
        h = ch_observe.histogram([1, 2, 10, 11, 30000], [1, 10, 20000])
        self.assertEqual(h, {"<=1": 1, "<=10": 2, "<=20000": 1, ">20000": 1})

    def test_summarize_part_log(self):
        rows = [{"ts": 100 + i, "event_type": "NewPart", "rows": "500", "duration_ms": "1", "error": "0"} for i in range(10)]
        rows += [{"ts": 105, "event_type": "MergeParts", "rows": "5000", "duration_ms": "80", "error": "0"}]
        s = ch_observe.summarize_part_log(rows, 100, 110)
        self.assertEqual(s["new_parts"], 10)
        self.assertAlmostEqual(s["new_parts_per_s"], 1.0)
        self.assertEqual(s["merges"], 1)
        self.assertEqual(s["errors"], 0)


class KafkaOffsetsTest(unittest.TestCase):
    def test_row_from_health(self):
        h = {"components": {"queue": {"status": "UP", "details": {
            "lag": 30, "oldestUnprocessedSeconds": 1.5, "consumers": [{"id": "a"}],
            "partitionStates": [{"partition": 0, "start": 0, "end": 100, "committed": 90},
                                {"partition": 1, "start": 5, "end": 25, "committed": None}]}}}}
        r = dict(zip(kafka_offsets.COLUMNS, kafka_offsets.row_from_health(1.0, h)))
        self.assertEqual(r["end_sum"], 125)
        self.assertEqual(r["committed_sum"], 95)  # commit 없는 파티션은 시작 위치(5)까지
        self.assertEqual(r["uncommitted_partitions"], 1)
        self.assertEqual(r["lag"], 30)
        self.assertEqual(len(kafka_offsets.row_from_health(0, None)), len(kafka_offsets.COLUMNS))
        self.assertEqual(len(kafka_offsets.row_from_health(0, {"components": {}})), len(kafka_offsets.COLUMNS))


class PlanTest(unittest.TestCase):
    def test_split_even_and_remainder(self):
        g = step_load.plan_generators(60000, 60, 5000, None)
        self.assertEqual(len(g), 12)
        self.assertEqual(sum(x["devices"] for x in g), 1000)
        self.assertEqual(sum(x["target_lines_per_s"] for x in g), 60000)
        self.assertEqual(g[0]["first_device"], 1)
        self.assertEqual(g[1]["first_device"], 1 + g[0]["devices"])
        g = step_load.plan_generators(1000, 10, 5000, 3)  # 100대 → 34 · 33 · 33
        self.assertEqual([x["devices"] for x in g], [34, 33, 33])

    def test_plan_errors(self):
        with self.assertRaises(step_load.PlanError):
            step_load.plan_generators(4000, 60, 5000, None)  # 나눠떨어지지 않음
        with self.assertRaises(step_load.PlanError):
            step_load.plan_generators(100, 50, 5000, 3)  # 발생기 > 장비
        with self.assertRaises(step_load.PlanError):
            step_load.plan_generators(600000, 60, 5000, None)  # 1만 대 → 4자리 넘음
        with self.assertRaises(step_load.PlanError):
            step_load.parse_rates("4000,-1")
        self.assertEqual(step_load.parse_rates("4_000, 10000"), [4000, 10000])

    def test_run_names_do_not_prefix_each_other_in_like(self):
        names = [step_load.generator_run("qa901-x", 60000, i) for i in range(12)]
        for a in names:
            for b in names:
                if a != b:
                    self.assertFalse((b + "/").startswith(a + "/"))

    def test_load_cmd_uses_existing_load_py(self):
        args = step_load.build_parser().parse_args(["--rates", "60000"])
        g = step_load.plan_generators(60000, 60, 5000, None)[0]
        cmd = step_load.load_cmd(args, "rid", 60000, g, pathlib.Path("/tmp/x"))
        self.assertEqual(pathlib.Path(cmd[2]), HERE.parent / "queue" / "load.py")
        self.assertIn("--first-device", cmd)
        self.assertEqual(cmd[cmd.index("--duration") + 1], str(args.warmup + args.measure))
        self.assertEqual(cmd[cmd.index("--run") + 1], "rid-r60000-g0")


class SafetyTest(unittest.TestCase):
    PS = ["127.0.0.1:18923->8123/tcp, 9000/tcp", "127.0.0.1:18980->8080/tcp", "127.0.0.1:18981->8080/tcp"]
    URLS = ["http://127.0.0.1:18980", "http://127.0.0.1:18981", "http://127.0.0.1:18923"]

    def test_ports_parse(self):
        self.assertEqual(step_load.ports_in_docker_ps("127.0.0.1:18923->8123/tcp, 9000/tcp"), {18923})
        self.assertEqual(step_load.ports_in_docker_ps(""), set())

    def test_check_project(self):
        step_load.check_project("oht-qa901", self.URLS, self.PS)
        with self.assertRaises(step_load.PlanError):
            step_load.check_project("oht-lb-scale", self.URLS, self.PS)  # 다른 프로젝트 이름
        with self.assertRaises(step_load.PlanError):
            step_load.check_project("oht-qa901", ["http://10.0.0.5:18980"] + self.URLS[1:], self.PS)  # loopback 아님
        with self.assertRaises(step_load.PlanError):
            step_load.check_project("oht-qa901", self.URLS[:2] + ["http://127.0.0.1:18123"], self.PS)  # 공용 CH 포트
        with self.assertRaises(step_load.PlanError):
            step_load.check_project("oht-qa901", self.URLS, [])  # 컨테이너 없음

    def test_safe_settings_drop_secrets(self):
        s = step_load.safe_settings(["OHT_PIPELINE_CONCURRENCY=4", "OHT_STORE_CLICKHOUSE_PASSWORD=x",
                                     "OHT_STORE_CLICKHOUSE_USER=oht", "JAVA_TOOL_OPTIONS=-Xmx512m", "PATH=/bin",
                                     "SPRING_KAFKA_CONSUMER_MAX_POLL_RECORDS=500"])
        self.assertEqual(s, {"OHT_PIPELINE_CONCURRENCY": "4", "JAVA_TOOL_OPTIONS": "-Xmx512m",
                             "SPRING_KAFKA_CONSUMER_MAX_POLL_RECORDS": "500"})

    def test_fresh_run_guard(self):
        with tempfile.TemporaryDirectory() as d:
            out = pathlib.Path(d) / "run"
            step_load.check_fresh_run(out, "rid", lambda: 0)  # 새 실행 ID
            with self.assertRaises(step_load.PlanError):
                step_load.check_fresh_run(out, "rid", lambda: 600)  # 같은 실행 ID로 저장된 행이 있음
            with self.assertRaises(step_load.PlanError):
                step_load.check_fresh_run(out, "rid", lambda: None)  # 확인 못 하면 진행하지 않음
            out.mkdir()
            (out / "meta.json").write_text("{}", encoding="utf-8")
            with self.assertRaises(step_load.PlanError):
                step_load.check_fresh_run(out, "rid", lambda: 0)  # 결과 폴더에 이전 기록

    def test_cli_rejects_bad_plan(self):
        self.assertEqual(step_load.main(["--rates", "4000", "--lines-per-device", "60", "--dry-run"]), 2)
        self.assertEqual(step_load.main(["--rates", "4000", "--lines-per-device", "20", "--dry-run"]), 0)


class ChildrenTest(unittest.TestCase):
    def test_stop_graceful_and_forced(self):
        with tempfile.TemporaryDirectory() as d:
            c = step_load.Children()
            polite = c.spawn("gen:0", [sys.executable, "-c", "import time\ntry:\n time.sleep(60)\nexcept KeyboardInterrupt:\n pass"],
                             pathlib.Path(d) / "a.log")
            stubborn = c.spawn("gen:1", [sys.executable, "-c",
                                         "import signal,time\nsignal.signal(signal.SIGINT, signal.SIG_IGN)\ntime.sleep(60)"],
                               pathlib.Path(d) / "b.log")
            other = c.spawn("obs:x", [sys.executable, "-c", "import time; time.sleep(60)"], pathlib.Path(d) / "c.log")
            time.sleep(0.5)
            started = time.monotonic()
            c.stop("gen:", grace=1.0)
            self.assertLess(time.monotonic() - started, 15)
            self.assertIsNotNone(polite.poll())
            self.assertIsNotNone(stubborn.poll())
            self.assertIsNone(other.poll())  # 접두어가 다른 프로세스는 남긴다
            c.stop_all(grace=1.0)
            self.assertIsNotNone(other.poll())

    def test_proc_cpu_seconds(self):
        p = subprocess.Popen([sys.executable, "-c", "x=0\nfor i in range(3_000_000): x+=i"])
        p.wait()
        self.assertIsNone(step_load.proc_cpu_seconds(p.pid))  # 끝난 프로세스
        import os
        v = step_load.proc_cpu_seconds(os.getpid())
        if pathlib.Path("/proc").exists():
            self.assertIsNotNone(v)


def write_csv(path: pathlib.Path, columns: list[str], rows: list[list]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(columns)
        w.writerows(rows)


def make_step(root: pathlib.Path, rate=1000, measure=400, warmup=20, lag_growth=0.0, achieved=1.0,
              gen_cpu=0.3, verify=True, aborted=None, insert_ms=20.0, non200=0, http_ms=30.0, parts_growth=0.0,
              heap=0.4, missing=0, drain=5, gen_exit_extra=3.0, aborted_after=None) -> pathlib.Path:
    """판정기 입력과 같은 모양의 합성 단계 폴더(발생기 1개). aborted_after = 측정 시작 뒤 몇 초에 멈췄는지."""
    step = root / f"step-{rate:06d}"
    t0 = 1_800_000_000.0
    ws, we = t0 + warmup, t0 + warmup + measure
    gen_exit = we + gen_exit_extra
    acc = int(rate * achieved)
    stop_t = warmup + aborted_after if aborted_after is not None else warmup + measure  # 중단 뒤엔 발생기가 멈춘다
    tl = [[t, 10, 10 - (1 if t == warmup and non200 else 0), 0, non200 if t == warmup else 0,
           acc if t < stop_t else 0, 0, 10, http_ms] for t in range(warmup + measure)]
    write_csv(step / "gen-00" / "timeline.csv", ["t", "requests", "ok", "s503", "other", "accepted_lines",
                                                 "edge_backlog_lines", "latency_p50_ms", "latency_p95_ms"], tl)
    total = acc * (warmup + measure)
    common.write_json(step / "gen-00" / "summary.json", {"duration_s": warmup + measure, "drain_seconds": 0.5,
                                                         "accepted_lines": total})
    if verify:
        common.write_json(step / "gen-00" / "verify.json", {"accepted_lines": total, "logical_rows": total - missing,
                                                            "missing": missing, "logical_duplicates": 0,
                                                            "physical_duplicates": 0, "stored_without_200": 0})
    offs, obs, chs, ins, dock = [], [], [], [], []
    end = 0
    for s in range(int(warmup + measure + drain + 20)):
        t = t0 + s
        producing = s < warmup + measure
        end += acc if producing else 0
        lag = max(0.0, lag_growth * (s - warmup)) if producing and s >= warmup else (0 if s >= warmup + measure + drain else 50)
        offs.append([s, common.iso(t), 24, end, end - lag, 0, 0, lag, 0.5, 1, "UP", ""])
        obs.append([s, common.iso(t), "UP", lag, lag, 0.5 + (lag / max(rate, 1)), "", 0, 0, 0, 0, 1, "UP", end, 0, "UP"]
                   + [""] * 7)
        if s % 2 == 0:
            chs.append([s, common.iso(t), 20 + parts_growth * s / 60, 10, 1, end, 1, 0, 0, 0, 0, s, 0, end, 0, 0, ""])
        if producing:
            ins.append([common.iso(t + 0.3), "QueryFinish", insert_ms, acc, acc * 300, 0])
        if s % 5 == 0:
            dock.append({"epoch": t, "stats": [{"Name": "oht-qa901-store-1", "CPUPerc": "50%", "MemPerc": "40%"}],
                         "jvm": {"/oht-qa901-store-1": {"heap_used_bytes": heap * 512 * 1024 ** 2}}})
    write_csv(step / "offsets.csv", kafka_offsets.COLUMNS, offs)
    write_csv(step / "observe.csv", ["t", "utc", "queue_status", "lag", "max_partition_lag", "oldest_s", "headroom_s",
                                     "under_replicated", "under_min_isr", "offline", "retention_lost", "consumers",
                                     "pipeline_status", "records_stored", "failing_partitions", "clickhouse_status",
                                     "queue_error", "assigned_partitions", "records_quarantined", "quarantine_records",
                                     "quarantine_unresolved", "quarantine_error", "last_failure"], obs)
    write_csv(step / "ch_samples.csv", ch_observe.SAMPLE_COLUMNS, chs)
    write_csv(step / "ch_inserts.csv", ch_observe.INSERT_COLUMNS, ins)
    write_csv(step / "ch_part_log.csv", ch_observe.PART_COLUMNS, [])
    common.write_json(step / "ch_collect.json", {"part_log_available": True,
                                                 "merge_tree_settings": {"parts_to_delay_insert": "1000"}})
    (step / "docker.jsonl").write_text("\n".join(json.dumps(d) for d in dock) + "\n", encoding="utf-8")
    write_csv(step / "generator_cpu.csv", ["utc", "index", "pid", "cpu_fraction"],
              [[common.iso(t0 + s), 0, 1, gen_cpu] for s in range(0, warmup + measure, 2)])
    extra = {"aborted_at": common.iso(ws + aborted_after)} if aborted_after is not None else {}
    common.write_json(step / "phases.json", extra | {
        "rate": rate, "warmup_s": warmup, "measure_s": measure, "aborted": aborted,
        "generators": [{"index": 0, "first_device": 1, "devices": rate // 10, "target_lines_per_s": rate}],
        "generators_spawned": common.iso(t0), "measure_start": common.iso(ws), "measure_end": common.iso(we),
        "generators_exited": common.iso(gen_exit), "drain_completed": True})
    return step


META = {"args": {"interval": 1.0, "ch_interval": 2.0},
        "containers": [{"name": "oht-qa901-store-1", "settings": {"JAVA_TOOL_OPTIONS": "-Xms128m -Xmx512m"}}]}


class JudgeTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = pathlib.Path(self.tmp.name)
        self.th = judge.load_thresholds(None)

    def tearDown(self):
        self.tmp.cleanup()

    def verdict(self, **kw):
        r = judge.judge_step(make_step(self.root, **kw), self.th, META)
        return r["verdict"], r

    def test_pass(self):
        v, r = self.verdict()
        self.assertEqual(v, "PASS", r["reasons"])
        m = r["metrics"]
        self.assertAlmostEqual(m["accepted_lines_per_s"], 1000, delta=1)
        self.assertAlmostEqual(m["kafka_in_lines_per_s"], 1000, delta=5)
        self.assertAlmostEqual(m["clickhouse"]["rows_per_s"], 1000, delta=5)
        self.assertEqual(r["bottleneck_hint"], "뚜렷한 병목 없음(이 단계 기준)")

    def test_fail_lag_growing(self):
        v, r = self.verdict(lag_growth=50.0)  # 목표의 5%/s로 lag 증가
        self.assertEqual(v, "FAIL")
        self.assertTrue(any("lag" in x for x in r["reasons"]), r["reasons"])
        self.assertIn("저장 워커", r["bottleneck_hint"])

    def test_fail_lag_with_slow_insert_points_to_clickhouse(self):
        v, r = self.verdict(lag_growth=50.0, insert_ms=5000.0)
        self.assertEqual(v, "FAIL")
        self.assertIn("ClickHouse", r["bottleneck_hint"])

    def test_generator_saturation_is_inconclusive(self):
        v, r = self.verdict(achieved=0.8)  # 200 · 낮은 지연인데 수락이 목표의 80%
        self.assertEqual(v, "INCONCLUSIVE")
        self.assertTrue(any("발생기" in x for x in r["reasons"]))
        v, _ = self.verdict(gen_cpu=0.97)
        self.assertEqual(v, "INCONCLUSIVE")

    def test_ingest_slow_is_fail_not_saturation(self):
        v, r = self.verdict(achieved=0.8, http_ms=2500.0)  # 수집이 느려서 못 받은 것
        self.assertEqual(v, "FAIL")
        self.assertIn("수집", r["bottleneck_hint"])

    def test_missing_verify_is_inconclusive(self):
        v, r = self.verdict(verify=False)
        self.assertEqual(v, "INCONCLUSIVE")

    def test_missing_rows_fail(self):
        v, r = self.verdict(missing=3)
        self.assertEqual(v, "FAIL")

    def test_short_window_inconclusive(self):
        v, r = self.verdict(measure=60)
        self.assertEqual(v, "INCONCLUSIVE")

    def test_abort_by_pipeline_is_fail(self):
        v, r = self.verdict(aborted="가장 오래된 미처리 400s ≥ 300s")
        self.assertEqual(v, "FAIL")
        v, r = self.verdict(aborted="pipeline 응답 없음 20s 이상", measure=60)  # 멈춰서 구간이 짧아도 FAIL
        self.assertEqual(v, "FAIL")
        v, r = self.verdict(aborted="pipeline DOWN 60s 이상", gen_cpu=0.97)  # 발생기 포화가 같이 있으면 판정 보류
        self.assertEqual(v, "INCONCLUSIVE")

    def test_abort_window_cut_at_abort_time(self):
        # 측정 30초 뒤 멈추고 발생기가 섰다: 뒤 구간의 '수락 0'을 발생기 포화로 보지 않고 FAIL
        v, r = self.verdict(aborted="pipeline 응답 없음 20s 이상", aborted_after=30)
        self.assertEqual(v, "FAIL", r["reasons"])
        self.assertFalse(r["metrics"]["generator_saturated"])
        self.assertAlmostEqual(r["metrics"]["measure_s"], 30)

    def test_generator_overrun_detected(self):
        v, r = self.verdict(gen_exit_extra=40.0)  # 420초 생성에 40초 더 걸림(≈ 8.8%)
        self.assertEqual(v, "INCONCLUSIVE")
        self.assertTrue(any("생성 시간 초과" in x for x in r["reasons"]), r["reasons"])

    def test_counter_rate_ignores_stale_endpoints(self):
        # 400건/초, 처음 표본은 한 주기 늦게(값이 1초 전), 마지막 표본도 한 주기 늦게 읽힌 경우
        pts = [(float(t), 400.0 * t) for t in range(60)]
        pts[-1] = (59.0, 400.0 * 58)
        pts[0] = (0.0, 400.0 * 1)
        self.assertLess(common.rate_between(pts), 390)  # 끝점 방식은 약 2.4% 낮게 나온다
        self.assertAlmostEqual(judge.counter_rate(pts), 400.0, delta=4)
        self.assertIsNone(judge.counter_rate([(0, 10), (1, 20)]))
        self.assertIsNone(judge.counter_rate([(0, 100), (1, 50), (2, 60)]))  # 계수 감소(재시작)

    def test_missing_phases_keeps_rate(self):
        step = self.root / "step-060000"
        step.mkdir()
        r = judge.judge_step(step, self.th, META)
        self.assertEqual((r["verdict"], r["rate"]), ("INCONCLUSIVE", 60000))

    def test_parts_growth_and_heap(self):
        v, r = self.verdict(parts_growth=30.0)
        self.assertEqual(v, "FAIL")
        v, r = self.verdict(heap=0.8)
        self.assertEqual(v, "FAIL")
        self.assertIn("heap", r["bottleneck_hint"])

    def test_run_summary_max_sustained(self):
        make_step(self.root, rate=1000)
        make_step(self.root, rate=2000)
        make_step(self.root, rate=3000, lag_growth=200.0)
        common.write_json(self.root / "meta.json", META | {"label": "t", "host": {}})
        s = judge.judge_run(self.root, self.th)
        self.assertEqual(s["max_sustained_lines_per_s"], 2000)
        self.assertEqual(s["first_fail_lines_per_s"], 3000)
        self.assertTrue((self.root / "judge.md").exists())
        self.assertTrue((self.root / "step-003000" / "judge.json").exists())

    def test_thresholds_validation(self):
        with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as f:
            json.dump({"lag_slope_max_fraction": 0.02}, f)
        self.assertEqual(judge.load_thresholds(f.name)["lag_slope_max_fraction"], 0.02)
        for bad in ({"no_such": 1}, {"drain_max_s": -1}, {"drain_max_s": "60"}):
            with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as f:
                json.dump(bad, f)
            with self.assertRaises(ValueError):
                judge.load_thresholds(f.name)


if __name__ == "__main__":
    unittest.main()
