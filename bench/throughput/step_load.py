"""QA-901 단계별 부하 실행기 — 목표 줄/초마다 기존 부하 발생기를 여러 개 띄우고 관측기를 함께 돌려 단계 결과를 남긴다.

부하는 bench/queue/load.py(BUF-302 합성 장비 · 200 응답만 수락 · 재전송)를 **고치지 않고** 여러 프로세스로 나눠 띄운다.
프로세스마다 장비 번호 범위와 실행명(run)을 따로 줘서 source 경로가 겹치지 않게 하고, 끝나면 bench/queue/verify.py로
프로세스별 identity 대조를 한다. 관측은 bench/queue/observe.py(lag · 최장 미처리 · 저장 워커 상태), kafka_offsets.py
(Kafka 유입 · commit 위치), ch_observe.py(part · 병합 · INSERT), bench/scale/measure_scale.py의 Docker 표본(CPU · 메모리
· heap)을 그대로 부른다.

한 단계 = 예열(warmup) → 측정(measure) → 생성 끝 → 소진(drain: Kafka lag 0까지). 구간 시각은 phases.json에 남고
판정(judge.py)은 측정 구간만 본다.

    python bench/throughput/step_load.py --project oht-qa901 --rates 10000,20000 --warmup 60 --measure 600 \
        --label dev-default --out bench/results/QA-901/<실행ID>
    python bench/throughput/step_load.py ... --dry-run      # 계획 · 명령만 출력

안전장치: --project는 oht-qa901로 시작해야 하고, 그 compose 프로젝트의 컨테이너가 수집 · 저장 health · ClickHouse
포트를 실제로 열고 있어야 시작한다(다른 프로젝트 · 공용 DB에 부하를 걸지 않게). 고부하 단계는 사람이 명시적으로 돌린다.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import pathlib
import platform
import signal
import subprocess
import sys
import threading
import time
import urllib.parse

HERE = pathlib.Path(__file__).resolve().parent
BENCH = HERE.parent
REPO = BENCH.parent
sys.path.insert(0, str(HERE))
from common import ch_json_rows, heap_max_bytes, http_json, iso, num, write_json  # noqa: E402

LOAD_PY = BENCH / "queue" / "load.py"
OBSERVE_PY = BENCH / "queue" / "observe.py"
VERIFY_PY = BENCH / "queue" / "verify.py"
KAFKA_OFFSETS_PY = HERE / "kafka_offsets.py"
CH_OBSERVE_PY = HERE / "ch_observe.py"

PROJECT_PREFIX = "oht-qa901"
# 컨테이너 설정 중 결과에 남길 것(값에 비밀이 없는 키만). 비밀번호 · 계정은 남기지 않는다.
SETTING_PREFIXES = ("OHT_PIPELINE_", "SPRING_KAFKA_CONSUMER_", "SPRING_KAFKA_LISTENER_", "JAVA_TOOL_OPTIONS",
                    "SPRING_PROFILES_ACTIVE", "OHT_STORE_CLICKHOUSE_INSERT")
SECRET_MARKERS = ("PASSWORD", "SECRET", "TOKEN", "KEY", "USER")


class PlanError(ValueError):
    pass


# ---- 계획 (순수 함수, 시험 대상) ---------------------------------------------------------------

def plan_generators(rate: int, lines_per_device: int, max_rate_per_generator: int, generators: int | None,
                    first_device: int = 1) -> list[dict]:
    """목표 줄/초를 장비 수 × 장비당 줄/초로 나누고, 장비 범위를 발생기 프로세스들에 고르게 나눈다."""
    if rate <= 0 or lines_per_device <= 0:
        raise PlanError("rate · lines-per-device는 양수")
    if rate % lines_per_device:
        raise PlanError(f"목표 {rate}줄/초가 장비당 {lines_per_device}줄/초로 나눠떨어지지 않는다. "
                        f"--lines-per-device를 바꾼다(예: 4,000은 20 → 200대)")
    devices = rate // lines_per_device
    n = generators or max(1, math.ceil(rate / max_rate_per_generator))
    if n > devices:
        raise PlanError(f"발생기 {n}개가 장비 {devices}대보다 많다")
    if first_device + devices - 1 > 9999:
        raise PlanError("load.py 장비 ID는 4자리(최대 9999대)")
    base, extra = divmod(devices, n)
    out, cur = [], first_device
    for i in range(n):
        d = base + (1 if i < extra else 0)
        out.append({"index": i, "first_device": cur, "devices": d, "target_lines_per_s": d * lines_per_device})
        cur += d
    return out


def generator_run(run_id: str, rate: int, index: int) -> str:
    # load.py source = <root>/<run>/<장비>/… 이고 verify.py는 'run/%'로 거른다. 끝에 '/'가 붙어 g1과 g10이 섞이지 않는다.
    return f"{run_id}-r{rate}-g{index}"


def load_cmd(args, run_id: str, rate: int, g: dict, out_dir: pathlib.Path) -> list[str]:
    return [sys.executable, "-u", str(LOAD_PY), "--api", args.ingest, "--devices", str(g["devices"]),
            "--first-device", str(g["first_device"]), "--prefix", args.prefix, "--lines", str(args.lines_per_device),
            "--line-bytes", str(args.line_bytes), "--duration", str(args.warmup + args.measure),
            "--drain-timeout", str(args.generator_drain_timeout), "--workers", str(args.workers),
            "--root", args.source_root, "--run", generator_run(run_id, rate, g["index"]), "--out", str(out_dir)]


def verify_cmd(args, gen_dir: pathlib.Path) -> list[str]:
    return [sys.executable, "-u", str(VERIFY_PY), "--load-dir", str(gen_dir), "--clickhouse", args.clickhouse,
            "--ch-user", args.ch_user, "--ch-password", args.ch_password, "--wait", str(args.verify_wait),
            "--settle", str(args.verify_settle)]


def parse_rates(s: str) -> list[int]:
    rates = [int(x.replace("_", "").strip()) for x in s.split(",") if x.strip()]
    if not rates or any(r <= 0 for r in rates):
        raise PlanError("--rates는 양수 목록(예 4000,10000)")
    return rates


def url_port(url: str) -> int:
    u = urllib.parse.urlsplit(url)
    return u.port or (443 if u.scheme == "https" else 80)


def ports_in_docker_ps(ps_ports: str) -> set[int]:
    """docker ps의 Ports 칸('127.0.0.1:18923->8123/tcp, 9000/tcp')에서 호스트 쪽 포트만."""
    out = set()
    for part in ps_ports.split(","):
        part = part.strip()
        if "->" in part:
            host = part.split("->")[0]
            p = host.rsplit(":", 1)[-1]
            if p.isdigit():
                out.add(int(p))
    return out


def check_project(project: str, urls: list[str], docker_ps_ports: list[str]) -> None:
    """프로젝트 이름과, 대상 주소의 포트가 그 프로젝트 컨테이너의 공개 포트인지 확인한다."""
    if not project.startswith(PROJECT_PREFIX):
        raise PlanError(f"--project는 {PROJECT_PREFIX}로 시작해야 한다(QA-901 전용 구성만 대상): {project}")
    published = set().union(*[ports_in_docker_ps(p) for p in docker_ps_ports]) if docker_ps_ports else set()
    for u in urls:
        host = urllib.parse.urlsplit(u).hostname
        if host not in ("127.0.0.1", "localhost"):
            raise PlanError(f"대상은 이 PC의 loopback 포트만: {u}")
        if url_port(u) not in published:
            raise PlanError(f"{u}의 포트가 프로젝트 {project} 컨테이너의 공개 포트가 아니다(공개: {sorted(published)})")


def check_fresh_run(out: pathlib.Path, run_id: str, stored_rows) -> None:
    """같은 실행 ID를 다시 쓰지 않는다.

    load.py의 source는 <실행명>/<장비>/SideLogger/SIDEA_<시각(시)>.jsonl이라, 같은 실행명으로 다른 시간대에 다시 돌리면 같은
    장비 · 같은 offset이 다른 파일에 한 번 더 저장된다. verify.py는 장비 단위로 offset을 모으므로 이것을 논리 중복으로 센다
    그래서 시작 전에 막는다.
    stored_rows: 그 실행 ID로 이미 저장된 행 수를 돌려주는 함수(조회 실패면 None — 확인 못 함으로 보고 진행하지 않는다).
    """
    if (out / "meta.json").exists():
        raise PlanError(f"결과 폴더에 이미 실행 기록이 있다: {out} → --run-id를 새로 준다")
    n = stored_rows()
    if n is None:
        raise PlanError("ClickHouse에서 같은 실행 ID의 기존 행을 확인하지 못했다(접속 실패)")
    if n > 0:
        raise PlanError(f"실행 ID {run_id}로 저장된 행이 이미 {n}개 있다 → --run-id를 새로 준다")


def stored_rows_for_run(args, run_id: str) -> int | None:
    try:
        rows = ch_json_rows(args.clickhouse, args.ch_user, args.ch_password,
                            "SELECT count() AS n FROM oht.logs WHERE source LIKE {p:String}", timeout=30,
                            p=run_id.replace("%", r"\%").replace("_", r"\_") + "-%")
        return int(rows[0]["n"]) if rows else 0
    except OSError:
        return None


def safe_settings(env: list[str]) -> dict[str, str]:
    out = {}
    for item in env:
        k, _, v = item.partition("=")
        if k.startswith(SETTING_PREFIXES) and not any(m in k for m in SECRET_MARKERS):
            out[k] = v
    return out


def proc_cpu_seconds(pid: int) -> float | None:
    """리눅스 /proc/<pid>/stat의 utime + stime(초). 다른 OS · 끝난 프로세스는 None."""
    try:
        fields = pathlib.Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")
    except (OSError, IndexError, ValueError, AttributeError):
        return None


# ---- 실행 ---------------------------------------------------------------------------------------

def docker(cmd: list[str], timeout: float = 20) -> str:
    return subprocess.run(["docker", *cmd], check=True, capture_output=True, text=True, timeout=timeout).stdout


def project_ports(project: str) -> list[str]:
    return docker(["ps", "--filter", f"label=com.docker.compose.project={project}", "--format", "{{.Ports}}"]
                  ).splitlines()


def container_settings(project: str) -> list[dict]:
    ids = docker(["ps", "-q", "--filter", f"label=com.docker.compose.project={project}"]).split()
    if not ids:
        return []
    out = []
    for c in json.loads(docker(["inspect", *ids])):
        out.append({"name": c["Name"].lstrip("/"), "service": c["Config"]["Labels"].get("com.docker.compose.service"),
                    "image": c["Config"]["Image"], "image_id": c["Image"],
                    "memory_limit_bytes": c["HostConfig"]["Memory"], "nano_cpus": c["HostConfig"].get("NanoCpus"),
                    "settings": safe_settings(c["Config"]["Env"] or [])})
    return out


def host_info() -> dict:
    info = {"platform": platform.platform(), "python": platform.python_version(), "cpu_count": os.cpu_count(),
            "machine": platform.machine()}
    try:
        for line in pathlib.Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemTotal:"):
                info["mem_total_kib"] = int(line.split()[1])
        for line in pathlib.Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                info["cpu_model"] = line.split(":", 1)[1].strip()
                break
    except OSError:
        pass
    try:
        info["git_commit"] = subprocess.run(["git", "-C", str(REPO), "rev-parse", "HEAD"], capture_output=True,
                                            text=True, timeout=5).stdout.strip()
        info["git_dirty"] = bool(subprocess.run(["git", "-C", str(REPO), "status", "--porcelain", "--", "bench",
                                                 "backend", "infra"], capture_output=True, text=True,
                                                timeout=5).stdout.strip())
    except (OSError, subprocess.SubprocessError):
        pass
    return info


class Children:
    """띄운 프로세스를 모아 두고, 어떤 경로로 끝나든 정리한다(SIGINT → SIGTERM → SIGKILL)."""

    def __init__(self):
        self.procs: list[tuple[str, subprocess.Popen, object]] = []
        self.lock = threading.Lock()

    def spawn(self, name: str, cmd: list[str], log: pathlib.Path) -> subprocess.Popen:
        log.parent.mkdir(parents=True, exist_ok=True)
        f = open(log, "w", encoding="utf-8")
        p = subprocess.Popen(cmd, stdout=f, stderr=subprocess.STDOUT, cwd=str(REPO), start_new_session=True)
        with self.lock:
            self.procs.append((name, p, f))
        return p

    def stop(self, names_prefix: str = "", grace: float = 30.0) -> None:
        with self.lock:
            targets = [(n, p, f) for n, p, f in self.procs if n.startswith(names_prefix)]
        for _n, p, _f in targets:
            if p.poll() is None:
                try:
                    os.killpg(p.pid, signal.SIGINT)
                except (ProcessLookupError, PermissionError, AttributeError):
                    p.send_signal(signal.SIGINT)
        deadline = time.monotonic() + grace
        for _n, p, _f in targets:
            try:
                p.wait(timeout=max(0.1, deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                p.terminate()
                try:
                    p.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait(timeout=5)
        for _n, _p, f in targets:
            f.close()

    def stop_all(self, grace: float = 10.0) -> None:
        self.stop("", grace)


class Sampler(threading.Thread):
    """주기 표본 스레드(발생기 CPU · Docker · 중단 조건). 예외는 기록하고 계속한다."""

    def __init__(self, interval: float, fn, stop: threading.Event):
        super().__init__(daemon=True)
        self.interval, self.fn, self.stop_event = interval, fn, stop
        self.errors = 0

    def run(self) -> None:
        while not self.stop_event.is_set():
            started = time.monotonic()
            try:
                self.fn()
            except Exception:  # 표본 실패는 판정기가 '표본 부족'으로 본다
                self.errors += 1
            self.stop_event.wait(max(0.0, self.interval - (time.monotonic() - started)))


def queue_state(store_api: str) -> dict:
    h = http_json(f"{store_api.rstrip('/')}/actuator/health", timeout=5)
    if h is None:
        return {"reachable": False}
    c = h.get("components", {})
    qd = c.get("queue", {}).get("details", {})
    return {"reachable": True, "lag": num(qd.get("lag")), "oldest_s": num(qd.get("oldestUnprocessedSeconds")) or 0.0,
            "pipeline": c.get("pipeline", {}).get("status"), "queue": c.get("queue", {}).get("status")}


def run_step(args, run_id: str, rate: int, out: pathlib.Path, children: Children, ms=None) -> dict:
    gens = plan_generators(rate, args.lines_per_device, args.max_rate_per_generator, args.generators)
    step_dir = out / f"step-{rate:06d}"
    step_dir.mkdir(parents=True, exist_ok=True)
    stop_file = step_dir / ".stop"
    stop_file.unlink(missing_ok=True)
    phases: dict = {"rate": rate, "generators": gens, "warmup_s": args.warmup, "measure_s": args.measure,
                    "aborted": None, "notes": []}
    print(f"[step] rate={rate} generators={len(gens)} devices={sum(g['devices'] for g in gens)} "
          f"-> {step_dir}", flush=True)

    # 관측기 먼저(예열 전부터 기록). 기존 observe.py는 고치지 않고 그대로 부른다.
    children.spawn("obs:observe", [sys.executable, "-u", str(OBSERVE_PY), "--api", args.store_api, "--interval",
                                   str(args.interval), "--stop-file", str(stop_file), "--out",
                                   str(step_dir / "observe.csv"), "--snapshot", str(step_dir / "health-final.json")],
                   step_dir / "logs" / "observe.log")
    children.spawn("obs:offsets", [sys.executable, "-u", str(KAFKA_OFFSETS_PY), "--api", args.store_api,
                                   "--interval", str(args.interval), "--stop-file", str(stop_file),
                                   "--out", str(step_dir / "offsets.csv")], step_dir / "logs" / "offsets.log")
    children.spawn("obs:ch", [sys.executable, "-u", str(CH_OBSERVE_PY), "sample", "--clickhouse", args.clickhouse,
                              "--ch-user", args.ch_user, "--ch-password", args.ch_password, "--interval",
                              str(args.ch_interval), "--stop-file", str(stop_file),
                              "--out", str(step_dir / "ch_samples.csv")], step_dir / "logs" / "ch_sample.log")

    stop_samplers = threading.Event()
    samplers: list[Sampler] = []
    gen_procs: list[tuple[dict, subprocess.Popen]] = []
    cpu_rows = open(step_dir / "generator_cpu.csv", "w", encoding="utf-8")
    cpu_rows.write("utc,index,pid,cpu_fraction\n")
    last_cpu: dict[int, tuple[float, float]] = {}

    def sample_generator_cpu():
        now = time.monotonic()
        for g, p in gen_procs:
            if p.poll() is not None:
                continue
            s = proc_cpu_seconds(p.pid)
            if s is None:
                continue
            prev = last_cpu.get(p.pid)
            last_cpu[p.pid] = (now, s)
            if prev and now > prev[0]:
                cpu_rows.write(f"{iso(time.time())},{g['index']},{p.pid},{(s - prev[1]) / (now - prev[0]):.3f}\n")
        cpu_rows.flush()

    docker_out = open(step_dir / "docker.jsonl", "w", encoding="utf-8")
    containers = []
    latest_heap: dict[str, float] = {}
    if ms is not None:
        snap = ms.snapshot(args.project)
        containers = snap["containers"]
        heap_limits = {c["name"]: heap_max_bytes(" ".join(c["role_and_heap"])) for c in containers}

        def sample_docker():
            s = ms.observe(containers)
            docker_out.write(json.dumps(s, ensure_ascii=False) + "\n")
            docker_out.flush()
            for name, j in s.get("jvm", {}).items():
                lim = heap_limits.get(name)
                if lim:
                    latest_heap[name] = j["heap_used_bytes"] / lim
        samplers.append(Sampler(args.docker_interval, sample_docker, stop_samplers))

    abort = {"reason": None}
    down_since = {"t": None}

    def check_abort():
        q = queue_state(args.store_api)
        now = time.monotonic()
        # 저장 역할이 응답하지 않는 것도 저장 워커가 멈춘 것과 같게 본다(lag · 위치를 볼 수 없다).
        if not q.get("reachable") or q.get("pipeline") not in (None, "UP"):
            down_since["t"] = down_since["t"] or now
            if now - down_since["t"] >= args.abort_pipeline_down_s and abort["reason"] is None:
                state = q.get("pipeline") if q.get("reachable") else "응답 없음"
                abort["reason"] = f"pipeline {state} {args.abort_pipeline_down_s:.0f}s 이상"
        else:
            down_since["t"] = None
        if q.get("oldest_s", 0) >= args.abort_oldest_s and abort["reason"] is None:
            abort["reason"] = f"가장 오래된 미처리 {q['oldest_s']:.0f}s ≥ {args.abort_oldest_s:.0f}s"
        heavy = [n for n, f in latest_heap.items() if f >= args.abort_heap_fraction]
        if heavy and abort["reason"] is None:
            abort["reason"] = f"heap {args.abort_heap_fraction:.0%} 이상: {', '.join(heavy)}"

    samplers += [Sampler(args.cpu_interval, sample_generator_cpu, stop_samplers),
                 Sampler(2.0, check_abort, stop_samplers)]

    time.sleep(args.pre_roll)
    phases["step_start"] = iso(time.time())
    t_spawn = time.time()
    for g in gens:
        gen_dir = step_dir / f"gen-{g['index']:02d}"
        p = children.spawn(f"gen:{g['index']}", load_cmd(args, run_id, rate, g, gen_dir),
                           step_dir / "logs" / f"gen-{g['index']:02d}.log")
        g["run"] = generator_run(run_id, rate, g["index"])
        g["pid"] = p.pid
        gen_procs.append((g, p))
    for s in samplers:
        s.start()
    phases["generators_spawned"] = iso(t_spawn)
    phases["measure_start"] = iso(t_spawn + args.warmup)
    phases["measure_end"] = iso(t_spawn + args.warmup + args.measure)
    phases["generation_end_planned"] = phases["measure_end"]

    # 생성 · 발생기 쪽 재전송이 끝나 모든 발생기가 나갈 때까지. 중단 조건이 서면 발생기를 멈춘다(load.py는 SIGINT에서
    # 생성을 멈추고 남은 줄을 보낸 뒤 나간다).
    while any(p.poll() is None for _g, p in gen_procs):
        if abort["reason"] and not phases["aborted"]:
            phases["aborted"] = abort["reason"]
            phases["aborted_at"] = iso(time.time())
            print(f"[step] abort: {abort['reason']}", flush=True)
            threading.Thread(target=children.stop, args=("gen:", args.generator_drain_timeout + 30),
                             daemon=True).start()
        time.sleep(1)
    phases["generators_exited"] = iso(time.time())
    phases["generator_exit_codes"] = {g["index"]: p.returncode for g, p in gen_procs}

    # 소진: Kafka lag가 연속 3표본 0이 될 때까지(저장 워커가 받은 것을 다 저장했는지).
    t_gen_exit = time.time()
    zero, drained = 0, False
    while time.time() - t_gen_exit < args.drain_timeout:
        q = queue_state(args.store_api)
        zero = zero + 1 if q.get("reachable") and q.get("lag") == 0 else 0
        if zero >= 3:
            drained = True
            break
        time.sleep(1)
    phases["drain_end"] = iso(time.time())
    phases["drain_completed"] = drained

    stop_samplers.set()
    for s in samplers:
        s.join(timeout=args.docker_interval + 30)
    phases["sampler_errors"] = {s.fn.__name__: s.errors for s in samplers}
    cpu_rows.close()
    docker_out.close()
    stop_file.write_text("stop\n", encoding="utf-8")
    children.stop("obs:", grace=30)

    # 구간 전체의 INSERT · part 사건(측정 뒤 한 번 읽는다).
    t_from = t_spawn - args.pre_roll
    collect = subprocess.run([sys.executable, "-u", str(CH_OBSERVE_PY), "collect", "--clickhouse", args.clickhouse,
                              "--ch-user", args.ch_user, "--ch-password", args.ch_password, "--out-dir",
                              str(step_dir), "--from", iso(t_from), "--to", iso(time.time() + 1), "--flush-wait",
                              str(args.flush_wait)], cwd=str(REPO), capture_output=True, text=True)
    (step_dir / "logs" / "ch_collect.log").write_text(collect.stdout + collect.stderr, encoding="utf-8")
    phases["ch_collect_exit"] = collect.returncode

    if args.verify:
        phases["verify_exit_codes"] = {}
        for g, _p in gen_procs:
            gen_dir = step_dir / f"gen-{g['index']:02d}"
            if not (gen_dir / "summary.json").exists():
                phases["notes"].append(f"gen-{g['index']:02d} summary.json 없음 → verify 생략")
                continue
            v = subprocess.run(verify_cmd(args, gen_dir), cwd=str(REPO), capture_output=True, text=True)
            (step_dir / "logs" / f"verify-{g['index']:02d}.log").write_text(v.stdout + v.stderr, encoding="utf-8")
            phases["verify_exit_codes"][g["index"]] = v.returncode
    write_json(step_dir / "phases.json", phases)
    return phases


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--project", default=PROJECT_PREFIX, help="QA-901 전용 compose 프로젝트 이름(oht-qa901…)")
    ap.add_argument("--ingest", default="http://127.0.0.1:18980", help="부하를 보낼 수집 주소(ingest 직접 또는 LB)")
    ap.add_argument("--store-api", default="http://127.0.0.1:18981", help="저장 역할 actuator(lag · 위치 · 상태)")
    ap.add_argument("--clickhouse", default="http://127.0.0.1:18923")
    ap.add_argument("--ch-user", default=os.environ.get("QA901_CH_USER", "oht"))
    ap.add_argument("--ch-password", default=os.environ.get("QA901_CH_PASSWORD", "oht_local_dev"))
    ap.add_argument("--rates", required=True, help="목표 줄/초 목록, 예 4000,10000,20000")
    ap.add_argument("--lines-per-device", type=int, default=60, help="장비당 초당 줄(기본 60: 1,000대 = 6만 줄/초)")
    ap.add_argument("--line-bytes", type=int, default=260, help="원문 한 줄 byte(load.py 기본과 같음)")
    ap.add_argument("--prefix", default="Q9-", help="합성 장비 ID 앞부분")
    ap.add_argument("--source-root", default="/logs", help="수집 서버 OHT_INGEST_SOURCE_ROOT")
    ap.add_argument("--generators", type=int, help="발생기 프로세스 수(없으면 목표 ÷ --max-rate-per-generator 올림)")
    ap.add_argument("--max-rate-per-generator", type=int, default=5000,
                    help="발생기 1개에 맡길 최대 줄/초(제안값, 0단계 발생기 한계 측정 뒤 조정)")
    ap.add_argument("--workers", type=int, default=32, help="발생기 1개의 송신 스레드(load.py --workers)")
    ap.add_argument("--warmup", type=int, default=60)
    ap.add_argument("--measure", type=int, default=600)
    ap.add_argument("--pre-roll", type=float, default=5.0, help="관측기를 띄우고 부하 전에 기다리는 초")
    ap.add_argument("--generator-drain-timeout", type=int, default=300, help="load.py --drain-timeout")
    ap.add_argument("--drain-timeout", type=int, default=600, help="발생기 종료 뒤 Kafka lag 0을 기다리는 최대 초")
    ap.add_argument("--settle", type=int, default=30, help="단계 사이 쉬는 초")
    ap.add_argument("--interval", type=float, default=1.0, help="health 표본 주기(observe · kafka_offsets)")
    ap.add_argument("--ch-interval", type=float, default=2.0)
    ap.add_argument("--docker-interval", type=float, default=5.0)
    ap.add_argument("--cpu-interval", type=float, default=2.0)
    ap.add_argument("--flush-wait", type=float, default=10.0)
    ap.add_argument("--abort-oldest-s", type=float, default=300.0, help="가장 오래된 미처리가 이 초를 넘으면 단계 중단")
    ap.add_argument("--abort-pipeline-down-s", type=float, default=60.0)
    ap.add_argument("--abort-heap-fraction", type=float, default=0.9)
    ap.add_argument("--verify", action=argparse.BooleanOptionalAction, default=True)
    ap.add_argument("--verify-wait", type=float, default=600)
    ap.add_argument("--verify-settle", type=float, default=60)
    ap.add_argument("--docker", action=argparse.BooleanOptionalAction, default=True,
                    help="Docker 프로젝트 확인 · 자원 표본(--no-docker는 시험용 가짜 서버에서만)")
    ap.add_argument("--label", default="dev-default", help="설정 이름(예 dev-default, srv206-poll5000-w4)")
    ap.add_argument("--note", default="")
    ap.add_argument("--run-id", help="실행 ID(기본 qa901-<UTC 시각>)")
    ap.add_argument("--out", help="결과 폴더(기본 bench/results/QA-901/<실행ID>, git 추적 안 함)")
    ap.add_argument("--dry-run", action="store_true")
    return ap


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    try:
        rates = parse_rates(args.rates)
        plans = {r: plan_generators(r, args.lines_per_device, args.max_rate_per_generator, args.generators)
                 for r in rates}
    except PlanError as e:
        print(f"[step] {e}", file=sys.stderr)
        return 2
    run_id = args.run_id or "qa901-" + time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    out = pathlib.Path(args.out) if args.out else REPO / "bench" / "results" / "QA-901" / run_id

    if args.dry_run:
        for r, gens in plans.items():
            print(f"rate={r}: devices={sum(g['devices'] for g in gens)} generators={len(gens)}")
            for g in gens:
                print("  " + " ".join(load_cmd(args, run_id, r, g, out / f"step-{r:06d}" / f"gen-{g['index']:02d}")))
        return 0

    try:
        check_fresh_run(out, run_id, lambda: stored_rows_for_run(args, run_id))
    except PlanError as e:
        print(f"[step] 시작 거부: {e}", file=sys.stderr)
        return 2

    ms = None
    containers = []
    if args.docker:
        try:
            check_project(args.project, [args.ingest, args.store_api, args.clickhouse], project_ports(args.project))
            containers = container_settings(args.project)
        except (PlanError, OSError, subprocess.SubprocessError) as e:
            print(f"[step] 시작 거부: {e}", file=sys.stderr)
            return 2
        sys.path.insert(0, str(BENCH / "scale"))
        import measure_scale as ms  # noqa: E402  bench/scale의 Docker 표본(snapshot · observe)을 그대로 쓴다
    else:
        print("[step] --no-docker: 프로젝트 확인 · 자원 표본 없이 실행(시험용)", flush=True)

    out.mkdir(parents=True, exist_ok=True)
    meta = {"run_id": run_id, "label": args.label, "note": args.note, "started": iso(time.time()),
            "requirement": "QA-901", "host": host_info(), "containers": containers,
            "args": {k: v for k, v in vars(args).items() if k not in ("ch_password",)},
            "data": {"generator": "bench/queue/load.py 합성 줄(원문 없음)", "line_bytes": args.line_bytes,
                     "lines_per_device": args.lines_per_device}}
    if args.docker:
        try:
            meta["docker_info"] = json.loads(docker(["info", "--format", "{{json .}}"]))
            meta["docker_info"] = {k: meta["docker_info"].get(k) for k in ("ServerVersion", "NCPU", "MemTotal",
                                                                            "OperatingSystem", "KernelVersion")}
        except (OSError, subprocess.SubprocessError, ValueError):
            meta["docker_info"] = None
    write_json(out / "meta.json", meta)

    children = Children()

    def on_signal(signum, _frame):
        print(f"[step] signal {signum}: 하위 프로세스 정리", flush=True)
        children.stop_all(grace=10)
        sys.exit(130)

    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)
    results = []
    try:
        for i, r in enumerate(rates):
            results.append(run_step(args, run_id, r, out, children, ms))
            if results[-1].get("aborted"):
                print("[step] 중단 조건이 선 단계 뒤로는 더 올리지 않는다", flush=True)
                break
            if i + 1 < len(rates):
                time.sleep(args.settle)
    finally:
        children.stop_all(grace=10)
    meta["finished"] = iso(time.time())
    meta["steps"] = [r["rate"] for r in results]
    write_json(out / "meta.json", meta)
    print(f"[step] done -> {out}  (판정: python bench/throughput/judge.py {out})", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
