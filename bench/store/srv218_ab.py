"""SRV-218 local A/B runner (bench/store/srv218_ab.py).
Repo root is derived from this file; env file = --env-file for the oht-dist compose project (default infra/dist/s.env or SRV218_ENV_FILE). Re-reads the same Kafka backlog with a fresh consumer group per config and measures
store throughput, INSERT latency split, batch rows, container CPU/mem and ClickHouse query_log for the window.
Usage: python -X utf8 ab.py <config-name> [<config-name> ...]   (names from CONFIGS)   results -> ab-results.jsonl
"""
import json, os, re, subprocess, sys, time, urllib.request, pathlib, datetime

HERE = pathlib.Path(__file__).resolve().parent
REPO = str(HERE.parents[1])
ENVFILE = os.environ.get("SRV218_ENV_FILE", f"{REPO}/infra/dist/s.env")
PROJECT = os.environ.get("SRV218_PROJECT", "oht-dist")
COMPOSE = ["docker", "compose", "--env-file", ENVFILE, "-p", PROJECT,
           "-f", f"{REPO}/infra/compose.dist.yml", "-f", f"{REPO}/infra/compose.dist.rust.yml", "-f", str(HERE / "srv218-run.yml")]
METRICS = "http://127.0.0.1:18688/actuator/prometheus"
READY = "http://127.0.0.1:18688/actuator/health/readiness"
WARMUP = int(os.environ.get("SRV218_WARMUP", "40"))
MEASURE = int(os.environ.get("SRV218_MEASURE", "180"))
IMAGE = os.environ.get("SRV218_IMAGE", "oht-store-rs:srv218")

CONFIGS = {
    # name: (writers, poll, partition_fetch_bytes, budget_mib, mem_limit, linger_ms)
    "A-w4-p3000":        (4, 3000, 262144, 896, "1280m", 0),
    "B-w8-p3000":        (8, 3000, 262144, 896, "1280m", 0),
    "C-w12-p3000":       (12, 3000, 262144, 896, "1280m", 0),
    "D-w12-p6000":       (12, 6000, 262144, 896, "1280m", 0),
    "E-w12-p6000-f512k": (12, 6000, 524288, 1434, "2048m", 0),
    "F-w8-p6000":        (8, 6000, 262144, 896, "1280m", 0),
    # same as A but ClickHouse reached through the host-published port (Docker Desktop port forwarding), like S -> D did
    "A-hostport":        (4, 3000, 262144, 896, "1280m", 0),
    "C-hostport":        (12, 3000, 262144, 896, "1280m", 0),
}
CH_URL = {"A-hostport": "http://host.docker.internal:18623", "C-hostport": "http://host.docker.internal:18623"}

def sh(cmd, env=None, check=True, quiet=False):
    e = dict(os.environ); e["MSYS_NO_PATHCONV"] = "1"
    if env: e.update(env)
    r = subprocess.run(cmd, capture_output=True, text=True, env=e, encoding="utf-8", errors="replace")
    if check and r.returncode != 0:
        raise SystemExit(f"command failed ({r.returncode}): {' '.join(cmd)}\n{r.stdout}\n{r.stderr}")
    if not quiet and r.stdout.strip():
        print(r.stdout.strip()[-800:])
    return r.stdout

def metrics():
    with urllib.request.urlopen(METRICS, timeout=10) as r:
        text = r.read().decode()
    out = {}
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        m = re.match(r'^(\w+)(?:\{(.*?)\})?\s+([^\s]+)', line)
        if not m:
            continue
        name, labels, value = m.groups()
        try:
            v = float(value)
        except ValueError:
            continue
        out[(name, labels or "")] = v
    return out

def pick(ms, name, **labels):
    tot = 0.0
    for (n, l), v in ms.items():
        if n == name and all(f'{k}="{x}"' in l for k, x in labels.items()):
            tot += v
    return tot

def stats(names):
    out = sh(["docker", "stats", "--no-stream", "--format", "{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}"] + names, quiet=True)
    res = {}
    for line in out.splitlines():
        parts = line.split("\t")
        if len(parts) < 3: continue
        cpu = float(parts[1].rstrip("%"))
        mem = parts[2].split("/")[0].strip()
        num = float(re.sub(r"[^0-9.]", "", mem)); unit = re.sub(r"[0-9.]", "", mem)
        mib = num * {"MiB": 1, "GiB": 1024, "KiB": 1/1024, "B": 1/1048576}.get(unit, 1)
        res[parts[0]] = (cpu, mib)
    return res

def ch(sql):
    return sh(["docker", "exec", f"{PROJECT}-clickhouse-1", "clickhouse-client", "-u", "oht", "--password", "oht_local_dev", "-q", sql], quiet=True)

def wait_ready(timeout=120):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            with urllib.request.urlopen(READY, timeout=3) as r:
                if r.status == 200:
                    return True
        except Exception:
            pass
        time.sleep(2)
    return False

def run(name):
    writers, poll, pfb, budget, mem, linger = CONFIGS[name]
    group = f"srv218-{name.lower()}-{datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None).strftime('%H%M%S')}"
    env = {"SRV218_IMAGE": IMAGE, "SRV218_GROUP": group, "SRV218_WRITERS": str(writers), "SRV218_POLL": str(poll),
           "SRV218_PFB": str(pfb), "SRV218_BUDGET": str(budget), "SRV218_MEM": mem, "SRV218_LINGER": str(linger),
           "SRV218_CH_URL": CH_URL.get(name, "http://clickhouse:8123")}
    print(f"\n=== {name}: writers={writers} poll={poll} pfb={pfb} budget={budget} mem={mem} group={group}")
    sh(COMPOSE + ["up", "-d", "--no-deps", "--force-recreate", "store"], env=env)
    if not wait_ready():
        raise SystemExit("store not ready")
    # wait until it actually consumes
    t0 = time.time()
    while time.time() - t0 < 60 and pick(metrics(), "oht_pipeline_records_total") < 1000:
        time.sleep(2)
    print(f"consuming after {time.time()-t0:.0f}s; warmup {WARMUP}s")
    time.sleep(WARMUP)
    names = [f"{PROJECT}-store-1", f"{PROJECT}-clickhouse-1", f"{PROJECT}-kafka-1"]
    m0 = metrics(); t_start = time.time(); ch_start = datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)
    samples = []
    while time.time() - t_start < MEASURE:
        samples.append(stats(names))
        time.sleep(max(0, 5 - 2))
    m1 = metrics(); t_end = time.time(); ch_end = datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)
    dt = t_end - t_start
    d = lambda n, **l: pick(m1, n, **l) - pick(m0, n, **l)
    rec = d("oht_pipeline_records_total")
    ins_n = d("oht_store_insert_seconds_count", result="ok"); ins_s = d("oht_store_insert_seconds_sum", result="ok")
    w_n = d("oht_store_insert_phase_seconds_count", phase="write"); w_s = d("oht_store_insert_phase_seconds_sum", phase="write")
    e_n = d("oht_store_insert_phase_seconds_count", phase="end"); e_s = d("oht_store_insert_phase_seconds_sum", phase="end")
    rows_n = d("oht_store_batch_rows_count"); rows_s = d("oht_store_batch_rows_sum")
    fail = d("oht_store_insert_seconds_count", result="failed")
    busy = [pick(x, "oht_store_writers_busy") for x in (m0, m1)]
    def agg(container, idx):
        vals = [s[container][idx] for s in samples if container in s]
        return (sum(vals)/len(vals), max(vals)) if vals else (None, None)
    st_cpu, ch_cpu, kf_cpu = agg(names[0], 0), agg(names[1], 0), agg(names[2], 0)
    st_mem, ch_mem = agg(names[0], 1), agg(names[1], 1)
    q = ch(f"SELECT count(), round(avg(written_rows)), round(avg(query_duration_ms)), round(quantile(0.95)(query_duration_ms)), "
           f"round(avg(ProfileEvents['NetworkReceiveElapsedMicroseconds'])/1000,1), round(avg(ProfileEvents['OSCPUVirtualTimeMicroseconds'])/1000), "
           f"round(sum(written_rows)/{dt:.0f}) FROM system.query_log WHERE type='QueryFinish' AND query_kind='Insert' AND has(tables,'oht.logs_v2') "
           f"AND event_time BETWEEN '{ch_start:%Y-%m-%d %H:%M:%S}' AND '{ch_end:%Y-%m-%d %H:%M:%S}' FORMAT TSV").strip()
    res = {"config": name, "writers": writers, "poll": poll, "partition_fetch_bytes": pfb, "mem_limit": mem, "group": group, "image": IMAGE, "ch_url": CH_URL.get(name, "http://clickhouse:8123"),
           "window_s": round(dt), "records_per_s": round(rec/dt), "inserts_per_s": round(ins_n/dt, 2),
           "insert_avg_s": round(ins_s/ins_n, 3) if ins_n else None,
           "phase_write_avg_s": round(w_s/w_n, 3) if w_n else None, "phase_end_avg_s": round(e_s/e_n, 3) if e_n else None,
           "batch_rows_avg": round(rows_s/rows_n) if rows_n else None, "insert_failed": fail, "writers_busy_samples": busy,
           "store_cpu_cores_avg_max": [round(st_cpu[0]/100, 2) if st_cpu[0] is not None else None, round(st_cpu[1]/100, 2) if st_cpu[1] is not None else None],
           "store_mem_mib_avg_max": [round(st_mem[0]) if st_mem[0] is not None else None, round(st_mem[1]) if st_mem[1] is not None else None],
           "clickhouse_cpu_cores_avg_max": [round(ch_cpu[0]/100, 2) if ch_cpu[0] is not None else None, round(ch_cpu[1]/100, 2) if ch_cpu[1] is not None else None],
           "clickhouse_mem_mib_avg_max": [round(ch_mem[0]) if ch_mem[0] is not None else None, round(ch_mem[1]) if ch_mem[1] is not None else None],
           "kafka_cpu_cores_avg_max": [round(kf_cpu[0]/100, 2) if kf_cpu[0] is not None else None, round(kf_cpu[1]/100, 2) if kf_cpu[1] is not None else None],
           "ch_query_log(n,rows,ms_avg,ms_p95,net_rx_ms,cpu_ms,rows_per_s)": q,
           "restarts": sh(["docker", "inspect", names[0], "--format", "{{.RestartCount}} {{.State.OOMKilled}}"], quiet=True).strip(),
           "at": ch_start.isoformat() + "Z"}
    print(json.dumps(res, ensure_ascii=False, indent=1))
    with open(HERE / "results" / "srv218-ab.jsonl", "a", encoding="utf-8") as f:
        f.write(json.dumps(res, ensure_ascii=False) + "\n")
    return res

if __name__ == "__main__":
    for n in sys.argv[1:]:
        run(n)
