"""STO-408 DB-only INSERT/merge comparison of oht.logs_v2 storage settings on synthetic rows.

Starts its own ClickHouse container (dbio-bench-ch, volume dbio-bench-ch-data, port 19623) and never touches other stacks.
Rows are generated inside ClickHouse; no file under data/ is read. Excludes HTTP, input parsing, Spring and Kafka.

  python bench/store/compare_storage_settings.py --start --gen 2496000 --variants base,combo:compact+parse64+no_opt_insert
"""
import argparse
import json
import re
import subprocess
import threading
import time
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
HERE = REPO / "bench/results/STO-408"  # gitignored: configs and raw result lines
IMAGE = "clickhouse/clickhouse-server:26.8.34.13"
NAME = "dbio-bench-ch"
VOLUME = "dbio-bench-ch-data"
PORT = 19623
USER, PASSWORD = "oht", "oht_local_dev"
PARTS = 24
DEVICES_PER_PART = 208

INSERT_COLUMNS = ["schema_version", "device_id", "source", "offset", "log_family", "log_type",
                  "collected_at", "received_at", "event_time", "event_time_source", "level",
                  "event_group", "event_name", "data_input", "parse_status", "parse_error",
                  "raw_input", "shape"]

MERGE_XML = "<clickhouse><merges_mutations_memory_usage_soft_limit>2147483648</merges_mutations_memory_usage_soft_limit></clickhouse>"
PROFILE_XML = ("<clickhouse><profiles><default><max_threads>8</max_threads>"
               "<max_memory_usage>3221225472</max_memory_usage>"
               "<max_bytes_before_external_group_by>268435456</max_bytes_before_external_group_by>"
               "<max_bytes_before_external_sort>268435456</max_bytes_before_external_sort>"
               "</default></profiles></clickhouse>")


def sh(*args, check=True):
    return subprocess.run(list(args), check=check, capture_output=True, text=True)


def q(sql, settings=None, timeout=600):
    params = {"database": "bench"}
    params.update(settings or {})
    url = f"http://127.0.0.1:{PORT}/?" + "&".join(f"{k}={urllib.request.quote(str(v))}" for k, v in params.items())
    # Reads/system queries retry on server memory pressure (Code 241). INSERTs never retry.
    read_only = sql.lstrip().upper().startswith(("SELECT", "SYSTEM"))
    for attempt in range(12 if read_only else 1):
        req = urllib.request.Request(url, data=sql.encode(), method="POST",
                                     headers={"X-ClickHouse-User": USER, "X-ClickHouse-Key": PASSWORD})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read().decode()
        except urllib.error.HTTPError as e:
            body = e.read().decode(errors="replace")
            if not read_only or "Code: 241" not in body or attempt == 11:
                raise urllib.error.HTTPError(e.url, e.code, body[:300], e.headers, None)
            time.sleep(5)


def qj(sql):
    out = q(sql + " FORMAT JSONEachRow")
    return [json.loads(line) for line in out.splitlines() if line.strip()]


def start(memory="6g"):
    HERE.mkdir(parents=True, exist_ok=True)
    if sh("docker", "ps", "-a", "--filter", f"name=^{NAME}$", "--format", "{{.Names}}").stdout.strip():
        sh("docker", "rm", "-f", NAME)
    conf = HERE / "conf"
    conf.mkdir(exist_ok=True)
    (conf / "merge.xml").write_text(MERGE_XML)
    (conf / "profile.xml").write_text(PROFILE_XML)
    sh("docker", "create", "--name", NAME, "--memory", memory, "--ulimit", "nofile=262144:262144",
       "-p", f"127.0.0.1:{PORT}:8123", "-v", f"{VOLUME}:/var/lib/clickhouse",
       "-e", f"CLICKHOUSE_USER={USER}", "-e", f"CLICKHOUSE_PASSWORD={PASSWORD}",
       "-e", "CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=0", IMAGE)
    sh("docker", "cp", str(REPO / "infra/clickhouse/config.d/logging.xml"),
       f"{NAME}:/etc/clickhouse-server/config.d/zz-oht-logging.xml")
    sh("docker", "cp", str(conf / "merge.xml"), f"{NAME}:/etc/clickhouse-server/config.d/zz-merge.xml")
    sh("docker", "cp", str(conf / "profile.xml"), f"{NAME}:/etc/clickhouse-server/users.d/zz-profile.xml")
    sh("docker", "start", NAME)
    for _ in range(120):
        try:
            if q("SELECT 1", {"database": "default"}).strip() == "1":
                break
        except Exception:
            time.sleep(1)
    q("CREATE DATABASE IF NOT EXISTS bench", {"database": "default"})


def gen_source(rows):
    per_part = rows // PARTS
    q("DROP TABLE IF EXISTS src SYNC")
    q("""CREATE TABLE src (id UInt64, schema_version UInt8, device_id LowCardinality(String), source String,
        `offset` UInt64, log_family LowCardinality(String), log_type LowCardinality(String),
        collected_at DateTime64(6,'UTC'), received_at DateTime64(3,'UTC'), event_time DateTime64(3,'UTC'),
        event_time_source LowCardinality(String), level LowCardinality(String), event_group LowCardinality(String),
        event_name LowCardinality(String), parse_status LowCardinality(String), parse_error String,
        shape LowCardinality(String), raw_input String, data_input String) ENGINE = MergeTree ORDER BY id""")
    words = "['unit','move','load','unload','sensor','check','wait','ack','retry','done','start','stop','port','rail','node','route','speed','error','timeout','power']"
    # Key j of type t -> synthetic path id ki = (t*17 + j*31) % 270. ki%10=5 nested, ki%4 picks the value type.
    sql = f"""
    INSERT INTO src
    SELECT n, 1, device_id, source, seq * 640, log_family, log_type,
           fromUnixTimestamp64Micro(ms * 1000 + 1500, 'UTC'), fromUnixTimestamp64Milli(ms + 50, 'UTC'),
           fromUnixTimestamp64Milli(ms, 'UTC'), 'raw', level, event_group, event_name, 'VALID', '', shape,
           concat('{{"time":"', iso, '","lvl":"', level, '","grp":"', event_group, '","ev":"', event_name,
                  '","data":', data_input, '}}'),
           data_input
    FROM (
      SELECT number AS n,
        intDiv(n, {per_part}) AS p, n % {per_part} AS k,
        p + {PARTS} * (k % {DEVICES_PER_PART}) AS dev, intDiv(k, {DEVICES_PER_PART}) AS seq,
        cityHash64(dev, seq) AS h, toUInt32(h % 1000) AS hm,
        toUInt32(multiIf(hm < 300, hm % 5, hm < 700, 5 + hm % 15, 20 + hm % 40)) AS t,
        concat('SYN-', leftPad(toString(dev), 4, '0')) AS device_id,
        if(t % 3 = 0, 'SideLogger', 'MainLogger') AS log_family,
        concat('L', toString(t % 9)) AS log_type,
        leftPad(toString(intDiv(seq, 3000) % 24), 2, '0') AS hh,
        concat('run-syn/', device_id, '/', log_family, '/',
               if(t % 3 = 0, concat(log_type, '_20300101_', hh, '.jsonl'),
                  concat(log_type, '/20300101_', hh, '_', log_type, '.jsonl'))) AS source,
        if(t % 20 = 7, 'ALM', concat('G', toString(t % 12))) AS event_group,
        if(t % 20 = 7, 'ALARM', concat('E', toString(t))) AS event_name,
        multiIf(h % 100 < 2, 'ERROR', h % 100 < 7, 'WARN', 'INFO') AS level,
        toInt64(1893456000000 + seq * 700 + dev % 700) AS ms,
        concat(formatDateTime(fromUnixTimestamp64Milli(ms, 'UTC'), '%Y-%m-%dT%H:%i:%S', 'UTC'), '.',
               leftPad(toString(ms % 1000), 3, '0'), 'Z') AS iso,
        concat('{{"time":,"lvl":,"grp":,"ev":,"data":{{#', toString(t), '}}') AS shape,
        5 + t % 9 AS kc,
        arrayStringConcat(arrayMap(j -> concat('"k', toString((t * 17 + j * 31) % 270), '":',
            multiIf(((t * 17 + j * 31) % 270) % 10 = 5,
                      concat('{{"a":', toString(cityHash64(seq % 40, j) % 50), ',"b":"x', toString(j), '"}}'),
                    ((t * 17 + j * 31) % 270) % 4 = 0,
                      concat('"s', toString(cityHash64(dev % 97, seq % 13, j) % 50), '"'),
                    ((t * 17 + j * 31) % 270) % 4 = 1, toString(cityHash64(dev % 7, seq % 60, j) % 300),
                    ((t * 17 + j * 31) % 270) % 4 = 2, toString(round((cityHash64(dev % 7, seq % 60, j) % 500) / 10, 1)),
                    if(cityHash64(seq % 30, j) % 2 = 0, 'true', 'false'))), range(kc)), ',') AS body,
        h % 100 >= 96 AS failed,
        concat('"mth":"M', toString(t % 30), '"',
          if(failed, concat(',"result":"fail","err":"E', toString(h % 300), ' timeout at unit ', toString(dev % 50), '"'),
             if(t % 2 = 0, ',"result":"ok"', '')),
          if(t % 4 = 0, concat(',"carrier_id":"CARRIER-', leftPad(toString(h % 997), 4, '0'), '"'), ''),
          if(t % 5 = 0, concat(',"port_id":"P', toString(h % 400), '"'), ''),
          if(t % 2 = 0, concat(',"node":', toString(h % 5000)), ''),
          if(t % 20 = 7, concat(',"code":', toString(h % 900), ',"name":"ALARM_', toString(h % 900), '"'), ''),
          if(t % 6 = 1, concat(',"reason":"reason ', toString(h % 40), '"'), '')) AS promoted,
        arrayStringConcat(arrayMap(i -> concat({words}[1 + cityHash64(t, seq % 25, i) % 20],
            toString(cityHash64(t, seq % 25, i, 1) % 20)), range(3 + t % 3)), ' ') AS msg,
        concat('{{', promoted, if(t % 3 = 0, concat(',"msg":"', msg, '"'), ''), ',', body, '}}') AS data_input
      FROM numbers({per_part * PARTS})
    )"""
    q(sql, {"max_threads": 16, "max_memory_usage": 0, "max_insert_threads": 4}, timeout=1800)
    return per_part * PARTS


# ---------- DDL variants ----------

def base_ddl():
    text = (REPO / "infra/clickhouse/init/002-native-search.sql").read_text(encoding="utf-8")
    start_i = text.index("CREATE TABLE IF NOT EXISTS oht.logs_v2")
    end_marker = "ORDER BY (device_id, source, `offset`);"
    end_i = text.index(end_marker, start_i) + len(end_marker) - 1
    ddl = text[start_i:end_i]
    ddl = re.sub(r"--[^\n]*", "", ddl)
    return ddl


# Columns the app could send already computed (it parses data_input anyway), instead of MATERIALIZED SQL that
# re-parses data_input per column. raw_bytes replaces sending raw_input at all.
PRECOMPUTED = ["raw_bytes", "logger", "type", "method", "result", "is_error", "err_text", "reason", "carrier_id",
               "port_id", "node", "alarm_code", "alarm_name", "search_text"]


def split_columns(ddl):
    """Top-level items of the CREATE TABLE column list (commas outside parentheses and quotes)."""
    start = ddl.index("(")
    depth, quote, items, cur = 0, None, [], []
    i = start + 1
    while i < len(ddl):
        ch = ddl[i]
        if quote:
            cur.append(ch)
            if ch == "\\":
                cur.append(ddl[i + 1]); i += 2; continue
            if ch == quote:
                quote = None
        elif ch in "'`":
            quote = ch; cur.append(ch)
        elif ch == "(":
            depth += 1; cur.append(ch)
        elif ch == ")":
            if depth == 0:
                items.append("".join(cur).strip())
                return ddl[:start + 1], items, ddl[i:]
            depth -= 1; cur.append(ch)
        elif ch == "," and depth == 0:
            items.append("".join(cur).strip()); cur = []
        else:
            cur.append(ch)
        i += 1
    raise ValueError("unbalanced DDL")


def precompute(ddl):
    """Return (ddl with plain PRECOMPUTED columns and no raw_input, {name: sql expression})."""
    head, items, tail = split_columns(ddl)
    out, exprs = [], {}
    for item in items:
        name = item.split()[0]
        if name == "raw_input":
            continue
        if name in PRECOMPUTED and " MATERIALIZED " in item:
            col_type, expr = item[len(name):].split(" MATERIALIZED ", 1)
            codec = ""
            m = re.search(r"\s+(CODEC\(.*\))\s*$", expr, flags=re.S)
            if m:
                codec, expr = " " + m.group(1), expr[:m.start()]
            exprs[name] = expr.strip()
            out.append(f"{name} {col_type.strip()}{codec}")
        else:
            out.append(item)
    assert sorted(exprs) == sorted(PRECOMPUTED), sorted(exprs)
    return head + "\n    " + ",\n    ".join(out) + "\n" + tail, exprs


def ddl_for(variant, table):
    ddl = base_ddl().replace("CREATE TABLE IF NOT EXISTS oht.logs_v2", f"CREATE TABLE bench.{table}")
    mods = set(variant.get("ddl", []))
    if "no_textidx" in mods:
        ddl = re.sub(r"\n\s*INDEX \w+ \w+ TYPE text\([^\n]*", "", ddl)
    if "no_search_text" in mods:
        ddl = re.sub(r"\n\s*search_text String MATERIALIZED.*?CODEC\(ZSTD\(3\)\),", "", ddl, flags=re.S)
        ddl = re.sub(r"\n\s*INDEX st_ng3[^\n]*", "", ddl)
    if "json_string" in mods:
        ddl = re.sub(r"data JSON\(SKIP.*?\)\),", "data String MATERIALIZED data_input CODEC(ZSTD(3)),", ddl, flags=re.S)
    if "precomputed" in mods:
        ddl, _ = precompute(ddl)
    for m in mods:
        if m.startswith("json_paths"):
            n = int(m[len("json_paths"):])
            ddl = ddl.replace("JSON(SKIP mth", f"JSON(max_dynamic_paths={n}, SKIP mth")
    settings = dict(variant.get("table_settings", {}))
    if settings:
        ddl += " SETTINGS " + ", ".join(f"{k} = {v}" for k, v in settings.items())
    return ddl


# ---------- run ----------

class Sampler(threading.Thread):
    def __init__(self, table):
        super().__init__(daemon=True)
        self.table, self.stop, self.mem_max, self.parts_max, self.merges_max = table, False, 0, 0, 0
        self.series, self.rows_done, self.t0, self._last = [], 0, time.perf_counter(), 0.0

    def run(self):
        while not self.stop:
            try:
                r = qj(f"""SELECT (SELECT value FROM system.metrics WHERE metric='MemoryTracking') m,
                    (SELECT count() FROM system.parts WHERE active AND database='bench' AND table='{self.table}') p,
                    (SELECT count() FROM system.merges WHERE database='bench' AND table='{self.table}') g""")[0]
                self.mem_max = max(self.mem_max, int(r["m"]))
                self.parts_max = max(self.parts_max, int(r["p"]))
                self.merges_max = max(self.merges_max, int(r["g"]))
                now = time.perf_counter() - self.t0
                if now - self._last >= 5:
                    self._last = now
                    self.series.append([round(now, 1), self.rows_done, int(r["p"]), int(r["g"]), round(int(r["m"]) / 2**30, 2)])
            except Exception:
                pass
            time.sleep(0.5)


def run_variant(variant, rows, batch, concurrency, settle_s=30, tag="", window_s=180):
    table = f"t_{variant['name']}_{uuid.uuid4().hex[:6]}"
    run_id = f"dbio-{table}"
    q(ddl_for(variant, table))
    source, columns = "src", INSERT_COLUMNS
    if "precomputed" in variant.get("ddl", []):
        source, columns = "src_pre", [c for c in INSERT_COLUMNS if c != "raw_input"] + PRECOMPUTED
        have = q("SELECT count() FROM system.tables WHERE database='bench' AND name='src_pre'").strip() == "1"
        if not have or q("SELECT count() FROM src_pre").strip() != q("SELECT count() FROM src").strip():
            _, exprs = precompute(base_ddl())
            q("DROP TABLE IF EXISTS src_pre SYNC")
            q("CREATE TABLE src_pre ENGINE = MergeTree ORDER BY id AS SELECT *, "
              + ", ".join(f"{e} AS {n}" for n, e in exprs.items()) + " FROM src",
              {"max_threads": 16, "max_memory_usage": 0}, timeout=1800)
    cols = ", ".join(f"`{c}`" for c in columns)
    per_part = rows // PARTS
    batches = []
    for b in range(0, per_part, batch):
        for p in range(PARTS):
            lo = p * per_part + b
            hi = p * per_part + min(b + batch, per_part)
            batches.append((lo, hi))
    settings = {"max_threads": 1, "max_insert_threads": 1, "async_insert": 0, "log_comment": run_id}
    settings.update(variant.get("query_settings", {}))
    sampler = Sampler(table)
    sampler.start()
    lat, errors = [], []

    def one(rng):
        lo, hi = rng
        t = time.perf_counter()
        try:
            q(f"INSERT INTO {table} ({cols}) SELECT {cols} FROM {source} WHERE id >= {lo} AND id < {hi}", settings, timeout=120)
        except urllib.error.HTTPError as e:  # keep going, record
            errors.append(str(e.msg)[:200])
        except Exception as e:
            errors.append(str(e)[:200])
        lat.append(time.perf_counter() - t)
        with lock:
            sampler.rows_done += hi - lo

    lock = threading.Lock()
    t0 = time.perf_counter()
    sampler.t0 = t0
    with ThreadPoolExecutor(concurrency) as ex:
        list(ex.map(one, batches))
    t_insert = time.perf_counter() - t0
    idle_since, t_settle = None, None
    deadline = time.perf_counter() + window_s
    while True:
        try:
            n = int(q(f"SELECT count() FROM system.merges WHERE database='bench' AND table='{table}'").strip())
        except Exception:
            n = 1  # monitoring query failed under memory pressure: treat as still merging
        now = time.perf_counter()
        if n == 0:
            idle_since = idle_since or now
            if now - idle_since >= settle_s:
                t_settle = idle_since - t0
                break
        else:
            idle_since = None
        if now >= deadline:
            break
        time.sleep(1)
    t_observed = time.perf_counter() - t0
    sampler.stop = True
    sampler.join()
    for _ in range(10):
        try:
            q("SYSTEM FLUSH LOGS")
            break
        except Exception:
            time.sleep(3)
    ins = qj(f"""SELECT count() n, sum(written_rows) rows, max(memory_usage) mem_max, avg(memory_usage) mem_avg,
        quantile(0.5)(query_duration_ms) p50_ms, quantile(0.95)(query_duration_ms) p95_ms,
        sum(ProfileEvents['UserTimeMicroseconds'])/1e6 user_s, sum(ProfileEvents['SystemTimeMicroseconds'])/1e6 sys_s,
        sum(ProfileEvents['OSCPUWaitMicroseconds'])/1e6 cpuwait_s,
        sum(ProfileEvents['DiskWriteElapsedMicroseconds'])/1e6 diskwrite_s,
        sum(ProfileEvents['OSWriteBytes']) os_write_bytes,
        sum(ProfileEvents['MergeTreeDataWriterCompressedBytes']) compressed_bytes,
        sum(ProfileEvents['MergeTreeDataWriterMergingBlocksMicroseconds'])/1e6 merging_blocks_s,
        sum(ProfileEvents['MergeTreeDataWriterSkipIndicesCalculationMicroseconds'])/1e6 skipidx_s,
        sum(ProfileEvents['IOBufferAllocBytes']) iobuf_bytes
        FROM system.query_log WHERE type='QueryFinish' AND query_kind='Insert' AND log_comment='{run_id}'""")[0]
    ins_err = int(q(f"SELECT count() FROM system.query_log WHERE type='ExceptionWhileProcessing' AND log_comment='{run_id}'").strip())
    mg = qj(f"""SELECT countIf(event_type='MergeParts' AND error=0) merges_ok, countIf(event_type='MergeParts' AND error!=0) merges_fail,
        groupUniqArrayIf(errorCodeToName(error), event_type='MergeParts' AND error!=0) merge_errors,
        sumIf(duration_ms, event_type='MergeParts' AND error=0)/1e3 merge_ok_s, sumIf(duration_ms, event_type='MergeParts' AND error!=0)/1e3 merge_fail_s,
        maxIf(peak_memory_usage, event_type='MergeParts') merge_peak_mem,
        sumIf(ProfileEvents['UserTimeMicroseconds'], event_type='MergeParts')/1e6 merge_user_s,
        countIf(event_type='NewPart') new_parts, groupUniqArrayIf(part_type, event_type='NewPart') new_part_types
        FROM system.part_log WHERE database='bench' AND table='{table}'""")[0]
    fin = qj(f"""SELECT count() parts, sum(rows) phys_rows, sum(bytes_on_disk) bytes_on_disk,
        sum(data_uncompressed_bytes) uncompressed, groupUniqArray(part_type) part_types
        FROM system.parts WHERE active AND database='bench' AND table='{table}'""")[0]
    fin["final_rows"] = int(q(f"SELECT count() FROM {table} FINAL").strip())
    if "json_string" not in variant.get("ddl", []):
        # Synthetic identities are unique (phys_rows == final_rows is checked), so no FINAL: streaming read, low memory.
        try:
            fin["data_checksum"] = q(f"SELECT sum(cityHash64(device_id, source, `offset`, toJSONString(data))) FROM {table}").strip()
        except Exception as e:
            fin["data_checksum"] = "error: " + str(getattr(e, "msg", e))[:120]
    fin["checksum"] = q(f"""SELECT sum(cityHash64(device_id, source, `offset`, shape, method, ifNull(err_text,''),
        ifNull(carrier_id,''), is_error, type, logger, raw_bytes)) FROM {table} FINAL""").strip()
    files = sh("docker", "exec", NAME, "sh", "-c",
               f"p=$(clickhouse-client --user {USER} --password {PASSWORD} -q \"SELECT path FROM system.parts WHERE active AND database='bench' AND table='{table}' ORDER BY rows DESC LIMIT 1\"); ls $p | wc -l",
               check=False).stdout.strip()
    result = {
        "variant": variant["name"], "tag": tag, "table": table, "rows": rows, "batch": batch, "concurrency": concurrency,
        "insert_wall_s": round(t_insert, 3), "settle_wall_s": round(t_settle, 3) if t_settle else None,
        "settled": t_settle is not None, "observed_s": round(t_observed, 1), "window_s": window_s,
        "rows_per_s_insert": round(rows / t_insert), "client_lat_p50_s": round(sorted(lat)[len(lat) // 2], 3),
        "client_lat_p95_s": round(sorted(lat)[int(len(lat) * 0.95)], 3), "insert_errors": len(errors) + 0,
        "insert_exceptions_logged": ins_err, "error_samples": errors[:3],
        "mem_tracking_max": sampler.mem_max, "parts_max": sampler.parts_max, "merges_concurrent_max": sampler.merges_max,
        "files_in_largest_part": files, "series": sampler.series, **{f"ins_{k}": v for k, v in ins.items()}, **mg, **fin,
    }
    return result


VARIANTS = {
    "base": {"name": "base"},
    "no_opt_insert": {"name": "no_opt_insert", "query_settings": {"optimize_on_insert": 0}},
    "compact": {"name": "compact", "table_settings": {"min_bytes_for_wide_part": 268435456}},
    "paths64": {"name": "paths64", "ddl": ["json_paths64"]},
    "no_textidx": {"name": "no_textidx", "ddl": ["no_textidx"]},
    "no_search_text": {"name": "no_search_text", "ddl": ["no_search_text"]},
    "json_string": {"name": "json_string", "ddl": ["json_string"]},
    "skipidx_merge_only": {"name": "skipidx_merge_only", "query_settings": {"materialize_skip_indexes_on_insert": 0}},
    "maxmerge20": {"name": "maxmerge20", "table_settings": {"max_parts_to_merge_at_once": 20}},
    "mergecap64": {"name": "mergecap64", "table_settings": {"merge_max_dynamic_subcolumns_in_wide_part": 64}},
    # Type unchanged (no mutation on existing tables): cap paths while parsing on INSERT and when merging.
    "precomputed": {"name": "precomputed", "ddl": ["precomputed"]},
    "parse64": {"name": "parse64", "query_settings": {"max_dynamic_subcolumns_in_json_type_parsing": 64},
                "table_settings": {"merge_max_dynamic_subcolumns_in_wide_part": 64,
                                   "merge_max_dynamic_subcolumns_in_compact_part": 64}},
}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", action="store_true")
    ap.add_argument("--memory", default="6g")
    ap.add_argument("--gen", type=int, default=0)
    ap.add_argument("--variants", default="")
    ap.add_argument("--rows", type=int, default=0)
    ap.add_argument("--batch", type=int, default=26000)
    ap.add_argument("--concurrency", type=int, default=12)
    ap.add_argument("--settle", type=int, default=30)
    ap.add_argument("--window", type=int, default=180)
    ap.add_argument("--tag", default="")
    ap.add_argument("--keep", action="store_true")
    ap.add_argument("--out", default=str(HERE / "results.jsonl"))
    ap.add_argument("--print-ddl", default="")
    a = ap.parse_args()
    Path(a.out).parent.mkdir(parents=True, exist_ok=True)
    if a.print_ddl:
        print(ddl_for(VARIANTS[a.print_ddl], "x"))
        return
    if a.start:
        start(a.memory)
    if a.gen:
        t = time.perf_counter()
        n = gen_source(a.gen)
        print(json.dumps({"generated": n, "s": round(time.perf_counter() - t, 1)}), flush=True)
    rows = a.rows or int(q("SELECT count() FROM src").strip())
    for name in [v for v in a.variants.split(",") if v]:
        spec = dict(VARIANTS.get(name) or {"name": name})
        if name.startswith("combo:"):
            parts = name[len("combo:"):].split("+")
            spec = {"name": "combo_" + "_".join(parts), "ddl": [], "query_settings": {}, "table_settings": {}}
            for p in parts:
                v = VARIANTS[p]
                spec["ddl"] += v.get("ddl", [])
                spec["query_settings"].update(v.get("query_settings", {}))
                spec["table_settings"].update(v.get("table_settings", {}))
        res = run_variant(spec, rows, a.batch, a.concurrency, a.settle, a.tag, a.window)
        with open(a.out, "a", encoding="utf-8") as f:
            f.write(json.dumps(res) + "\n")
        print(json.dumps(res), flush=True)
        if not a.keep:
            q(f"DROP TABLE IF EXISTS {res['table']} SYNC")
        time.sleep(5)


if __name__ == "__main__":
    main()
