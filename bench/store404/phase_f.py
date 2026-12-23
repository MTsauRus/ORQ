"""F단계: 원본 적재 영향. A(원본에 MV 직결) vs B(원본은 그대로, 집계 입력은 별도 표로 분리). 500줄 INSERT(적재 워커 max-poll-records)
를 스레드 여러 개로 최대 속도로 넣어 이 PC에서의 처리량 · 지연을 잰다. 실패 전파 · 재시작 유실도 확인. 가짜 행만 만든다."""
import os, json, statistics, subprocess, threading, time, urllib.error
from lab_guard import restart_container
from harness import run, one, rows
from harness2 import V1b, setup2

out = {}
ctr = [0]; lock = threading.Lock()
def gen(n, devs=21):
    """가짜 행 n개 SQL. 배치 하나 = 장비 21대(파티션 하나 몫) · 서로 다른 offset."""
    with lock:
        base = ctr[0]; ctr[0] += n
    d0 = (base // n) * devs % 1000
    return f"""SELECT 1, concat('S-', leftPad(toString(({d0} + number % {devs}) % 1000), 4, '0')) AS device_id,
        concat('RUN1/', device_id, '/MainLogger/MOT/MOT_1.jsonl') AS source, toUInt64({base} + number) AS `offset`,
        'MainLogger', 'MOT', now64(6), now64(3), now64(3), 'raw', ['INFO','INFO','INFO','WARN','ERROR'][number % 5 + 1],
        'g', 'PASS', '{{"k":1}}', 'VALID', '', repeat('x', 300), now64(3) FROM numbers({n})"""

def blast(tables, threads, secs, batch=500):
    stop = time.time() + secs; lat, errs = [], []
    def w():
        while time.time() < stop:
            sel = gen(batch)
            for t in tables:
                t0 = time.perf_counter()
                try:
                    run(f"INSERT INTO {t} {sel}", "blast"); lat.append(time.perf_counter() - t0)
                except Exception as e:
                    errs.append(str(e)[:120])
    ths = [threading.Thread(target=w) for _ in range(threads)]
    t0 = time.perf_counter()
    for t in ths: t.start()
    for t in ths: t.join()
    el = time.perf_counter() - t0
    lat.sort()
    return {"rows_per_s": round(len(lat) * batch / el / len(tables)), "inserts": len(lat), "p50_ms": round(lat[len(lat) // 2] * 1000, 1),
            "p99_ms": round(lat[int(len(lat) * 0.99)] * 1000, 1), "errors": len(errs), "err_sample": errs[:2]}

def parts(db):
    return int(one(f"SELECT count() FROM system.parts WHERE database = '{db}' AND active"))

# 1) 처리량: 원본만 / A / B(원본 + 별도 입력 표를 따로 최대 속도로)
for threads in (4, 8):
    setup2("exp10n", []); setup2("exp10a", [V1b("exp10a", "v", once=True, opt=True, hw=True, tiebreak=True)])
    setup2("exp10b", [V1b("exp10b", "v", once=True, opt=True, hw=True, tiebreak=True, feed=True)])
    out[f"원본만 · {threads}스레드"] = blast(["exp10n.logs"], threads, 30); out[f"원본만 · {threads}스레드"]["active_parts"] = parts("exp10n")
    out[f"A 원본+MV · {threads}스레드"] = blast(["exp10a.logs"], threads, 30); out[f"A 원본+MV · {threads}스레드"]["active_parts"] = parts("exp10a")
    # B: 원본 쓰기와 집계 입력 쓰기가 같은 서버 CPU를 나눠 쓰는 상태에서 동시에 잰다. 집계 입력은 5,000줄로 다시 묶어 넣는다
    res = {}
    tb = threading.Thread(target=lambda: res.__setitem__("feed", blast(["exp10b.v_feed"], 1, 30, batch=5000)))
    tb.start(); res["raw"] = blast(["exp10b.logs"], threads, 30); tb.join()
    out[f"B 원본 · {threads}스레드 (집계 입력과 동시)"] = res["raw"]
    out[f"B 집계 입력 5,000줄 묶음 · 1스레드 (동시)"] = res["feed"]
    out[f"B active_parts · {threads}스레드"] = parts("exp10b")
    print(threads, json.dumps({k: v for k, v in out.items() if str(threads) in k}, ensure_ascii=False), flush=True)

# 2) 실패 전파: 집계 쪽 MV가 실패하는 줄(가짜 POISON)이 섞인 배치
def poison_case(db, target, label):
    run(f"CREATE TABLE {db}.poison_sink (x UInt8) ENGINE = Null")
    run(f"CREATE MATERIALIZED VIEW {db}.poison_mv TO {db}.poison_sink AS SELECT throwIf(source LIKE '%POISON%', 'poison') AS x FROM {target}")
    before = int(one(f"SELECT count() FROM {db}.logs")), int(one(f"SELECT count() FROM {db}.v_slim"))
    sel = gen(500).replace("'/MainLogger/MOT/MOT_1.jsonl'", "if(number = 250, '/POISON.jsonl', '/MainLogger/MOT/MOT_1.jsonl')")
    tries = []
    for _ in range(3):   # 적재 워커처럼 같은 배치를 다시 시도
        r = {}
        try:
            run(f"INSERT INTO {db}.logs {sel}"); r["원본"] = "ok"
        except Exception:
            r["원본"] = "error"
        if target != f"{db}.logs":
            try:
                run(f"INSERT INTO {target} {sel}"); r["집계 입력"] = "ok"
            except Exception:
                r["집계 입력"] = "error"
        tries.append(r)
    after = int(one(f"SELECT count() FROM {db}.logs")), int(one(f"SELECT count() FROM {db}.v_slim"))
    run(f"DROP VIEW {db}.poison_mv"); run(f"DROP TABLE {db}.poison_sink")
    out[f"실패 전파 {label}"] = {"재시도 3회 결과": tries, "원본 행 증가": after[0] - before[0], "슬림 사본 행 증가": after[1] - before[1]}
    print(label, out[f"실패 전파 {label}"], flush=True)
poison_case("exp10a", "exp10a.logs", "A")
poison_case("exp10b", "exp10b.v_feed", "B")

# 3) 큰 INSERT 도중 서버 재시작: 원본에는 들어가고 사본에는 없는 줄이 생기는가
def wait_up():
    for _ in range(240):
        try:
            one("SELECT 1"); return
        except Exception:
            time.sleep(0.5)
for label, db in (("A", "exp10a"),):
    tag = "CRASH"
    sel = gen(2_000_000).replace("'RUN1/'", f"'{tag}/'") + " SETTINGS max_block_size = 20000, max_insert_threads = 1, max_threads = 1"
    ins = f"INSERT INTO {db}.logs SETTINGS min_insert_block_size_rows = 20000, min_insert_block_size_bytes = 1 {sel}"
    err = []
    def doit():
        try:
            run(ins)
        except Exception as e:
            err.append(type(e).__name__)
    th = threading.Thread(target=doit); th.start(); time.sleep(1.5)
    restart_container(os.environ["CH_CONTAINER"])
    th.join(); wait_up()
    raw_n = int(one(f"SELECT count() FROM {db}.logs FINAL WHERE startsWith(source, '{tag}/')"))
    slim_n = int(one(f"SELECT count() FROM {db}.v_slim FINAL WHERE startsWith(source, '{tag}/')"))
    miss = int(one(f"""SELECT count() FROM (SELECT device_id, source, `offset` FROM {db}.logs FINAL WHERE startsWith(source, '{tag}/')) AS r
                       LEFT ANTI JOIN (SELECT device_id, source, `offset` FROM {db}.v_slim WHERE startsWith(source, '{tag}/')) AS s USING (device_id, source, `offset`)"""))
    res = {"INSERT 결과": err or ["ok"], "원본에 남은 줄": raw_n, "사본에 남은 줄": slim_n, "원본에만 있는 줄": miss}
    run(ins)   # 적재 워커의 재시도
    res["재시도 뒤 원본에만 있는 줄"] = int(one(f"""SELECT count() FROM (SELECT device_id, source, `offset` FROM {db}.logs FINAL WHERE startsWith(source, '{tag}/')) AS r
                       LEFT ANTI JOIN (SELECT device_id, source, `offset` FROM {db}.v_slim WHERE startsWith(source, '{tag}/')) AS s USING (device_id, source, `offset`)"""))
    out[f"INSERT 도중 재시작 {label}"] = res
    print(label, res, flush=True)
json.dump(out, open("phase_f.json", "w"), ensure_ascii=False, indent=1)
print(json.dumps(out, ensure_ascii=False, indent=1))
