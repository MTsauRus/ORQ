"""D단계: v1b 정확성. A단계 시나리오 + 추가 상황(T1~T6) + B단계식 동시성. 가짜 데이터(oht.logs_scale 장비 200대)만 쓴다."""
import os, json, random, subprocess, sys, threading, time
from lab_guard import restart_container
from harness import run, one, rows
from harness2 import V1b, setup2

DB = "exp7"
V = {"v1": V1b(DB, "v1"),
     "v1b": V1b(DB, "v1b", once=True, opt=True, hw=True, tiebreak=True),
     "v1b_nt": V1b(DB, "v1b_nt", once=True, opt=True, hw=True)}
setup2(DB, V.values())
L = f"{DB}.logs"
run(f"INSERT INTO {L} SELECT * FROM oht.logs_scale WHERE device_id < 'S-0200'", "base")
T0 = one(f"SELECT toString(toStartOfMinute(min(event_time))) FROM {L}")
def m(k, n=1):
    return f"event_time >= toDateTime64('{T0}', 3, 'UTC') + INTERVAL {k} MINUTE AND event_time < toDateTime64('{T0}', 3, 'UTC') + INTERVAL {k + n} MINUTE"
def dev(a, b=None):
    return f"device_id BETWEEN 'S-{a:04d}' AND 'S-{(b if b is not None else a):04d}'"
def CUR(c):
    return f"(SELECT * FROM {L} FINAL WHERE {c})"
NOW = "now64(3)"
out = {"steps": []}

def check(name, recompute=True):
    res = {"step": name}
    for n, v in V.items():
        if recompute:
            v.recompute()
        res[n] = v.compare()
    out["steps"].append(res)
    print(json.dumps(res, ensure_ascii=False), flush=True)

def ins(sel):
    run(f"INSERT INTO {L} {sel}", "scen")

check("최초 계산")
# ---- A단계 시나리오 그대로 ----
A = [
    ("S1 재전송", f"SELECT * REPLACE ({NOW} AS received_at, {NOW} AS stored_at) FROM {CUR(dev(0, 19) + ' AND ' + m(10, 5))}"),
    ("S2 지연 도착", f"SELECT * REPLACE (concat(source, '.late') AS source, {NOW} AS received_at, {NOW} AS stored_at) FROM {CUR(dev(100, 109) + ' AND ' + m(20))}"),
    ("S3 레벨 재해석", f"SELECT * REPLACE (if(level = 'INFO', 'ERROR', level) AS level, {NOW} AS stored_at) FROM {CUR(dev(150, 154) + ' AND ' + m(50))}"),
    ("S4 칸 통째 이동", f"SELECT * REPLACE (event_time + INTERVAL 5 MINUTE AS event_time, {NOW} AS stored_at) FROM {CUR(dev(30) + ' AND ' + m(20))}"),
    ("S5 흩어진 줄 -17분", f"SELECT * REPLACE (event_time - INTERVAL 17 MINUTE AS event_time, {NOW} AS stored_at) FROM {CUR(dev(40, 49) + ' AND `offset` % 7 = 0')}"),
    ("S6 되돌리기", f"SELECT * REPLACE (event_time - INTERVAL 5 MINUTE AS event_time, {NOW} AS stored_at) FROM {CUR(dev(30) + ' AND ' + m(25) + ' AND (source, `offset`) IN (SELECT source, `offset` FROM oht.logs_scale WHERE device_id = ' + chr(39) + 'S-0030' + chr(39) + ' AND ' + m(20) + ')')}"),
    ("S7 다시 읽기 + INVALID", f"SELECT * REPLACE (collected_at + INTERVAL 2 HOUR AS collected_at, toDateTime64(collected_at + INTERVAL 2 HOUR, 3, 'UTC') AS event_time, 'collected_at' AS event_time_source, 'INVALID' AS parse_status, '' AS level, {NOW} AS stored_at) FROM {CUR(dev(60, 61) + ' AND ' + m(30))}"),
    ("S9 지연+재해석+재전송 한 INSERT", " UNION ALL ".join([
        f"SELECT * REPLACE (concat(source, '.late2') AS source, {NOW} AS received_at, {NOW} AS stored_at) FROM {CUR(dev(70, 74) + ' AND ' + m(5))}",
        f"SELECT * REPLACE (event_time + INTERVAL 1 MINUTE AS event_time, 'WARN' AS level, {NOW} AS stored_at) FROM {CUR(dev(70, 74) + ' AND ' + m(6))}",
        f"SELECT * REPLACE ({NOW} AS received_at, {NOW} AS stored_at) FROM {CUR(dev(70, 74) + ' AND ' + m(7))}"])),
]
for name, sel in A:
    ins(sel); check(name)

# ---- T1 한 INSERT 블록 안에 같은 식별자 두 번(앞: +3분 WARN, 뒤: +8분 ERROR) ----
ins(f"""SELECT * EXCEPT (ver) REPLACE (if(ver = 0, event_time + INTERVAL 3 MINUTE, event_time + INTERVAL 8 MINUTE) AS event_time,
        if(ver = 0, 'WARN', 'ERROR') AS level, {NOW} AS stored_at) FROM
        (SELECT *, arrayJoin([0, 1]) AS ver FROM {CUR(dev(80) + ' AND ' + m(12))} ORDER BY source, `offset`, ver)
        SETTINGS max_threads = 1, max_insert_threads = 1""")
t1_raw = rows(f"SELECT toString(toStartOfMinute(event_time)), level, count() FROM {L} FINAL WHERE (device_id, source, `offset`) IN (SELECT device_id, source, `offset` FROM oht.logs_scale WHERE {dev(80)} AND {m(12)}) GROUP BY 1, 2")
out["T1 원본이 고른 버전(level별 줄 수)"] = t1_raw
check("T1 같은 블록 안 같은 식별자 두 버전")

# ---- T2 파일 초기화: 같은 source를 처음부터 다시 쓴다(같은 offset, 다른 내용 · 다른 분), 이어서 예전 끝보다 더 길게 ----
src90 = one(f"SELECT any(source) FROM {L} WHERE {dev(90)}")
mx90 = int(one(f"SELECT max(`offset`) FROM {L} WHERE source = '{src90}'"))
ins(f"""SELECT * REPLACE (event_time + INTERVAL 45 MINUTE AS event_time, 'FATAL' AS level, {NOW} AS stored_at)
        FROM {CUR(f"source = '{src90}' AND `offset` < {mx90 // 2}")}""")
check("T2a 파일 초기화 · offset 재사용(앞 절반)")
ins(f"""SELECT * REPLACE (`offset` + {mx90 + 1} AS `offset`, event_time + INTERVAL 50 MINUTE AS event_time, {NOW} AS stored_at)
        FROM {CUR(f"source = '{src90}' AND `offset` < {mx90 // 3}")}""")
check("T2b 초기화 뒤 예전 끝보다 길어짐(새 offset)")

# ---- T3 역순 도착: 새 파일의 뒤쪽부터 세 번에 나눠 도착, 그 뒤 처음 도착분 재해석 ----
base = f"SELECT * REPLACE (concat(source, '.ooo') AS source, {NOW} AS stored_at) FROM {CUR(dev(91) + ' AND ' + m(33))}"
tot = int(one(f"SELECT count() FROM ({base})"))
ofs = sorted(int(r[0]) for r in rows(f"SELECT `offset` FROM ({base})"))
cut1, cut2 = ofs[2 * len(ofs) // 3], ofs[len(ofs) // 3]
for cond in (f"`offset` >= {cut1}", f"`offset` >= {cut2} AND `offset` < {cut1}", f"`offset` < {cut2}"):
    ins(f"SELECT * FROM ({base}) WHERE {cond}"); check(f"T3 역순 도착 [{cond}]")
ins(f"SELECT * REPLACE (event_time + INTERVAL 4 MINUTE AS event_time, {NOW} AS stored_at) FROM {CUR(dev(91) + ' AND source LIKE ' + chr(39) + '%.ooo' + chr(39) + ' AND `offset` >= ' + str(cut1))}")
check("T3 먼저 도착한(큰 offset) 줄을 분 이동")

# ---- T5 재계산 전에 두 버전이 차례로(창 안 중복) ----
ins(f"SELECT * REPLACE (concat(source, '.w') AS source, {NOW} AS stored_at) FROM {CUR(dev(92) + ' AND ' + m(40))}")
ins(f"SELECT * REPLACE (concat(source, '.w') AS source, event_time - INTERVAL 9 MINUTE AS event_time, {NOW} AS stored_at) FROM {CUR(dev(92) + ' AND ' + m(40))}")
check("T5 새 파일 줄이 재계산 전에 두 분에 걸쳐 두 번")

# ---- T4 같은 식별자의 서로 다른 버전을 동시에 INSERT(20회) ----
def conc_round(d, k):
    a = f"SELECT * REPLACE (event_time + INTERVAL 2 MINUTE AS event_time, 'WARN' AS level, now64(3) AS stored_at) FROM {CUR(dev(d) + ' AND ' + m(k))}"
    b = f"SELECT * REPLACE (event_time + INTERVAL 6 MINUTE AS event_time, 'ERROR' AS level, now64(3) AS stored_at) FROM {CUR(dev(d) + ' AND ' + m(k))}"
    ta = threading.Thread(target=ins, args=(a,)); tb = threading.Thread(target=ins, args=(b,))
    ta.start(); tb.start(); ta.join(); tb.join()
for i in range(20):
    conc_round(120 + i, 15 + i)
check("T4 같은 식별자 두 버전 동시 INSERT × 20")
# 원본이 고른 버전과 슬림 사본(seq)이 고른 버전이 다른 식별자 수
out["T4 원본·사본 선택 불일치(v1b)"] = int(one(f"""SELECT count() FROM
    (SELECT device_id, source, `offset`, toStartOfMinute(event_time) AS m FROM {L} FINAL WHERE {dev(120, 139)}) AS r
    INNER JOIN (SELECT device_id, source, `offset`, argMax(minute, seq) AS m FROM {DB}.v1b_ident WHERE device_id BETWEEN 'S-0120' AND 'S-0139' GROUP BY device_id, source, `offset`) AS s
    USING (device_id, source, `offset`) WHERE r.m != s.m"""))
print("T4 불일치", out["T4 원본·사본 선택 불일치(v1b)"], flush=True)

# ---- T6 재계산 도중 서버 재시작 ----
def wait_up():
    for _ in range(120):
        try:
            if one("SELECT 1") in (1, "1"):
                return
        except Exception:
            time.sleep(0.5)
    raise RuntimeError("서버가 다시 올라오지 않음")
for i, delay in enumerate((0.3, 1.0, 2.0)):
    ins(f"SELECT * REPLACE (event_time + INTERVAL {3 + i} MINUTE AS event_time, {NOW} AS stored_at) FROM {CUR(dev(160 + i * 10, 169 + i * 10) + ' AND `offset` % 3 = 0')}")
    errs = []
    def worker(v):
        try:
            v.recompute()
        except Exception as e:
            errs.append(type(e).__name__)
    ths = [threading.Thread(target=worker, args=(v,)) for v in V.values()]
    for t in ths: t.start()
    time.sleep(delay)
    restart_container(os.environ["CH_CONTAINER"])
    for t in ths: t.join()
    wait_up()
    out.setdefault("T6 재시작", []).append({"delay_s": delay, "재계산 오류": errs})
    check(f"T6 재계산 도중 재시작(시작 {delay}s 뒤) → 재시작 후 재계산")

json.dump(out, open("phase_d.json", "w"), ensure_ascii=False, indent=1)
