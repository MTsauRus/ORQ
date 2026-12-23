"""B단계: 동시성. 적재 스레드 1개가 작은 배치(새 줄 · 재전송 · 재해석 · 분 이동 · 되돌리기 · 지연 도착 · 느린 INSERT)를 계속 넣는 동안
재계산 작업 2개가 동시에 돌고, 그중 하나는 일정 확률로 중간에 실패한다. 멈춘 뒤 재계산을 두 번 돌려 정답과 비교한다."""
import json, random, sys, threading, time, traceback
from harness import run, one
from harness2 import V1b, setup2 as setup

DB = "exp8"
DUR = float(sys.argv[1]) if len(sys.argv) > 1 else 120
random.seed(404)
V = {"v1b": V1b(DB, "v1b", once=True, opt=True, hw=True, tiebreak=True)}
setup(DB, V.values())
L = f"{DB}.logs"
run(f"INSERT INTO {L} SELECT * FROM oht.logs_scale WHERE device_id < 'S-0100'", "base")
T0 = one(f"SELECT toString(toStartOfMinute(min(event_time))) FROM {L}")
for v in V.values():
    v.recompute()

def win(k, n=1):
    return (f"event_time >= toDateTime64('{T0}', 3, 'UTC') + INTERVAL {k} MINUTE "
            f"AND event_time < toDateTime64('{T0}', 3, 'UTC') + INTERVAL {k + n} MINUTE")

stop = threading.Event()
ops_done, ins_secs, errors = {}, [], []
moved = []   # (device, 원래 분, 옮긴 분) — 되돌리기에 쓴다

def op_sql(i):
    d = f"S-{random.randrange(100):04d}"
    k = random.randrange(60)
    cur_ = lambda c: f"(SELECT * FROM {L} FINAL WHERE device_id = '{d}' AND {c})"
    kind = random.choice(["new", "resend", "level", "move", "move", "back", "late", "slow"])
    if kind == "back" and not moved:
        kind = "move"
    if kind == "new":
        return kind, f"SELECT * REPLACE (concat(source, '.n{i}') AS source, event_time + INTERVAL 60 MINUTE AS event_time, collected_at + INTERVAL 60 MINUTE AS collected_at, now64(3) AS received_at, now64(3) AS stored_at) FROM (SELECT * FROM oht.logs_scale WHERE device_id = '{d}' AND {win(k)})"
    if kind == "resend":
        return kind, f"SELECT * REPLACE (now64(3) AS received_at, now64(3) AS stored_at) FROM {cur_(f"{win(k, 3)}")}"
    if kind == "level":
        lv = random.choice(["ERROR", "WARN", "INFO"])
        return kind, f"SELECT * REPLACE ('{lv}' AS level, now64(3) AS stored_at) FROM {cur_(f"{win(k)} AND `offset` % 3 = {i % 3}")}"
    if kind == "move":
        s = random.choice([-20, -3, -1, 1, 2, 7, 30])
        moved.append((d, k, k + s))
        return kind, f"SELECT * REPLACE (event_time + INTERVAL {s} MINUTE AS event_time, now64(3) AS stored_at) FROM {cur_(f"{win(k)}")}"
    if kind == "back":
        d, k0, k1 = moved.pop(random.randrange(len(moved)))
        cur_ = lambda c: f"(SELECT * FROM {L} FINAL WHERE device_id = '{d}' AND {c})"
        return kind, (f"SELECT * REPLACE (event_time - INTERVAL {k1 - k0} MINUTE AS event_time, now64(3) AS stored_at) FROM "
                      + cur_(f"{win(k1)} AND (source, `offset`) IN (SELECT source, `offset` FROM oht.logs_scale WHERE device_id = '{d}' AND {win(k0)})"))
    if kind == "late":
        return kind, f"SELECT * REPLACE (concat(source, '.l{i}') AS source, now64(3) AS received_at, now64(3) AS stored_at) FROM {cur_(f"{win(k)}")}"
    # 느린 INSERT: 블록을 잘게 나눠 몇 초에 걸쳐 들어가게 한다(재계산이 중간 상태를 보게)
    return kind, (f"SELECT * REPLACE (event_time + INTERVAL 1 MINUTE AS event_time, now64(3) AS stored_at) FROM {cur_(win(k))} "
                  f"WHERE sleepEachRow(0.002) = 0 SETTINGS max_block_size = 64, max_threads = 1")

def ingest():
    i = 0
    while not stop.is_set():
        kind, sel = op_sql(i)
        try:
            t = time.perf_counter()
            run(f"INSERT INTO {L} {sel}" if kind != "slow" else f"INSERT INTO {L} SETTINGS min_insert_block_size_rows = 64, min_insert_block_size_bytes = 1 {sel}", "ing")
            ins_secs.append((kind, time.perf_counter() - t))
            ops_done[kind] = ops_done.get(kind, 0) + 1
        except Exception as e:
            errors.append(("ingest", kind, str(e)[:300]))
        i += 1

def worker(v, fail_rate):
    n = f = 0
    while not stop.is_set():
        fa = random.choice(["after_tombstones", "after_agg", "after_fleet"]) if random.random() < fail_rate else None
        try:
            v.recompute(fail_at=fa); n += 1
        except RuntimeError as e:
            if "주입된 실패" in str(e):
                f += 1
            else:
                errors.append((v.name, "recompute", str(e)[:300]))
        except Exception as e:
            errors.append((v.name, "recompute", str(e)[:300]))
        time.sleep(random.random() * 0.5)
    return n, f

res_w = {}
def wrap(key, v, rate):
    res_w[key] = worker(v, rate)

threads = [threading.Thread(target=ingest)]
for n, v in V.items():
    threads += [threading.Thread(target=wrap, args=(f"{n}-A", v, 0.0)),
                threading.Thread(target=wrap, args=(f"{n}-B", v, 0.3))]
for t in threads:
    t.start()
time.sleep(DUR)
stop.set()
for t in threads:
    t.join()

out = {"duration_s": DUR, "ops": ops_done, "workers(성공, 주입 실패)": res_w, "errors": errors[:10],
       "insert_s_max": round(max(s for _, s in ins_secs), 2) if ins_secs else None,
       "slow_insert_s_max": round(max((s for k, s in ins_secs if k == "slow"), default=0), 2)}
# 적재가 멈춘 직후(대기 없이) 한 번, margin이 지난 뒤 한 번
for n, v in V.items():
    v.recompute()
    out[f"{n}_적재 멈춘 직후 1회"] = v.compare()
time.sleep(6)
for n, v in V.items():
    v.recompute()
    out[f"{n}_margin 지난 뒤 1회 더"] = v.compare()
print(json.dumps(out, ensure_ascii=False, indent=1))
json.dump(out, open("phase_d2.json", "w"), ensure_ascii=False, indent=1)
