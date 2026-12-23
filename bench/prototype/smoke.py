"""OPS-809 합성 입력 smoke — 실제 Fluent Bit → Spring → Kafka → ClickHouse → 조회 API를 한 번 통과시킨다.

입력은 전부 이 스크립트가 지어낸 줄이다(발생기 출력 아님). 그래도 실행물은 data/scratch/OPS-809/ 아래에만 만든다.
출력은 건수 · 지연 요약만 찍는다(원문을 화면에 내지 않는다).

    docker compose -p oht-prototype -f infra/compose.prototype.yml up -d --build
    python bench/prototype/smoke.py

확인하는 것
  1. 9개 경로 유형 · 한글/공백/길이가 다른 줄 · 깨진 JSON · 시각 누락 · 모르는 data 키 · CRLF 줄을 파일로 쓰면
     정상/실패 테이블의 FINAL 논리 행 합 = 원천 줄 수, 상세 API의 raw가 byte 단위로 같다.
     정상 raw는 shape에서 복원하고 실패 raw는 별도 보관한다. offset = 줄 시작 byte 위치.
  2. 기존 파일 append와 새 파일 생성을 에이전트가 따라온다(append→조회 가능까지 걸린 시간 기록).
  3. 수집 API 계약: 같은 요청 2회 → 논리 1건, 깨진 envelope 400, 크기 초과 413, 형식 415.
     SRV-201: gzip 같은 요청 2회 → 논리 1건 · raw 일치, 해제 후 8 MiB 초과 413 INFLATED_TOO_LARGE,
     gzip 손상 400 MALFORMED_ENCODING, gzip 외 인코딩 415 UNSUPPORTED_ENCODING.
  4. 조회 API: 장비 분리, 밀리초 시간 경계, 정렬, limit, summary 및 빈 결과.
"""

from __future__ import annotations

import argparse
import datetime as dt
import gzip
import json
import pathlib
import statistics
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

MAIN_TYPES = ["MAIN_A", "MAIN_B", "MAIN_C", "MAIN_D"]
SIDE_TYPES = ["SIDEA", "SIDEB", "SIDEC", "SIDED", "SIDEE"]


def utc_now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def iso_ms(t: dt.datetime) -> str:
    return t.strftime("%Y-%m-%dT%H:%M:%S.") + f"{t.microsecond // 1000:03d}Z"


def iso_s(t: dt.datetime) -> str:
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


class Source:
    """한 파일에 줄을 쓰면서 (offset, raw)를 기억한다."""

    def __init__(self, root: pathlib.Path, run: str, rel: str):
        self.path = root / run / rel
        self.source = f"{run}/{rel}"
        self.expected: dict[int, str] = {}
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def append(self, raw: str, crlf: bool = False) -> int:
        data = raw.encode("utf-8") + (b"\r\n" if crlf else b"\n")
        offset = self.path.stat().st_size if self.path.exists() else 0
        with open(self.path, "ab") as f:
            f.write(data)
            f.flush()
        self.expected[offset] = raw
        return offset


def record(t: dt.datetime, lvl: str, grp: str, ev: str, data: dict) -> str:
    # 정규화 포맷과 같은 최상위 키 순서(time · lvl · grp · ev · data). 값은 지어낸 것.
    return json.dumps({"time": iso_ms(t), "lvl": lvl, "grp": grp, "ev": ev, "data": data},
                      ensure_ascii=False, separators=(",", ":"))


def http(method: str, url: str, body: bytes | None = None, headers: dict | None = None) -> tuple[int, bytes]:
    req = urllib.request.Request(url, data=body, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


class ClickHouse:
    def __init__(self, url: str, user: str, password: str):
        self.url, self.user, self.password = url, user, password

    def rows(self, sql: str, **params: str) -> list[dict]:
        q = {"user": self.user, "password": self.password, "database": "oht", "default_format": "JSONEachRow"}
        q.update({f"param_{k}": v for k, v in params.items()})
        status, body = http("POST", f"{self.url}/?{urllib.parse.urlencode(q)}", sql.encode())
        if status != 200:
            raise RuntimeError(f"ClickHouse HTTP {status}")
        return [json.loads(line) for line in body.decode().splitlines() if line.strip()]

    def storage_rows(self, columns: str, where: str, **params: str) -> list[dict]:
        """공통 메타데이터만 읽는다. 정상 테이블의 raw ALIAS는 복원 원문이 아니다."""
        result = []
        for table, status in (("logs_v2", "stored"), ("log_failures", "failed")):
            result.extend({**row, "storage_status": status} for row in self.rows(
                f"SELECT {columns} FROM {table} FINAL WHERE {where}", **params))
        return result

    def storage_counts(self, where: str, **params: str) -> dict[str, int]:
        return {row["storage_status"]: int(row["n"])
                for row in self.storage_rows("count() AS n", where, **params)}


def detail(api: str, device: str, source: str, offset: int, storage: str) -> dict:
    query = urllib.parse.urlencode({"device_id": device, "source": source, "offset": offset,
                                    "storage_status": storage})
    status, response = http("GET", api + "/api/v1/logs/detail?" + query)
    if status != 200:
        raise RuntimeError(f"log detail HTTP {status} ({storage}); raw omitted")
    return json.loads(response)


def wait_until(check, timeout: float, interval: float = 0.5):
    deadline = time.monotonic() + timeout
    while True:
        value = check()
        if value:
            return value
        if time.monotonic() > deadline:
            return None
        time.sleep(interval)


def check_query_boundaries(api: str, ch: ClickHouse, timeout: float, check) -> None:
    """QA-912: 기존 수집 경로로 넣은 작은 합성 집합을 실제 조회 SQL과 대조한다."""
    token = uuid.uuid4().hex[:12]
    device_a, device_b = f"QA912-{token}-A", f"QA912-{token}-B"
    lower = utc_now().replace(microsecond=123000)
    upper = lower + dt.timedelta(seconds=3)
    middle = lower + dt.timedelta(seconds=1)
    app = f"query-{token}/{device_a}/SideLogger/SIDEA_20261026_00.jsonl"
    net = f"query-{token}/{device_a}/SideLogger/SIDED_20261026_00.jsonl"
    other = f"query-{token}/{device_b}/SideLogger/SIDEA_20261026_00.jsonl"
    # 의도적으로 조회 정렬과 다른 순서로 보낸다. at-to / before-from은 제외돼야 한다.
    cases = [
        (device_a, upper, app, 500, False),
        (device_a, middle, net, 0, False),
        (device_a, middle, app, 300, False),
        (device_a, lower - dt.timedelta(milliseconds=1), app, 0, False),
        (device_a, lower, app, 100, False),
        (device_a, middle, app, 200, False),
        (device_a, lower + dt.timedelta(seconds=2), app, 400, True),
        (device_b, middle, other, 0, False),
    ]
    envelopes = []
    for device, at, source, offset, invalid in cases:
        envelopes.append({"device_id": device, "source": "/logs/" + source, "offset": offset,
                          "collected_at": iso_ms(at),
                          "raw": "{synthetic invalid JSON" if invalid else
                          record(at, "INFO", "QA", "QUERY", {"case": offset})})
    body = ("\n".join(json.dumps(e, ensure_ascii=False) for e in envelopes) + "\n").encode()
    status, response = http("POST", api + "/api/v1/logs", body, {"Content-Type": "application/x-ndjson"})
    accepted = status == 200 and json.loads(response) == {"accepted": len(cases)}
    check(accepted, "query fixtures accepted")
    if not accepted:
        return

    # 경계 밖 행까지 실제 저장돼야 WHERE 조건 누락을 검출할 수 있다.
    stored = wait_until(lambda: ch.storage_counts(
        "device_id IN ({a:String}, {b:String})", a=device_a, b=device_b)
        == {"stored": len(cases) - 1, "failed": 1}, timeout)
    check(stored is not None, "all query fixtures stored including excluded boundaries")
    if stored is None:
        return

    def query(device, *, start=lower, end=upper, limit=100, summary=False):
        params = {"deviceId": device, "from": iso_ms(start), "to": iso_ms(end)}
        if not summary:
            params["limit"] = str(limit)
        suffix = "/summary" if summary else ""
        code, data = http("GET", api + "/api/v1/logs" + suffix + "?" + urllib.parse.urlencode(params))
        check(code == 200, "query summary HTTP 200" if summary else "query rows HTTP 200")
        return json.loads(data) if code == 200 else {}

    # 응답을 정답으로 사용하지 않고 입력·정렬 계약에서 예상 원문까지 구성한다.
    expected = sorted((e for e, (_, at, _, _, invalid) in zip(envelopes, cases)
                       if e["device_id"] == device_a and lower <= at < upper and not invalid),
                      key=lambda e: (e["collected_at"], e["source"], e["offset"]))
    expected_rows = [(e["device_id"], e["source"][len("/logs/"):], e["offset"], e["raw"]) for e in expected]

    def identities(page):
        return [(r["deviceId"], r["source"], r["offset"], r["raw"]) for r in page.get("items", [])]

    page = query(device_a)
    check(page.get("count") == 4 and identities(page) == expected_rows,
          "device A normal rows isolated; UTC [from,to), event/source/offset order and restored raw match")
    limited = query(device_a, limit=2)
    check(limited.get("count") == 2 and identities(limited) == expected_rows[:2],
          "limit returns ordered prefix")
    summary = query(device_a, summary=True)
    check(summary.get("total") == 4 and summary.get("byParseStatus") == {"VALID": 4},
          "normal summary exact logical total independent of limit")
    failed_status, failed_body = http("POST", api + "/api/v1/logs/failures/search",
        json.dumps({"from": iso_ms(lower), "to": iso_ms(upper), "device_ids": [device_a], "limit": 100}).encode(),
        {"Content-Type": "application/json"})
    failed = json.loads(failed_body).get("rows", []) if failed_status == 200 else []
    check(failed_status == 200 and len(failed) == 1 and failed[0]["source"] == app
          and failed[0]["offset"] == 400 and failed[0]["parse_status"] == "INVALID"
          and failed[0]["storage_status"] == "failed" and bool(failed[0]["failure_reason"]),
          "invalid query fixture is visible in separate failure search")
    if len(failed) == 1:
        failure_detail = detail(api, device_a, app, 400, "failed")
        check(failure_detail["raw"] == envelopes[6]["raw"] and failure_detail["data"] is None,
              "failure detail preserves invalid raw and null data")
    other_page = query(device_b)
    check(other_page.get("count") == 1 and identities(other_page) == [
        (device_b, other, 0, envelopes[-1]["raw"])], "device B isolated")
    empty = query(device_a, start=upper + dt.timedelta(milliseconds=1), end=upper + dt.timedelta(seconds=1))
    empty_summary = query(device_a, start=upper + dt.timedelta(milliseconds=1),
                          end=upper + dt.timedelta(seconds=1), summary=True)
    check(empty.get("count") == 0 and empty.get("items") == [] and
          empty_summary.get("total") == 0 and empty_summary.get("byParseStatus") == {}, "empty rows and summary")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs-root", default="data/scratch/OPS-809/runs")
    ap.add_argument("--device", default="OHT-0001", help="에이전트 OHT_DEVICE_ID와 같아야 한다")
    ap.add_argument("--api", default="http://127.0.0.1:18080")
    ap.add_argument("--clickhouse", default="http://127.0.0.1:18123")
    ap.add_argument("--ch-user", default="oht")
    ap.add_argument("--ch-password", default="oht_local_dev")
    ap.add_argument("--timeout", type=float, default=120)
    a = ap.parse_args()

    root = pathlib.Path(a.runs_root)
    run = "smoke-" + utc_now().strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    ch = ClickHouse(a.clickhouse, a.ch_user, a.ch_password)
    failures: list[str] = []
    start = utc_now()
    hour = start.astimezone().strftime("%Y%m%d_%H")

    def check(ok: bool, what: str) -> None:
        print(("PASS " if ok else "FAIL ") + what)
        if not ok:
            failures.append(what)

    # 1) 9개 경로 유형에 합성 줄을 쓴다.
    sources: list[Source] = []
    for t in MAIN_TYPES:
        sources.append(Source(root, run, f"{a.device}/MainLogger/{t}/{hour}_{t}.jsonl"))
    for t in SIDE_TYPES:
        sources.append(Source(root, run, f"{a.device}/SideLogger/{t}_{hour}.jsonl"))

    for i, s in enumerate(sources):
        s.append(record(start, "INFO", "DEV", "NOTES", {"mth": "합성시험", "i": i}))
        s.append(record(start, "DEBUG", "HTH", "VITALS", {"mth": "m", "note": "공백  두 칸 · \"따옴표\"", "n": 2.50}))
    app = sources[len(MAIN_TYPES)]  # SideLogger/SIDEA
    app.append("{깨진 JSON 줄")
    app.append('{"lvl":"WARN","grp":"MOT","ev":"HALT","data":{"mth":"시각 없음"}}')
    app.append(record(start, "WARN", "NEWGRP", "NEW_EV", {"mth": "m", "future_key": {"nested": [1, None, "값"]}}))
    app.append(record(start, "INFO", "DEV", "NOTES", {"mth": "길이", "pad": "가" * 2000}))
    sources[0].append(record(start, "INFO", "SEQ", "PHASE_SHIFT", {"mth": "crlf"}), crlf=True)
    expected_total = sum(len(s.expected) for s in sources)
    print(f"run={run} files={len(sources)} lines={expected_total}")

    def storage_counts() -> dict[str, int]:
        return ch.storage_counts("device_id={d:String} AND startsWith(source, {p:String})",
                                 d=a.device, p=run + "/")

    def logical_count() -> int:
        return sum(storage_counts().values())

    got = wait_until(lambda: logical_count() >= expected_total, a.timeout)
    check(got is not None, f"initial lines stored (expected {expected_total}, got {logical_count()})")

    # 2) append와 새 파일. 쓴 시각부터 조회 API에 보일 때까지를 잰다.
    appended_at = utc_now()
    probe_off = app.append(record(appended_at, "INFO", "DEV", "NOTES", {"mth": "append"}))
    new_file = Source(root, run, f"{a.device}/SideLogger/SIDEE_{(start + dt.timedelta(hours=1)).astimezone().strftime('%Y%m%d_%H')}.jsonl")
    sources.append(new_file)
    new_file.append(record(appended_at, "INFO", "DEV", "NOTES", {"mth": "new file"}))
    expected_total += 2

    def visible_in_api() -> bool:
        st, body = http("GET", f"{a.api}/api/v1/logs?" + urllib.parse.urlencode({
            "deviceId": a.device, "from": iso_s(appended_at - dt.timedelta(seconds=1)),
            "to": iso_s(appended_at + dt.timedelta(minutes=5)), "limit": "500"}))
        return st == 200 and any(r["source"] == app.source and r["offset"] == probe_off
                                 for r in json.loads(body)["items"])

    seen = wait_until(visible_in_api, a.timeout, 0.2)
    append_latency = (utc_now() - appended_at).total_seconds()
    check(seen is not None, f"appended line visible via API ({append_latency:.1f}s after append)")
    got = wait_until(lambda: logical_count() >= expected_total, a.timeout)
    check(got is not None, "new file detected and stored")
    check(storage_counts() == {"stored": expected_total - 2, "failed": 2},
          "normal and invalid lines routed to separate tables")

    # 원천 대조: (source, offset)별 raw가 같고, 남거나 빠진 행이 없다.
    metadata = ch.storage_rows("source, toString(`offset`) AS offset, parse_status, event_time_source, log_type",
                               "device_id={d:String} AND startsWith(source, {p:String})", d=a.device, p=run + "/")
    stored = {(r["source"], int(r["offset"])): r for r in metadata}
    check(len(stored) == len(metadata), "no identity appears in both storage tables for these fixtures")
    for row in stored.values():
        body = detail(a.api, a.device, row["source"], int(row["offset"]), row["storage_status"])
        row["raw"] = body["raw"]
        check(body["storage_status"] == row["storage_status"] and (body["data"] is None or isinstance(body["data"], dict)),
              "detail uses requested table and object/null JSON")
    expected = {(s.source, off): raw for s in sources for off, raw in s.expected.items()}
    missing = [k for k in expected if k not in stored]
    extra = [k for k in stored if k not in expected]
    mismatched = [k for k in expected if k in stored and stored[k]["raw"] != expected[k]]
    check(not missing and not extra and not mismatched,
          f"source identity/raw match: expected={len(expected)} stored={len(stored)} "
          f"missing={len(missing)} extra={len(extra)} raw_mismatch={len(mismatched)}")
    invalid = sorted(k[1] for k, r in stored.items() if r["parse_status"] == "INVALID")
    check(len(invalid) == 2 and all(stored[(app.source, o)]["event_time_source"] == "collected_at" for o in invalid),
          f"malformed/missing-time lines kept as INVALID with collected_at fallback ({len(invalid)})")
    types = {r["log_type"] for r in stored.values()}
    check(types == set(MAIN_TYPES + SIDE_TYPES), f"9 file types classified ({len(types)})")

    lat = ch.storage_rows("toFloat64(stored_at - collected_at) AS s",
                          "device_id={d:String} AND startsWith(source, {p:String})", d=a.device, p=run + "/")
    secs = sorted(float(r["s"]) for r in lat)
    if secs:
        p95 = secs[max(0, int(len(secs) * 0.95) - 1)]
        print(f"INFO collected->stored seconds p50={statistics.median(secs):.3f} p95={p95:.3f} n={len(secs)}")

    # 3) 수집 API 계약(에이전트를 거치지 않고 직접).
    direct = f"/logs/{run}/{a.device}/SideLogger/SIDEA_{hour}.direct.jsonl"
    env = {"collected_at": iso_ms(utc_now()).replace("Z", "000Z"), "source": direct, "offset": 0,
           "raw": record(utc_now(), "INFO", "DEV", "NOTES", {"mth": "중복 전송"}), "device_id": a.device}
    body = (json.dumps(env) + "\n").encode()
    nd = {"Content-Type": "application/x-ndjson"}
    r1 = http("POST", f"{a.api}/api/v1/logs", body, nd)
    r2 = http("POST", f"{a.api}/api/v1/logs", body, nd)
    check(r1[0] == 200 and r2[0] == 200 and json.loads(r1[1]) == {"accepted": 1}, "same batch accepted twice (200)")

    def direct_rows() -> tuple[int, int] | None:
        rel = direct[len("/logs/"):]
        logical = int(ch.rows("SELECT count() AS n FROM logs_v2 FINAL WHERE source={s:String}", s=rel)[0]["n"])
        physical = int(ch.rows("SELECT count() AS n FROM logs_v2 WHERE source={s:String}", s=rel)[0]["n"])
        return (logical, physical) if logical >= 1 else None

    counts = wait_until(direct_rows, 30)
    check(counts is not None and counts[0] == 1,
          f"duplicate send -> logical 1 (logical={counts and counts[0]}, physical={counts and counts[1]})")
    if counts is not None:
        check(detail(a.api, a.device, direct[len("/logs/"):], 0, "stored")["raw"] == env["raw"],
              "duplicate direct input restores original raw")
    bad = (json.dumps(env) + "\n{not json\n").encode()
    check(http("POST", f"{a.api}/api/v1/logs", bad, nd)[0] == 400, "broken envelope -> 400")
    outside = dict(env, source="/etc/passwd")
    check(http("POST", f"{a.api}/api/v1/logs", (json.dumps(outside) + "\n").encode(), nd)[0] == 400,
          "source outside root -> 400")
    huge = dict(env, raw="x" * (256 * 1024 + 1))
    check(http("POST", f"{a.api}/api/v1/logs", (json.dumps(huge) + "\n").encode(), nd)[0] == 413, "raw > 256 KiB -> 413")
    check(http("POST", f"{a.api}/api/v1/logs", body, {"Content-Type": "application/json"})[0] == 415,
          "wrong content type -> 415")

    # 3-1) SRV-201 gzip 수신. 응답의 error 코드로 Spring이 만든 응답인지(LB가 만든 413은 source:lb) 구별한다.
    def error_code(resp: tuple[int, bytes]) -> str | None:
        try:
            return json.loads(resp[1]).get("error")
        except (ValueError, AttributeError):
            return None

    gz_src = f"/logs/{run}/{a.device}/SideLogger/SIDEA_{hour}.gzip.jsonl"
    gz_raw = record(utc_now(), "INFO", "DEV", "NOTES", {"mth": "gzip 전송", "pad": "가" * 300})
    gz_env = dict(env, source=gz_src, raw=gz_raw)
    gz_body = gzip.compress((json.dumps(gz_env) + "\n").encode())
    gz_hdr = dict(nd, **{"Content-Encoding": "gzip"})
    g1 = http("POST", f"{a.api}/api/v1/logs", gz_body, gz_hdr)
    g2 = http("POST", f"{a.api}/api/v1/logs", gz_body, gz_hdr)
    check(g1[0] == 200 and g2[0] == 200 and json.loads(g1[1]) == {"accepted": 1}, "gzip batch accepted twice (200)")

    def gz_rows() -> list[dict] | None:
        rows = ch.rows("SELECT source, `offset` FROM logs_v2 FINAL WHERE source={s:String}", s=gz_src[len("/logs/"):])
        return rows or None

    stored = wait_until(gz_rows, 30)
    check(stored is not None and len(stored) == 1
          and detail(a.api, a.device, gz_src[len("/logs/"):], 0, "stored")["raw"] == gz_raw,
          f"gzip duplicate -> logical 1, raw identical (rows={stored and len(stored)})")
    bomb = gzip.compress(b"x" * (8 * 1024 * 1024 + 1))
    r = http("POST", f"{a.api}/api/v1/logs", bomb, gz_hdr)
    check(r[0] == 413 and error_code(r) == "INFLATED_TOO_LARGE",
          f"gzip inflates > 8 MiB -> 413 INFLATED_TOO_LARGE (wire={len(bomb)} bytes, got {r[0]} {error_code(r)})")
    r = http("POST", f"{a.api}/api/v1/logs", body, gz_hdr)
    check(r[0] == 400 and error_code(r) == "MALFORMED_ENCODING", f"not gzip -> 400 MALFORMED_ENCODING (got {r[0]})")
    r = http("POST", f"{a.api}/api/v1/logs", body, dict(nd, **{"Content-Encoding": "deflate"}))
    check(r[0] == 415 and error_code(r) == "UNSUPPORTED_ENCODING", f"deflate -> 415 UNSUPPORTED_ENCODING (got {r[0]})")

    # 4) 조회 API 검증.
    q = {"deviceId": a.device, "from": iso_s(start - dt.timedelta(minutes=1)), "to": iso_s(start + dt.timedelta(hours=25))}
    check(http("GET", f"{a.api}/api/v1/logs?" + urllib.parse.urlencode(q))[0] == 400, "window > 24h -> 400")
    q["to"] = iso_s(utc_now() + dt.timedelta(minutes=5))
    st, sb = http("GET", f"{a.api}/api/v1/logs/summary?" + urllib.parse.urlencode(q))
    check(st == 200 and json.loads(sb)["total"] >= expected_total - 2, "normal summary counts include this run's stored rows")
    check_query_boundaries(a.api, ch, a.timeout, check)

    print(f"RESULT {'PASS' if not failures else 'FAIL'} run={run} checks_failed={len(failures)}")
    return 0 if not failures else 1


if __name__ == "__main__":
    sys.exit(main())
