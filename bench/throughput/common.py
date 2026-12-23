"""QA-901 공통 — ClickHouse 읽기 전용 조회 · 시간 · 통계 계산.

다른 도구(step_load · ch_observe · kafka_offsets · judge)가 같은 계산을 쓰게 한 곳에 둔다.
표준 라이브러리만 쓴다(bench/queue · bench/scale과 같은 조건).
"""

from __future__ import annotations

import csv
import datetime as dt
import json
import math
import pathlib
import re
import urllib.error
import urllib.parse
import urllib.request

# 읽기 전용: SELECT · WITH · SHOW · DESCRIBE · EXISTS 로 시작하는 문장 하나만 보낸다.
_READ_ONLY = re.compile(r"^\s*(SELECT|WITH|SHOW|DESCRIBE|DESC|EXISTS)\b", re.I)


class ReadOnlyViolation(ValueError):
    pass


def check_read_only(sql: str) -> None:
    body = sql.strip().rstrip(";")
    if ";" in body:
        raise ReadOnlyViolation("문장 하나만 보낸다(; 금지)")
    if not _READ_ONLY.match(body):
        raise ReadOnlyViolation(f"읽기 전용 문장만 보낸다: {body[:60]}")


def ch_query(url: str, user: str, password: str, sql: str, timeout: float = 30, **params: str) -> str:
    """ClickHouse HTTP로 읽기 전용 쿼리를 보낸다.

    readonly=2(데이터 변경 금지, 이 요청의 설정 변경만 허용) · log_queries=0(관측 쿼리가 query_log를 채우지 않게)
    · max_execution_time으로 서버에서도 막는다. 계정은 URL이 아니라 헤더로 보낸다(로그 · 오류에 남지 않게).
    """
    check_read_only(sql)
    q = {"readonly": "2", "log_queries": "0", "max_execution_time": str(int(max(1, timeout)))}
    q.update({f"param_{k}": v for k, v in params.items()})
    req = urllib.request.Request(f"{url.rstrip('/')}/?{urllib.parse.urlencode(q)}", data=sql.encode(), method="POST",
                                 headers={"X-ClickHouse-User": user, "X-ClickHouse-Key": password})
    with urllib.request.urlopen(req, timeout=timeout + 5) as r:
        return r.read().decode()


def ch_json_rows(url: str, user: str, password: str, sql: str, timeout: float = 30, **params: str) -> list[dict]:
    out = ch_query(url, user, password, sql + " FORMAT JSONEachRow", timeout=timeout, **params)
    return [json.loads(line) for line in out.splitlines() if line.strip()]


def utc_now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def iso(t: dt.datetime | float) -> str:
    if isinstance(t, (int, float)):
        t = dt.datetime.fromtimestamp(t, dt.timezone.utc)
    return t.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def parse_ts(s: str) -> float:
    """ISO(…Z) 또는 ClickHouse 'YYYY-MM-DD HH:MM:SS[.ffffff]'(UTC로 조회) → epoch 초."""
    s = s.strip().rstrip("Z").replace("T", " ")
    fmt = "%Y-%m-%d %H:%M:%S.%f" if "." in s else "%Y-%m-%d %H:%M:%S"
    return dt.datetime.strptime(s, fmt).replace(tzinfo=dt.timezone.utc).timestamp()


def num(v) -> float | None:
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(f) else f


def percentile(values: list[float], q: float) -> float | None:
    """가장 가까운 순위(nearest-rank) 백분위. 빈 목록은 None."""
    if not values:
        return None
    s = sorted(values)
    k = max(0, min(len(s) - 1, math.ceil(q * len(s)) - 1))
    return s[k]


def slope(points: list[tuple[float, float]]) -> float | None:
    """최소제곱 직선의 기울기(단위: y / x). 점이 2개 미만이거나 x가 모두 같으면 None."""
    if len(points) < 2:
        return None
    n = len(points)
    mx = sum(p[0] for p in points) / n
    my = sum(p[1] for p in points) / n
    sxx = sum((p[0] - mx) ** 2 for p in points)
    if sxx == 0:
        return None
    return sum((p[0] - mx) * (p[1] - my) for p in points) / sxx


def rate_between(points: list[tuple[float, float]]) -> float | None:
    """누적 계수(시각, 값)의 구간 평균 증가율 = (끝 − 처음) / 시간. 계수가 줄면(재시작) None."""
    if len(points) < 2:
        return None
    (t1, v1), (t2, v2) = points[0], points[-1]
    if t2 <= t1 or v2 < v1:
        return None
    return (v2 - v1) / (t2 - t1)


def in_window(rows: list[dict], start: float, end: float, key: str = "ts") -> list[dict]:
    return [r for r in rows if start <= r[key] < end]


def read_csv(path: pathlib.Path, ts_col: str = "utc") -> list[dict]:
    """CSV를 읽고 ts(epoch)를 붙인다. 파일이 없으면 빈 목록."""
    if not path.exists():
        return []
    with open(path, encoding="utf-8", newline="") as f:
        rows = list(csv.DictReader(f))
    for r in rows:
        try:
            r["ts"] = parse_ts(r[ts_col])
        except (KeyError, ValueError):
            r["ts"] = None
    return [r for r in rows if r["ts"] is not None]


def read_json(path: pathlib.Path) -> dict | None:
    if not path.exists():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def write_json(path: pathlib.Path, data) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")


def heap_max_bytes(java_tool_options: str) -> int | None:
    """JAVA_TOOL_OPTIONS의 -Xmx(예 -Xmx512m · -Xmx2g) → 바이트. 없으면 None."""
    m = re.search(r"-Xmx(\d+)([kKmMgG]?)", java_tool_options or "")
    if not m:
        return None
    mult = {"": 1, "k": 1024, "m": 1024 ** 2, "g": 1024 ** 3}[m.group(2).lower()]
    return int(m.group(1)) * mult


def docker_percent(s: str) -> float | None:
    """docker stats의 '12.34%' → 12.34."""
    return num((s or "").strip().rstrip("%"))


def http_json(url: str, timeout: float = 10) -> dict | None:
    """health처럼 DOWN이면 503이지만 본문은 같은 모양인 응답도 읽는다. 접속 실패는 None."""
    try:
        with urllib.request.urlopen(url, timeout=timeout) as r:
            return json.loads(r.read())
    except urllib.error.HTTPError as e:
        try:
            return json.loads(e.read())
        except ValueError:
            return None
    except (OSError, ValueError):
        return None
