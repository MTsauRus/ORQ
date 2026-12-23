"""실험 스크립트가 공용 DB · 서비스 표를 바꾸지 않게 막는 안전장치. 모든 스크립트의 쿼리 실행 함수가 보내기 전에 부른다.

1) STO404_LAB=1 을 직접 켜야만 실행한다(실습 서버라는 사람의 확인).
2) 서버에 oht.schema_migrations 가 있으면 거부한다(팀 compose의 migrate.sh가 만드는 표 → 팀 · 공용 DB로 본다).
3) 변경 문장(CREATE · DROP · INSERT · ALTER · OPTIMIZE · TRUNCATE · RENAME · DELETE · UPDATE)의 대상은
   실험 DB(exp, exp2, exp10a …, probe, probe_schema)와 가짜 데이터 표 oht.logs_scale 만 허용한다.
4) 컨테이너 재시작은 docker compose 프로젝트에 속한 컨테이너를 거부한다.
"""
import json, os, re, subprocess, urllib.request

ALLOWED_DB = re.compile(r"^(exp\d*[a-z]?|probe|probe_schema)$")
ALLOWED_TABLES = {"oht.logs_scale"}
MUTATING = re.compile(r"^\s*(CREATE|DROP|INSERT|ALTER|OPTIMIZE|TRUNCATE|RENAME|DELETE|UPDATE|EXCHANGE|ATTACH|DETACH)\b", re.I)
TARGET = re.compile(r"\b(?:TABLE|VIEW|DATABASE|INTO|TO|FROM)\s+(?:IF\s+(?:NOT\s+)?EXISTS\s+)?`?([A-Za-z_][\w]*)(?:`?\.`?([A-Za-z_][\w]*))?", re.I)
_server_ok = False


class LabGuardError(RuntimeError):
    pass


def _targets(sql):
    """변경 문장에서 바뀌는 대상(첫 대상 + MV의 TO 대상)만 뽑는다. SELECT 안의 FROM은 읽기라 보지 않는다."""
    head = re.split(r"\bAS\s+SELECT\b|\bSELECT\b|\bVALUES\b|\(", sql, maxsplit=1, flags=re.I)[0]
    found = []
    for m in TARGET.finditer(head):
        kw = m.group(0).split()[0].upper()
        if kw == "FROM":
            continue
        found.append((m.group(1), m.group(2)))
    return found


def check_sql(sql):
    if not MUTATING.match(sql):
        return
    targets = _targets(sql)
    if not targets:
        raise LabGuardError(f"변경 대상을 알 수 없어 거부: {sql[:80]}")
    is_db_stmt = re.match(r"^\s*(CREATE|DROP)\s+DATABASE\b", sql, re.I) is not None
    for db, table in targets:
        if table is None:
            if not is_db_stmt:   # DB 이름 없는 표는 기본 DB를 바꿀 수 있어 거부
                raise LabGuardError(f"DB를 붙이지 않은 표 이름 거부: {db}")
            if not ALLOWED_DB.match(db):
                raise LabGuardError(f"허용되지 않은 DB 변경 거부: {db}")
            continue
        if ALLOWED_DB.match(db) or f"{db}.{table}" in ALLOWED_TABLES:
            continue
        raise LabGuardError(f"허용되지 않은 표 변경 거부: {db}.{table}")


def check_server(base_url):
    """처음 한 번: 사람의 확인 + 팀 마이그레이션 흔적 검사."""
    global _server_ok
    if _server_ok:
        return
    if os.environ.get("STO404_LAB") != "1":
        raise LabGuardError("실습 전용 서버에서만 돌린다. 확인했다면 STO404_LAB=1 을 켠다")
    sql = "SELECT count() FROM system.tables WHERE database = 'oht' AND name = 'schema_migrations'"
    n = urllib.request.urlopen(urllib.request.Request(base_url, data=sql.encode(), method="POST"), timeout=30).read().decode().strip()
    if n != "0":
        raise LabGuardError("oht.schema_migrations가 있는 서버(팀 마이그레이션 적용)라 거부")
    _server_ok = True


def guard(base_url, sql):
    check_server(base_url)
    check_sql(sql)


def restart_container(name):
    """실습 컨테이너만 재시작한다. compose 프로젝트 라벨이 있으면 거부."""
    info = json.loads(subprocess.run(["docker", "inspect", name], check=True, capture_output=True, text=True).stdout)[0]
    labels = info.get("Config", {}).get("Labels") or {}
    if "com.docker.compose.project" in labels:
        raise LabGuardError(f"compose 프로젝트 컨테이너({labels['com.docker.compose.project']})는 재시작하지 않는다: {name}")
    subprocess.run(["docker", "restart", "-t", "0", name], check=True, capture_output=True)
