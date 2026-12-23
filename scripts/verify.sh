#!/usr/bin/env bash
# OPS-812 · 전체 회귀 검사 진입점 하나. 로컬(Linux/WSL)과 GitLab CI 의 verify job 이 같은 명령을 실행한다.
#
#   bash scripts/verify.sh            # 저장소 어디서 실행해도 된다. 스크립트 위치로 루트를 찾는다.
#
# 순서(하나라도 실패하면 그 exit code 로 즉시 끝난다. 뒤 단계는 실행하지 않는다):
#   1. backend/   sh ./gradlew --no-daemon clean build kafkaClusterTest
#   2. frontend/  npm ci → npm run typecheck → npm run lint → npm run build
#   3. 루트       python unittest discover (bench/scale, bench/sim, bench/agent 각각). 발견 0건 · 전부 skip 이면 실패.
#   4. 루트       infra/compose.lb.yml + infra/compose.ci.yml 을 실행별 project 로 띄우고
#                 bench/lb/verify_pipeline.py 정상 모드(--recovery 없음) 실행
# 종료 trap 이 4단계에서 띄운 자기 Compose project 만 `down -v --remove-orphans --rmi local` 로 정리한다.
# 개발용 oht-lb project · data/scratch · 다른 project · 전역 prune 은 건드리지 않는다. 배포가 아니다.
#
# 환경변수(모두 선택):
#   PYTHON_BIN                 기본 python3(3.10 이상). Git Bash 등에서 python 으로 바꿀 때.
#   OPS804_SCRATCH             smoke 합성 입력(runs/)을 둘 절대 경로. 없으면 mktemp -d 로 만들고 끝에 지운다.
#                              직접 주면 절대 경로여야 하고 <경로>/runs 는 없거나 비어 있어야 한다(실입력 보호). 끝에 지우지 않는다.
#                              Docker 데몬이 같은 파일시스템을 봐야 한다(agent 의 /logs bind).
#   VERIFY_LOG_DIR             compose ps/logs 덤프 위치. 기본 <repo>/verify-logs (CI artifact 경로).
#   OHT_CI_LB_PORT · OHT_CI_KAFKA_HOST_PORT · OHT_CI_CLICKHOUSE_HOST_PORT · OHT_CI_AGENT_HOST_PORT
#                              CI 스택 loopback 포트. 기본 18300 · 19392 · 18323 · 12320
#                              (개발용 18000 · 19192 · 18223 · 12120, prototype 18080 · 19092 · 18123 · 12020 과 겹치지 않음).
#   OHT_CI_SMOKE_TIMEOUT       smoke 대기 초. 기본 180. 성능 합격 기준이 아니다.
# Compose project 이름은 항상 oht-ci-<CI_JOB_ID 또는 local-UTC시각-PID> 로 스크립트가 정한다(덮어쓰기 불가).
# 같은 이름의 컨테이너 · volume · network 가 하나라도 이미 있으면(실행 중이든 멈췄든) 아무것도 건드리지 않고 멈춘다.
set -Eeuo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PYTHON_BIN="${PYTHON_BIN:-python3}"
VERIFY_LOG_DIR="${VERIFY_LOG_DIR:-$ROOT/verify-logs}"

log() { printf '\n==> [%s] %s\n' "$(date -u +%H:%M:%S)" "$*"; }

# ── 4단계 Compose 설정. 포트는 base compose 의 ${OHT_LB_*} 치환으로 바꾼다(shell env 가 --env-file 보다 우선). ──
COMPOSE_PROJECT="oht-ci-${CI_JOB_ID:-local-$(date -u +%Y%m%d%H%M%S)-$$}"
[[ "$COMPOSE_PROJECT" =~ ^oht-ci-[a-z0-9][a-z0-9_-]*$ ]] \
  || { echo "ERROR: project 이름은 oht-ci-<소문자·숫자·_·-> 형식이어야 한다: $COMPOSE_PROJECT" >&2; exit 2; }
export OHT_LB_BIND_IP=127.0.0.1
export OHT_LB_PORT="${OHT_CI_LB_PORT:-18300}"
export OHT_LB_KAFKA_HOST_PORT="${OHT_CI_KAFKA_HOST_PORT:-19392}"
export OHT_LB_CLICKHOUSE_HOST_PORT="${OHT_CI_CLICKHOUSE_HOST_PORT:-18323}"
export OHT_LB_AGENT_HOST_PORT="${OHT_CI_AGENT_HOST_PORT:-12320}"
export OHT_DEVICE_ID="${OHT_DEVICE_ID:-OHT-0001}"
export OHT_CLICKHOUSE_USER="${OHT_CLICKHOUSE_USER:-oht}"
export OHT_CLICKHOUSE_PASSWORD="${OHT_CLICKHOUSE_PASSWORD:-oht_local_dev}"

SCRATCH_OWNED=0
if [ -z "${OPS804_SCRATCH:-}" ]; then
  OPS804_SCRATCH="$(mktemp -d "${TMPDIR:-/tmp}/oht-ci.XXXXXX")"
  SCRATCH_OWNED=1
else
  # 호출자가 준 경로는 실입력일 수 있다. 절대 경로 + runs/ 가 없거나 비어 있을 때만 쓰고, 끝에 지우지 않는다.
  case "$OPS804_SCRATCH" in /*) ;; *) echo "ERROR: OPS804_SCRATCH 는 절대 경로여야 한다: $OPS804_SCRATCH" >&2; exit 2 ;; esac
  if [ -e "$OPS804_SCRATCH/runs" ]; then
    [ -d "$OPS804_SCRATCH/runs" ] || { echo "ERROR: $OPS804_SCRATCH/runs 가 디렉터리가 아니다." >&2; exit 2; }
    if [ -n "$(find "$OPS804_SCRATCH/runs" -mindepth 1 -print -quit 2>/dev/null)" ]; then
      echo "ERROR: $OPS804_SCRATCH/runs 가 비어 있지 않다. 기존 입력을 덮어쓰지 않는다. 빈 경로를 주거나 OPS804_SCRATCH 를 생략한다." >&2
      exit 2
    fi
  fi
fi
export OPS804_SCRATCH

# 수동 정리용 전체 명령. compose.yml 기본 파일이 없어 -f 두 개와 --env-file, OPS804_SCRATCH 가 모두 필요하다.
MANUAL_DOWN="OPS804_SCRATCH='$OPS804_SCRATCH' docker compose --env-file '$ROOT/infra/lb/lb.env.example' -p '$COMPOSE_PROJECT' -f '$ROOT/infra/compose.lb.yml' -f '$ROOT/infra/compose.ci.yml' down -v --remove-orphans --rmi local"

compose() {
  docker compose --env-file "$ROOT/infra/lb/lb.env.example" -p "$COMPOSE_PROJECT" \
    -f "$ROOT/infra/compose.lb.yml" -f "$ROOT/infra/compose.ci.yml" "$@"
}

STACK_UP=0
cleanup() {
  local rc=$?
  trap - EXIT INT TERM HUP
  set +e
  if [ "$STACK_UP" = 1 ]; then
    mkdir -p "$VERIFY_LOG_DIR"
    compose ps -a > "$VERIFY_LOG_DIR/compose-ps.txt" 2>&1
    compose logs --no-color --timestamps > "$VERIFY_LOG_DIR/compose-logs.txt" 2>&1
    log "compose down: project $COMPOSE_PROJECT 의 컨테이너 · volume · 빌드 이미지만 제거"
    if ! compose down -v --remove-orphans --rmi local --timeout 30; then
      echo "ERROR: compose down 실패. 남은 자원은 아래 명령으로 직접 정리한다(prune 금지):" >&2
      echo "  $MANUAL_DOWN" >&2
      [ "$rc" -eq 0 ] && rc=1   # 테스트는 통과했어도 정리 실패를 성공으로 보고하지 않는다. 원래 실패 코드는 유지.
    fi
  fi
  if [ "$SCRATCH_OWNED" = 1 ]; then rm -rf "$OPS804_SCRATCH"; fi
  log "verify 종료 exit=$rc"
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM HUP

# ── 사전 확인 ──────────────────────────────────────────────────
log "도구 확인"
for tool in docker java node npm "$PYTHON_BIN"; do
  command -v "$tool" >/dev/null 2>&1 || { echo "ERROR: '$tool' 이 PATH 에 없다." >&2; exit 127; }
done
docker compose version

# 내 project 이름을 가진 자원이 하나라도 있으면(멈춘 컨테이너 포함) 다른 실행의 것일 수 있다. 건드리지 않고 멈춘다.
# 다른 oht-ci-* 나 oht-lb project 는 조회만 하지 않고 전혀 관여하지 않는다.
label="com.docker.compose.project=$COMPOSE_PROJECT"
existing="$( { docker ps -aq --filter "label=$label"; docker volume ls -q --filter "label=$label"; docker network ls -q --filter "label=$label"; } 2>/dev/null | tr '\n' ' ')"
if [ -n "${existing// /}" ]; then
  echo "ERROR: project '$COMPOSE_PROJECT' 이름의 컨테이너 · volume · network 가 이미 있다: $existing" >&2
  echo "       이 스크립트는 그 자원을 건드리지 않는다. 내 것임을 확인한 뒤 아래 명령으로 정리하고 다시 실행한다(prune 금지):" >&2
  echo "  $MANUAL_DOWN" >&2
  exit 2
fi

# ── 1. backend ─────────────────────────────────────────────────
log "1/4 backend: clean build + kafkaClusterTest"
( cd "$ROOT/backend" && sh ./gradlew --no-daemon clean build kafkaClusterTest )

# ── 2. frontend ────────────────────────────────────────────────
log "2/4 frontend: npm ci · typecheck · lint · build"
( cd "$ROOT/frontend" && npm ci --no-audit --no-fund && npm run typecheck && npm run lint && npm run build )

# ── 3. python unittest ────────────────────────────────────────
# `python -m unittest discover -s <dir> -t <dir> -p 'test_*.py'` 와 같은 표준 라이브러리 발견·실행이지만,
# 발견된 테스트가 0건이거나 전부 skip 이면 (unittest 는 0 으로 끝내므로) 실패로 바꾼다. 테스트 파일이 사라지거나
# import 경로가 틀려 조용히 "통과" 하는 일을 막기 위한 것이다. Python 3.10 이상이면 된다.
run_unittest() {
  local dir="$1"
  log "3/4 python unittest: $dir"
  ( cd "$ROOT" && "$PYTHON_BIN" - "$dir" <<'PY'
import sys, unittest
d = sys.argv[1]
suite = unittest.defaultTestLoader.discover(d, pattern="test_*.py", top_level_dir=d)
if suite.countTestCases() == 0:
    sys.exit(f"ERROR: {d}: 발견된 테스트가 0건이다. test_*.py 위치나 import 경로를 확인한다.")
result = unittest.TextTestRunner(verbosity=1).run(suite)
if not result.wasSuccessful():
    sys.exit(1)
if result.testsRun == 0 or len(result.skipped) >= result.testsRun:
    sys.exit(f"ERROR: {d}: 테스트 {result.testsRun}건이 전부 skip 되어 검증하지 못했다.")
PY
  )
}
run_unittest bench/scale
run_unittest bench/sim
run_unittest bench/agent

# ── 4. LB 통합 구성 한 가지 + 합성 smoke ───────────────────────
log "4/4 LB compose smoke: project=$COMPOSE_PROJECT scratch=$OPS804_SCRATCH lb=127.0.0.1:$OHT_LB_PORT"
mkdir -p "$OPS804_SCRATCH/runs"
STACK_UP=1
compose up -d --build --wait --wait-timeout 300
"$PYTHON_BIN" "$ROOT/bench/lb/verify_pipeline.py" \
  --base-url "http://127.0.0.1:$OHT_LB_PORT" \
  --runs-root "$OPS804_SCRATCH/runs" \
  --device "$OHT_DEVICE_ID" \
  --clickhouse "http://127.0.0.1:$OHT_LB_CLICKHOUSE_HOST_PORT" \
  --ch-user "$OHT_CLICKHOUSE_USER" --ch-password "$OHT_CLICKHOUSE_PASSWORD" \
  --timeout "${OHT_CI_SMOKE_TIMEOUT:-180}"

log "verify PASS: 4단계 모두 성공"
