#!/usr/bin/env bash
# BUF-302 compose 실측 시나리오 — 합성 부하를 흘리면서 저장소 · 브로커를 멈췄다 살리고, 큐 상태와 identity를 남긴다.
#
#   bash bench/queue/scenario.sh v1    파티션 · 워커 분담 + 칸별 건수 = murmur2 계산 확인 (장애 없음)
#   bash bench/queue/scenario.sh v2    ClickHouse 정지 → 재시작 (수락 지속 · 적체 · 복구)
#   bash bench/queue/scenario.sh v3    Kafka(1대) 정지 → 재시작 (200 금지)
#   bash bench/queue/scenario.sh v4    3브로커에서 1대 · 2대 정지 → 재시작 (ISR 부족 시 200 금지). compose.kafka3.yml 필요
#   bash bench/queue/scenario.sh v6    저장을 멈춘 채 보존을 30초로 줄여 Kafka가 실제로 지우게 한다 (보존 만료 유실 감지).
#                                      감지 건수(health queue.retentionLostRecords) = verify의 누락 건수여야 한다.
#                                      일부러 유실을 만드는 시험이다. 끝나면 보존을 7일(기본값)로 되돌린다
#
# BUF-303 (결과 bench/results/buf303/<시나리오>/)
#   bash bench/queue/scenario.sh c1    저장 뒤 commit 전 강제 종료: 결함 주입 표지를 켜고 backend를 다시 만든 뒤 부하.
#                                      첫 INSERT 직후 JVM이 멈추고(exit 137) compose가 다시 띄운다. 끝나면 표지 없이 다시 만든다
#   bash bench/queue/scenario.sh c2    재배정 + 저장 장애: backend 2대(compose.store2.yml). ClickHouse 정지 → backend-2 강제 종료
#                                      (SIGKILL, 자동 재시작 막음) → ClickHouse 재시작 → backend-2 재시작
#   bash bench/queue/scenario.sh c3    격리: 격리를 켜고 부하 중 결함 3종 주입(poison.sh) → 격리 토픽 메시지 상한을 64 byte로 줄여
#                                      격리 쓰기 실패(commit 정지) → 되돌림 → 끝난 뒤 재투입 미리 보기 · 실행 · 다시 미리 보기
#   c1~c3은 OHT_PIPELINE_CONCURRENCY · OHT_PIPELINE_MONITOR_INTERVAL을 이 스크립트를 부르는 셸에서 넘긴다(backend를 다시 만든다):
#     OHT_PIPELINE_CONCURRENCY=4 OHT_PIPELINE_MONITOR_INTERVAL=1s PY=... bash bench/queue/scenario.sh c1
#
# 사전 준비(프로젝트 루트). 새 토픽에서 시작하려면 먼저 `docker compose -p oht-prototype -f infra/compose.prototype.yml down -v`로
#   Kafka · ClickHouse 볼륨을 함께 지운다(BUF-306부터 Kafka 데이터도 named volume. 지우지 않으려면 COMPOSE로 다른 -p 이름을 준다):
#   OHT_PIPELINE_CONCURRENCY=4 docker compose -p oht-prototype -f infra/compose.prototype.yml up -d --build kafka clickhouse backend
#
# 환경변수
#   PY       파이썬 실행 명령(기본 python). 로컬 파이썬이 없으면 compose 네트워크 안에서 돌린다:
#            PY="docker run --rm --network oht-prototype_default -v $(pwd -W)/bench:/bench python:3.13-slim python" \
#            BENCH=/bench API=http://backend:8080 CH=http://clickhouse:8123 bash bench/queue/scenario.sh v2
#   BENCH    PY가 보는 bench 폴더 경로(기본 bench)
#   API · CH 수집 서버 · ClickHouse 주소(기본 127.0.0.1:18080 · 127.0.0.1:18123)
#   HOST_API v6에서 이 스크립트(호스트)가 health를 읽는 주소(기본 http://127.0.0.1:18080)
#   COMPOSE  compose 명령(기본 단일 브로커 구성. v4는 오버레이 포함으로 자동 설정)
#   DEVICES · LINES  합성 장비 수 · 장비당 초당 줄 수(기본 200 · 20 = 4,000줄/초)
#
# 입력은 load.py · poison.sh가 지어낸 줄뿐이다(대외비 §0). 결과는 bench/results/buf30x/<시나리오>/ (git 추적 안 함).

set -euo pipefail
export MSYS_NO_PATHCONV=1

SCENARIO=${1:?usage: scenario.sh v1|v2|v3|v4|v6|c1|c2|c3}
PY=${PY:-python}
BENCH=${BENCH:-bench}
API=${API:-http://127.0.0.1:18080}
CH=${CH:-http://127.0.0.1:18123}
DEVICES=${DEVICES:-200}
LINES=${LINES:-20}
if [[ $SCENARIO == v4 ]]; then
  COMPOSE=${COMPOSE:-docker compose -p oht-prototype -f infra/compose.prototype.yml -f infra/compose.kafka3.yml}
elif [[ $SCENARIO == c2 ]]; then
  COMPOSE=${COMPOSE:-docker compose -p oht-prototype -f infra/compose.prototype.yml -f infra/compose.store2.yml}
else
  COMPOSE=${COMPOSE:-docker compose -p oht-prototype -f infra/compose.prototype.yml}
fi

ROOT=buf302
[[ $SCENARIO == c* ]] && ROOT=buf303
RUN="${ROOT}-${SCENARIO}-$(date -u +%Y%m%dT%H%M%S)"
HOST_OUT="bench/results/${ROOT}/${SCENARIO}"
PY_OUT="${BENCH}/results/${ROOT}/${SCENARIO}"
HOST_API=${HOST_API:-http://127.0.0.1:18080}
STATE=${OPS809_SCRATCH:-data/scratch/OPS-809}/state
rm -rf "$HOST_OUT"
mkdir -p "$HOST_OUT"
EVENTS="$HOST_OUT/events.tsv"
T0=$(date +%s)
printf 't\tutc\tevent\n' > "$EVENTS"

event() {
  printf '%s\t%s\t%s\n' "$(( $(date +%s) - T0 ))" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$1" | tee -a "$EVENTS"
}

at() {  # at <초> : 시나리오 시작부터 그 초까지 기다린다
  local wait=$(( T0 + $1 - $(date +%s) ))
  if (( wait > 0 )); then sleep "$wait"; fi
}

start_observe() {
  $PY "$BENCH/queue/observe.py" --api "$API" --interval 1 --out "$PY_OUT/observe.csv" \
    --stop-file "$PY_OUT/.stop" --snapshot "$PY_OUT/health-final.json" &
  OBSERVE_PID=$!
}

start_load() {  # start_load <생성 초>
  $PY "$BENCH/queue/load.py" --api "$API" --devices "$DEVICES" --lines "$LINES" --duration "$1" \
    --run "$RUN" --out "$PY_OUT/load" > "$HOST_OUT/load.log" 2>&1 &
  LOAD_PID=$!
}

finish() {
  set +e
  wait "$LOAD_PID"
  event "load finished (exit $?)"
  $PY "$BENCH/queue/verify.py" --load-dir "$PY_OUT/load" --clickhouse "$CH" --wait 900 | tee "$HOST_OUT/verify.out"
  event "verify finished"
  sleep 5
  touch "$HOST_OUT/.stop"
  wait "$OBSERVE_PID"
  event "observe finished"
}

container() {  # container <service> : 컨테이너 id
  $COMPOSE ps -aq "$1"
}

wait_healthy() {  # wait_healthy <service> [최대 초]
  local deadline=$(( $(date +%s) + ${2:-180} ))
  until [[ "$(docker inspect -f '{{.State.Health.Status}}' "$(container "$1")" 2>/dev/null)" == healthy ]]; do
    if (( $(date +%s) > deadline )); then echo "timeout waiting for $1 healthy" >&2; return 1; fi
    sleep 1
  done
}

consumers() {  # health queue의 그룹 구성원 수(호스트에서 읽음). 못 읽으면 0
  local body
  body=$(curl -sS "$HOST_API/actuator/health" 2>/dev/null) || true
  printf '%s' "$body" | { grep -o '"clientId"' || true; } | wc -l | tr -d ' '
}

wait_consumers() {  # wait_consumers <수> [최대 초]
  local deadline=$(( $(date +%s) + ${2:-120} ))
  until (( $(consumers) == $1 )); do
    if (( $(date +%s) > deadline )); then echo "timeout waiting for $1 consumers" >&2; return 1; fi
    sleep 1
  done
}

replay() {  # replay <dry|run> <출력 파일> : 같은 이미지를 재투입 프로필로 한 번 실행
  local dry=false
  [[ $1 == dry ]] && dry=true
  $COMPOSE run --rm --no-deps -e SPRING_PROFILES_ACTIVE=quarantine-replay     -e OHT_PIPELINE_QUARANTINE_REPLAY_DRY_RUN=$dry backend > "$2" 2>&1 || true
  { grep -h "quarantine replay" "$2" || echo "replay $1: no summary line (see $2)"; } | tee -a "$HOST_OUT/replay-summary.txt"
}

quarantine_max_bytes() {  # quarantine_max_bytes <byte> : 격리 토픽 메시지 상한(작게 하면 브로커가 격리 쓰기를 거부)
  $COMPOSE exec -T kafka /opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:9092     --entity-type topics --entity-name oht.logs.quarantine.v1 --alter --add-config "max.message.bytes=$1"
}

# 시나리오가 backend를 결함 주입 · 격리 설정으로 다시 만드는 경우: 측정을 시작하기 전에 해 둔다.
case "$SCENARIO" in
  c1)
    rm -f "$STATE/backend/buf303-c1-halted"
    OHT_FAULT_HALT_AFTER_INSERT_MARKER=/var/lib/oht-backend/buf303-c1-halted $COMPOSE up -d --no-deps backend
    wait_healthy backend
    ;;
  c2)
    $COMPOSE up -d --no-deps backend backend-2
    wait_healthy backend; wait_healthy backend-2
    wait_consumers $(( 2 * ${OHT_PIPELINE_CONCURRENCY:-1} ))
    ;;
  c3)
    OHT_PIPELINE_QUARANTINE_ENABLED=true $COMPOSE up -d --no-deps backend
    wait_healthy backend
    ;;
esac
# 시간 기준점을 준비(backend 다시 만들기) 뒤로 옮긴다. 아래 at <초>는 부하 시작부터 센다.
T0=$(date +%s)

event "scenario $SCENARIO run=$RUN devices=$DEVICES lines/s/device=$LINES"
start_observe
case "$SCENARIO" in
  v1)
    start_load 180
    finish
    $PY "$BENCH/queue/partition_skew.py" --check-health "$PY_OUT/health-final.json" --check-load "$PY_OUT/load" \
      | tee "$HOST_OUT/skew-check.out"
    ;;
  v2)
    start_load 480
    at 60;  event "stop clickhouse";  $COMPOSE stop clickhouse
    at 360; event "start clickhouse"; $COMPOSE start clickhouse
    finish
    ;;
  v3)
    start_load 240
    at 60;  event "stop kafka";  $COMPOSE stop kafka
    at 120; event "start kafka"; $COMPOSE start kafka
    finish
    ;;
  v4)
    start_load 330
    at 60;  event "stop kafka-3";  $COMPOSE stop kafka-3
    at 120; event "stop kafka-2";  $COMPOSE stop kafka-2
    at 180; event "start kafka-2"; $COMPOSE start kafka-2
    at 210; event "start kafka-3"; $COMPOSE start kafka-3
    finish
    ;;
  v6)
    KAFKA_CONFIGS="$COMPOSE exec -T kafka /opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:9092 \
      --entity-type topics --entity-name oht.logs.v1 --alter"
    event "stop clickhouse"; $COMPOSE stop clickhouse
    start_load 150
    # 세그먼트를 5초마다 닫고 30초 지난 닫힌 세그먼트를 지우게 한다(삭제 점검은 브로커 기본 5분 주기).
    at 60; event "set retention.ms=30000 segment.ms=5000"
    $KAFKA_CONFIGS --add-config retention.ms=30000,segment.ms=5000
    deadline=$(( $(date +%s) + 600 ))
    # -f를 쓰지 않는다: ClickHouse가 멈춘 동안 전체 health는 503이지만 본문은 그대로 온다.
    until curl -sS "${HOST_API:-http://127.0.0.1:18080}/actuator/health" 2>/dev/null \
        | grep -q '"retentionLostRecords":[1-9]' || (( $(date +%s) > deadline )); do sleep 5; done
    at 180; event "retention loss observed or timed out"
    sleep 10
    event "restore retention.ms=604800000"; $KAFKA_CONFIGS --add-config retention.ms=604800000 --delete-config segment.ms
    event "start clickhouse"; $COMPOSE start clickhouse
    finish
    ;;
  c1)
    start_load 120
    # 첫 INSERT 직후 JVM이 스스로 멈춘다(exit 137). compose(restart: on-failure)가 다시 띄운다.
    until [[ -f "$STATE/backend/buf303-c1-halted" ]]; do sleep 0.2; done
    event "halted after insert: $(cat "$STATE/backend/buf303-c1-halted")"
    sleep 3
    wait_healthy backend 300
    event "backend healthy again (restarts=$(docker inspect -f '{{.RestartCount}}' "$(container backend)"))"
    finish
    cp "$STATE/backend/buf303-c1-halted" "$HOST_OUT/halt-marker.txt"
    event "recreate backend without fault injection"
    OHT_FAULT_HALT_AFTER_INSERT_MARKER= $COMPOSE up -d --no-deps backend
    ;;
  c2)
    start_load 300
    at 30;  event "stop clickhouse"; $COMPOSE stop clickhouse
    at 60
    # 강제 종료가 자동 재시작으로 곧바로 되살아나지 않게 막는다(재시작 정책은 210초에 되돌림).
    docker update --restart=no "$(container backend-2)" > /dev/null
    event "kill -9 backend-2 (consumers before: $(consumers))"; docker kill "$(container backend-2)" > /dev/null
    at 150; event "start clickhouse (consumers now: $(consumers))"; $COMPOSE start clickhouse
    at 210
    docker update --restart=on-failure "$(container backend-2)" > /dev/null
    event "start backend-2"; $COMPOSE start backend-2
    finish
    event "consumers at end: $(consumers)"
    ;;
  c3)
    start_load 180
    at 20; event "poison A: 3 kinds x 10"; COMPOSE="$COMPOSE" bash bench/queue/poison.sh "$RUN" 10 a
    at 40; event "quarantine topic max.message.bytes=64 (quarantine writes rejected)"; quarantine_max_bytes 64
    at 45; event "poison B: 3 kinds x 10"; COMPOSE="$COMPOSE" bash bench/queue/poison.sh "$RUN" 10 b
    at 100; event "restore quarantine max.message.bytes"; quarantine_max_bytes 4259840
    finish
    event "replay dry-run"; replay dry "$HOST_OUT/replay-dry.log"
    event "replay run";     replay run "$HOST_OUT/replay-run.log"
    sleep 15
    event "replay dry-run after re-quarantine"; replay dry "$HOST_OUT/replay-dry2.log"
    curl -sS "$HOST_API/actuator/health" > "$HOST_OUT/health-after-replay.json" || true
    event "recreate backend with default quarantine setting"
    # 기본값으로 되돌린다(2026-10-26부터 기본 켜짐). 빈 값(VAR=)으로 넘기면 compose가 빈 문자열을 그대로 넘겨
    # boolean 바인딩이 실패한다. 변수를 아예 뺀다.
    env -u OHT_PIPELINE_QUARANTINE_ENABLED $COMPOSE up -d --no-deps backend
    ;;
  *)
    echo "unknown scenario: $SCENARIO" >&2
    exit 2
    ;;
esac
event "done"
