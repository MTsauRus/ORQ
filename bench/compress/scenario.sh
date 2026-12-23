#!/usr/bin/env bash
# BUF-301 전송 압축 실측 — 같은 입력(시뮬레이터 같은 seed · 시작 시각)으로 비압축 / gzip을 나란히 돌리고,
# 상호운용 · 복구 시험을 한다. 결과(숫자만)는 bench/results/buf301/<이름>/, 생성 로그 · 캡처 본문은 data/scratch/BUF-301/.
#
#   bash bench/compress/scenario.sh up                       전용 프로젝트(oht-buf301) kafka · clickhouse · backend 기동
#   bash bench/compress/scenario.sh backlog-input            밀린 전송용 60분치 입력을 한 번 만든다(--speed 0)
#   bash bench/compress/scenario.sh s0 <이름> [분]           실시간 비압축 → 캡처 수신기(묶음 본문을 data/scratch에 저장)
#   bash bench/compress/scenario.sh live <이름> <gzip|identity> [분]    실시간 생성을 따라 읽으며 전송(S1, 기본 10분)
#   bash bench/compress/scenario.sh backlog <이름> <gzip|identity>      60분치를 처음부터 한꺼번에 전송(S2)
#   bash bench/compress/scenario.sh producer <none|lz4|zstd|default> [batch.size]
#                                                            backend를 프로듀서 설정으로 다시 띄운다(default = 오버레이 없이)
#   bash bench/compress/scenario.sh r1 <이름>                혼합: 차량 2대(gzip · 비압축) 동시 3분
#   bash bench/compress/scenario.sh r2 <이름>                반례: SRV-201 이전 서버에 gzip 60초 → 같은 주소를 SRV-201 서버로 교체
#   bash bench/compress/scenario.sh r3 <이름>                gzip 전송 중 서버 60초 중단 → 재시작
#   bash bench/compress/scenario.sh r4 <이름>                되돌리기: 서버 중단 중 gzip → 비압축으로 바꿔 재시작 → 서버 재시작
#   bash bench/compress/scenario.sh r5 <이름>                LB 경유(compose.lb.yml, 프로젝트 oht-buf301-lb, compose의 agent 서비스 기본값)
#   bash bench/compress/scenario.sh down                     보조 컨테이너 정리 · 프로젝트 정지(데이터는 남김)
#
# 환경변수
#   COMPOSE   compose 명령. backend 이미지는 SRV-201(gzip 수신) 이후 코드여야 한다(기본은 이 저장소의 compose).
#   COMPOSE_LB  r5용 LB compose 명령(기본 compose.lb.yml + bench/compress/buf301-lb.env.example)
#   OLD_IMAGE r2의 SRV-201 이전 backend 이미지(기본 oht-prototype-backend:latest). 시작 전에 gzip을 415로 거절하는지 확인한다.
#   SCRATCH   생성 로그 · 에이전트 상태 · 캡처 위치(기본 data/scratch/BUF-301). 반드시 data/ 아래
#
# 입력은 data/oht-log-simulator/ohtsim.pyz 출력이다(대외비 §0). 생성 로그 · 캡처 본문은 SCRATCH 밖으로 복사하지 않는다.
# 결과 폴더에는 건수 · 크기 · 시간 · CPU 같은 숫자만 남는다.

set -euo pipefail
export MSYS_NO_PATHCONV=1

CMD=${1:?usage: scenario.sh up|backlog-input|s0|live|backlog|producer|r1|r2|r3|r4|r5|down}
COMPOSE=${COMPOSE:-docker compose --env-file bench/compress/buf301.env.example -p oht-buf301 -f infra/compose.prototype.yml}
COMPOSE_LB=${COMPOSE_LB:-docker compose --env-file bench/compress/buf301-lb.env.example -p oht-buf301-lb -f infra/compose.lb.yml}
SCRATCH=${SCRATCH:-data/scratch/BUF-301}
RUNS=$SCRATCH/runs
STATE=$SCRATCH/agent-state
TEMPLATE=$SCRATCH/backlog-template
OUT_ROOT=${OUT_ROOT:-bench/results/buf301}
NET=${NET:-oht-buf301_default}
BACKEND=${BACKEND:-oht-buf301-backend-1}
KAFKA=${KAFKA:-oht-buf301-kafka-1}
OLD_IMAGE=${OLD_IMAGE:-oht-prototype-backend:latest}
PYIMG=${PYIMG:-python:3.13-slim}
FBIMG=${FBIMG:-fluent/fluent-bit:5.2.0}
SEED=${SEED:-301}
START=${START:-2026-01-05T09:00:00}
AGENT=buf301-agent

mkdir -p "$RUNS" "$STATE" "$OUT_ROOT"

wp() { (cd "$1" && pwd -W); }  # docker -v에 줄 Windows 경로(Git Bash). Linux에서는 pwd와 같다.
if ! (cd . && pwd -W) >/dev/null 2>&1; then wp() { (cd "$1" && pwd); }; fi

enc_value() { [[ $1 == gzip ]] && echo gzip || echo ""; }  # identity → 빈 값(= 비압축)

# gen <run> <speed> <duration> [vehicles] : 시뮬레이터를 백그라운드로 실행. 끝나기를 기다리려면 docker wait buf301-gen-<run>
gen() {
  # 중단된 이전 시도의 파일 · 에이전트 위치 DB가 남아 있으면 지운다(같은 seed라 내용은 같지만 파일이 섞이지 않게).
  rm -rf "${RUNS:?}/$1" "${STATE:?}/$1"
  mkdir -p "$RUNS/$1"
  docker rm -f "buf301-gen-$1" >/dev/null 2>&1 || true
  docker run -d --name "buf301-gen-$1" -v "$(wp data/oht-log-simulator)":/sim:ro -v "$(wp "$RUNS")":/runs "$PYIMG" \
    python /sim/ohtsim.pyz --out "/runs/$1" --seed "$SEED" --start "$START" --profile peak \
    --vehicles "${4:-1}" --speed "$2" --duration "$3" --quiet >/dev/null
}

gen_wait() {
  docker wait "buf301-gen-$1" >/dev/null
  docker rm "buf301-gen-$1" >/dev/null
}

# agent_up <컨테이너> <run> <장비> <gzip|identity> [host] [port] : 실행 폴더만 mount, 실행별 위치 DB · 버퍼.
# 같은 컨테이너 이름으로 다시 부르면 같은 상태(DB · 버퍼)를 이어 쓴다. 에포크 초를 출력한다.
agent_up() {
  local name=$1 run=$2 dev=$3 mode=$4 host=${5:-backend} port=${6:-8080}
  local st="$STATE/$run/$name"
  mkdir -p "$st/db" "$st/buffer"
  docker rm -f "$name" >/dev/null 2>&1 || true
  docker run -d --name "$name" --network "$NET" \
    -e OHT_DEVICE_ID="$dev" -e OHT_INGEST_HOST="$host" -e OHT_INGEST_PORT="$port" \
    -e OHT_AGENT_LOG_LEVEL=info -e OHT_AGENT_COMPRESS="$(enc_value "$mode")" \
    -v "$(wp "$RUNS/$run")":"/logs/$run":ro \
    -v "$(wp "$st/db")":/fluent-bit/db -v "$(wp "$st/buffer")":/fluent-bit/buffer \
    -v "$(wp agent/fluent-bit)/fluent-bit.conf":/fluent-bit/etc/fluent-bit.conf:ro \
    "$FBIMG" >/dev/null
  date +%s.%N
}

agent_probe() {  # agent_probe <출력 파일> <에이전트 컨테이너>
  docker run --rm --pid "container:$2" --network "container:$2" -v "$(wp bench/compress)":/b:ro "$PYIMG" \
    python /b/agent_probe.py > "$1"
}

# snap <결과 폴더> <표지> : 서버 메트릭 · 서버 프로세스 CPU · Kafka 파티션 크기(숫자만)
snap() {
  local d="$1/snap-$2"
  mkdir -p "$d"
  date +%s.%N > "$d/t"
  docker exec "$BACKEND" cat /proc/1/stat > "$d/backend-stat.txt" 2>/dev/null || true
  local m
  for m in "oht.ingest.body.bytes?tag=encoding:gzip" "oht.ingest.body.bytes?tag=encoding:identity" \
           "oht.ingest.inflated.bytes?tag=encoding:gzip" "oht.ingest.inflated.bytes?tag=encoding:identity" \
           "http.server.requests?tag=uri:/api/v1/logs" "oht.ingest.requests?tag=result:accepted" "process.cpu.time"; do
    docker exec "$BACKEND" curl -s "http://127.0.0.1:8080/actuator/metrics/$m" \
      > "$d/metric-$(echo "$m" | tr '?:/=' '____').json" 2>/dev/null || true
  done
  docker exec "$KAFKA" /opt/kafka/bin/kafka-log-dirs.sh --bootstrap-server localhost:9092 --describe \
    --topic-list oht.logs.v1 2>/dev/null | grep '^{' > "$d/kafka-log-dirs.json" || true
}

meta() {  # meta <결과 폴더> key=value ...
  local f="$1/meta.json" first=1
  shift
  {
    printf '{'
    printf '"utc":"%s","seed":"%s","start":"%s","backend_image":"%s","agent_image":"%s","git":"%s"' \
      "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$SEED" "$START" \
      "$(docker inspect -f '{{.Image}}' "$BACKEND" 2>/dev/null | cut -c1-19)" "$FBIMG" "$(git rev-parse --short HEAD)"
    for kv in "$@"; do printf ',"%s":"%s"' "${kv%%=*}" "${kv#*=}"; done
    printf '}\n'
  } > "$f"
}

verify() {  # verify <결과 폴더> <run> <추가 인자...>
  local out=$1 run=$2
  shift 2
  docker run --rm --network "$NET" -v "$(wp bench/compress)":/b:ro -v "$(wp "$RUNS")":/runs:ro \
    -v "$(wp "$out")":/out "$PYIMG" \
    python /b/verify.py --runs-root /runs --run "$run" --clickhouse http://clickhouse:8123 --out /out/verify.json "$@"
}

fresh_out() {
  local out="$OUT_ROOT/$1"
  rm -rf "$out"
  mkdir -p "$out"
  echo "$out"
}

T0=$(date +%s)
at() {  # at <초> : 시나리오 시작부터 그 초까지 기다린다
  local wait=$(( T0 + $1 - $(date +%s) ))
  if (( wait > 0 )); then sleep "$wait"; fi
}
event() { printf '%s\t%s\n' "$(( $(date +%s) - T0 ))" "$1" | tee -a "$OUT/events.tsv"; }

case $CMD in
  up)
    $COMPOSE up -d --wait kafka clickhouse backend
    ;;

  backlog-input)
    rm -rf "$TEMPLATE"
    mkdir -p "$TEMPLATE"
    docker run --rm -v "$(wp data/oht-log-simulator)":/sim:ro -v "$(wp "$TEMPLATE")":/out "$PYIMG" \
      python /sim/ohtsim.pyz --out /out --seed "$SEED" --start "$START" --profile peak --vehicles 1 \
      --speed 0 --duration "${2:-60m}" --quiet >/dev/null
    find "$TEMPLATE" -name '*.jsonl' | wc -l
    ;;

  s0)  # 캡처: 수집 서버 대신 capture_sink.py로 보낸다. 본문은 SCRATCH/capture/<이름>/에만 저장
    NAME=${2:?name}; MIN=${3:-5}
    OUT=$(fresh_out "$NAME"); CAP="$SCRATCH/capture/$NAME"
    rm -rf "$CAP"; mkdir -p "$CAP"
    docker rm -f buf301-capture >/dev/null 2>&1 || true
    docker run -d --name buf301-capture --network "$NET" -v "$(wp bench/compress)":/b:ro -v "$(wp "$CAP")":/cap \
      "$PYIMG" python -u /b/capture_sink.py --port 8080 --log /cap/requests.jsonl --save-dir /cap/bodies >/dev/null
    sleep 2
    gen "$NAME" 1 "${MIN}m"
    T_AGENT=$(agent_up "$AGENT" "$NAME" OHT-0001 identity buf301-capture 8080)
    meta "$OUT" scenario=s0 mode=identity run="$NAME" minutes="$MIN" agent_started_at="$T_AGENT"
    gen_wait "$NAME"
    sleep 10
    agent_probe "$OUT/agent-end.json" "$AGENT"
    docker rm -f "$AGENT" buf301-capture >/dev/null
    wc -l < "$CAP/requests.jsonl"
    ;;

  live)
    NAME=${2:?name}; MODE=${3:?gzip|identity}; MIN=${4:-10}
    OUT=$(fresh_out "$NAME")
    snap "$OUT" start
    gen "$NAME" 1 "${MIN}m"
    T_AGENT=$(agent_up "$AGENT" "$NAME" OHT-0001 "$MODE")
    meta "$OUT" scenario=live mode="$MODE" run="$NAME" minutes="$MIN" agent_started_at="$T_AGENT"
    gen_wait "$NAME"
    verify "$OUT" "$NAME" --device OHT-0001 --wait 180 --agent-started-at "$T_AGENT"
    agent_probe "$OUT/agent-end.json" "$AGENT"
    snap "$OUT" end
    docker rm -f "$AGENT" >/dev/null
    ;;

  backlog)
    NAME=${2:?name}; MODE=${3:?gzip|identity}
    [[ -d $TEMPLATE ]] || { echo "먼저 backlog-input"; exit 1; }
    OUT=$(fresh_out "$NAME")
    rm -rf "${RUNS:?}/$NAME" "${STATE:?}/$NAME"; mkdir -p "$RUNS/$NAME"
    cp -r "$TEMPLATE/." "$RUNS/$NAME/"
    snap "$OUT" start
    T_AGENT=$(agent_up "$AGENT" "$NAME" OHT-0001 "$MODE")
    meta "$OUT" scenario=backlog mode="$MODE" run="$NAME" agent_started_at="$T_AGENT"
    verify "$OUT" "$NAME" --device OHT-0001 --wait 900 --agent-started-at "$T_AGENT"
    agent_probe "$OUT/agent-end.json" "$AGENT"
    snap "$OUT" end
    docker rm -f "$AGENT" >/dev/null
    ;;

  producer)
    COMP=${2:?none|lz4|zstd|default}
    if [[ $COMP == default ]]; then
      $COMPOSE up -d --no-build --force-recreate --wait backend
    else
      SPRING_KAFKA_PRODUCER_COMPRESSION_TYPE=$COMP SPRING_KAFKA_PRODUCER_BATCH_SIZE=${3:-16384} \
        $COMPOSE -f bench/compress/compose.producer.yml up -d --no-build --force-recreate --wait backend
    fi
    docker exec "$BACKEND" sh -c 'env | grep ^SPRING_KAFKA_PRODUCER || true'
    ;;

  r1)  # 혼합: 같은 서버에 gzip 차량과 비압축 차량이 동시에
    NAME=${2:?name}
    OUT=$(fresh_out "$NAME")
    snap "$OUT" start
    gen "$NAME" 1 3m 2
    T_A=$(agent_up "$AGENT" "$NAME" OHT-0001 gzip)
    agent_up "$AGENT-2" "$NAME" OHT-0002 identity >/dev/null
    meta "$OUT" scenario=r1 run="$NAME" agent_started_at="$T_A" devices="OHT-0001:gzip,OHT-0002:identity"
    gen_wait "$NAME"
    verify "$OUT" "$NAME" --device OHT-0001 --device OHT-0002 --wait 180 --agent-started-at "$T_A"
    agent_probe "$OUT/agent-end.json" "$AGENT"
    agent_probe "$OUT/agent-2-end.json" "$AGENT-2"
    snap "$OUT" end
    docker rm -f "$AGENT" "$AGENT-2" >/dev/null
    ;;

  r2)  # 반례: 서버보다 차량 gzip을 먼저 켜면. 차량 설정의 주소(buf301-ingest)는 그대로 두고 그 뒤의 수신 서버를 바꾼다
    NAME=${2:?name}
    OUT=$(fresh_out "$NAME")
    NEW_IMAGE=${NEW_IMAGE:-$(docker inspect -f '{{.Config.Image}}' "$BACKEND")}
    ingest_up() {  # ingest_up <컨테이너> <이미지> : ingest 역할 하나를 별칭 buf301-ingest로 띄우고 준비될 때까지 기다린다
      docker rm -f "$1" >/dev/null 2>&1 || true
      docker run -d --name "$1" --network "$NET" --network-alias buf301-ingest \
        -e SPRING_PROFILES_ACTIVE=ingest -e SPRING_KAFKA_BOOTSTRAP_SERVERS=kafka:9092 -e OHT_INGEST_SOURCE_ROOT=/logs \
        -e JAVA_TOOL_OPTIONS="-Xmx384m" "$2" >/dev/null
      for _ in $(seq 60); do
        docker exec "$1" curl -fsS http://127.0.0.1:8080/actuator/health/liveness >/dev/null 2>&1 && return 0
        sleep 2
      done
      return 1
    }
    ingest_up buf301-old "$OLD_IMAGE"
    # 옛 서버가 정말 gzip을 거절하는지 먼저 확인(합성 봉투 1줄).
    OLD_STATUS=$(docker run --rm --network "$NET" "$PYIMG" python -c '
import gzip, json, urllib.request, urllib.error
line = json.dumps({"device_id": "TEST-0001", "source": "/logs/r/TEST-0001/SideLogger/SIDEA_20300101_00.jsonl",
                   "offset": 0, "collected_at": "2030-01-01T00:00:00Z", "raw": "synthetic"}).encode() + b"\n"
req = urllib.request.Request("http://buf301-ingest:8080/api/v1/logs", data=gzip.compress(line), method="POST",
                             headers={"Content-Type": "application/x-ndjson", "Content-Encoding": "gzip"})
try:
    print(urllib.request.urlopen(req, timeout=10).status)
except urllib.error.HTTPError as e:
    print(e.code)')
    echo "old server gzip -> $OLD_STATUS"
    [[ $OLD_STATUS == 415 ]] || { echo "OLD_IMAGE가 gzip을 415로 거절하지 않는다($OLD_STATUS). 시험 중단"; exit 1; }
    : > "$OUT/events.tsv"
    T0=$(date +%s)
    gen "$NAME" 1 3m
    T_AGENT=$(agent_up "$AGENT" "$NAME" OHT-0001 gzip buf301-ingest 8080)
    event "agent gzip -> old server (415)"
    at 60
    agent_probe "$OUT/agent-before-switch.json" "$AGENT"
    docker stop buf301-old >/dev/null
    event "old server stopped"
    ingest_up buf301-new "$NEW_IMAGE"
    event "buf301-ingest -> SRV-201 server ready"
    meta "$OUT" scenario=r2 mode=gzip run="$NAME" agent_started_at="$T_AGENT" old_image="$OLD_IMAGE" \
      new_image="$NEW_IMAGE" old_status="$OLD_STATUS"
    gen_wait "$NAME"
    verify "$OUT" "$NAME" --device OHT-0001 --wait 180 --allow-missing --agent-started-at "$T_AGENT"
    agent_probe "$OUT/agent-end.json" "$AGENT"
    docker rm -f "$AGENT" buf301-old buf301-new >/dev/null
    ;;

  r3)  # gzip 전송 중 서버 중단 → 재시작
    NAME=${2:?name}
    OUT=$(fresh_out "$NAME")
    : > "$OUT/events.tsv"
    T0=$(date +%s)
    gen "$NAME" 1 4m
    T_AGENT=$(agent_up "$AGENT" "$NAME" OHT-0001 gzip)
    meta "$OUT" scenario=r3 mode=gzip run="$NAME" agent_started_at="$T_AGENT"
    event "agent gzip start"
    at 60
    $COMPOSE stop backend >/dev/null
    event "backend stopped"
    at 120
    $COMPOSE up -d --no-build --wait backend >/dev/null
    event "backend started"
    gen_wait "$NAME"
    verify "$OUT" "$NAME" --device OHT-0001 --wait 300 --agent-started-at "$T_AGENT"
    agent_probe "$OUT/agent-end.json" "$AGENT"
    docker rm -f "$AGENT" >/dev/null
    ;;

  r4)  # 되돌리기: 서버가 멈춘 동안 gzip 묶음이 쌓인 차량을 비압축으로 바꿔 재시작
    NAME=${2:?name}
    OUT=$(fresh_out "$NAME")
    : > "$OUT/events.tsv"
    T0=$(date +%s)
    gen "$NAME" 1 4m
    T_AGENT=$(agent_up "$AGENT" "$NAME" OHT-0001 gzip)
    meta "$OUT" scenario=r4 run="$NAME" agent_started_at="$T_AGENT"
    event "agent gzip start"
    at 40
    snap "$OUT" before-stop
    $COMPOSE stop backend >/dev/null
    event "backend stopped"
    at 70
    agent_probe "$OUT/agent-gzip-before-switch.json" "$AGENT"
    docker stop -t 10 "$AGENT" >/dev/null
    agent_up "$AGENT" "$NAME" OHT-0001 identity >/dev/null
    event "agent restarted as identity (same buffer/db)"
    at 100
    $COMPOSE up -d --no-build --wait backend >/dev/null
    event "backend started"
    gen_wait "$NAME"
    verify "$OUT" "$NAME" --device OHT-0001 --wait 300 --agent-started-at "$T_AGENT"
    agent_probe "$OUT/agent-end.json" "$AGENT"
    snap "$OUT" end
    docker rm -f "$AGENT" >/dev/null
    ;;

  r5)  # LB 경유. compose.lb.yml의 agent 서비스를 기본값 그대로(OHT_AGENT_COMPRESS 없음 → gzip) 띄운다
    NAME=${2:?name}
    LB_SCRATCH=${LB_SCRATCH:-$SCRATCH/lb}
    OUT=$(fresh_out "$NAME")
    NET=oht-buf301-lb_default BACKEND=oht-buf301-lb-backend-1 KAFKA=oht-buf301-lb-kafka-1
    RUNS=$LB_SCRATCH/runs
    mkdir -p "$RUNS"
    $COMPOSE_LB up -d --wait lb kafka clickhouse backend
    snap "$OUT" start
    gen "$NAME" 1 3m
    $COMPOSE_LB up -d --no-deps agent
    T_AGENT=$(date +%s.%N)
    meta "$OUT" scenario=r5 run="$NAME" agent_started_at="$T_AGENT" \
      agent_compress_env="$(docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' oht-buf301-lb-agent-1 | grep ^OHT_AGENT_COMPRESS= || true)"
    gen_wait "$NAME"
    verify "$OUT" "$NAME" --device OHT-0001 --wait 180
    agent_probe "$OUT/agent-end.json" oht-buf301-lb-agent-1
    snap "$OUT" end
    $COMPOSE_LB stop agent >/dev/null
    ;;

  down)
    docker rm -f "$AGENT" "$AGENT-2" buf301-capture buf301-old buf301-new >/dev/null 2>&1 || true
    $COMPOSE stop
    ;;

  *)
    echo "unknown command: $CMD"; exit 1 ;;
esac
