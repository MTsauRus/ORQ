#!/usr/bin/env bash
# BUF-304 노이즈 분류 · 요약 측정과 end-to-end 검증. 결과(숫자만)는 bench/results/buf304/, 생성 로그는 data/scratch/BUF-304/.
#
#   bash bench/noise/scenario.sh gen <이름> <peak|daily|idle> <대수> <기간> [map]   시뮬레이터 출력 한 벌(--speed 0, seed 304)
#   bash bench/noise/scenario.sh measure <이름> <라벨> "<조건>"                   파일 기준 분류 · 비중(measure.py)
#   bash bench/noise/scenario.sh up                                              전용 프로젝트(oht-buf304) kafka · clickhouse · backend · frontend
#   bash bench/noise/scenario.sh send <이름>                                     그 실행의 장비마다 Fluent Bit을 띄워 처음부터 전송(밀린 전송)
#   bash bench/noise/scenario.sh wait <이름>                                     파일 줄 수만큼 저장될 때까지 기다림
#   bash bench/noise/scenario.sh verify <이름>                                   E1~E9 대조(verify.py)
#   bash bench/noise/scenario.sh down                                            에이전트 정리 · 프로젝트 정지(데이터는 남김)
#
# 입력은 data/oht-log-simulator/ohtsim.pyz 출력이다(대외비 §0). 생성 로그는 SCRATCH 밖으로 복사하지 않는다.

set -euo pipefail
export MSYS_NO_PATHCONV=1

CMD=${1:?usage: scenario.sh gen|measure|up|send|wait|verify|down}
COMPOSE=${COMPOSE:-docker compose --env-file bench/noise/buf304.env.example -p oht-buf304 -f infra/compose.prototype.yml}
SCRATCH=${SCRATCH:-data/scratch/BUF-304}
RUNS=$SCRATCH/runs
STATE=$SCRATCH/agent-state
OUT=${OUT:-bench/results/buf304}
NET=${NET:-oht-buf304_default}
PYIMG=${PYIMG:-python:3.14-slim}
FBIMG=${FBIMG:-fluent/fluent-bit:5.2.0}
SEED=${SEED:-304}
START=${START:-2026-01-05T09:00:00}
RULES=backend/src/main/resources

mkdir -p "$RUNS" "$STATE" "$OUT"

wp() { (cd "$1" && pwd -W); }  # docker -v에 줄 Windows 경로(Git Bash). Linux에서는 pwd와 같다.
if ! (cd . && pwd -W) >/dev/null 2>&1; then wp() { (cd "$1" && pwd); }; fi

devices_of() { ls "$RUNS/$1"; }

case "$CMD" in
gen)
  name=${2:?name}; profile=${3:?profile}; vehicles=${4:?vehicles}; duration=${5:?duration}; map=${6:-}
  rm -rf "${RUNS:?}/$name"
  mkdir -p "$RUNS/$name"
  extra=()
  [[ $map == map ]] && extra=(--map /sim/map/SMAT_2022_Model_Data_-_LVHM_E.xlsx)
  docker run --rm -v "$(wp data/oht-log-simulator)":/sim:ro -v "$(wp "$RUNS")":/runs "$PYIMG" \
    python /sim/ohtsim.pyz --out "/runs/$name" --seed "$SEED" --start "$START" --profile "$profile" \
    --vehicles "$vehicles" --duration "$duration" --speed 0 --quiet "${extra[@]}" | tail -12
  ;;
measure)
  name=${2:?name}; label=${3:?label}; cond=${4:?condition}
  docker run --rm -v "$(wp bench/noise)":/b:ro -v "$(wp "$RULES")":/rules:ro -v "$(wp "$RUNS")":/runs:ro \
    -v "$(wp "$OUT")":/out "$PYIMG" \
    python -I /b/measure.py --run-dir "/runs/$name" --rules /rules/noise-rules.json --out "/out/$label.json" \
    --label "$label" --condition "$cond"
  ;;
up)
  $COMPOSE up -d --build kafka clickhouse backend frontend
  ;;
send)
  name=${2:?name}
  for dev in $(devices_of "$name"); do
    c="buf304-agent-$dev"
    st="$STATE/$name/$dev"
    mkdir -p "$st/db" "$st/buffer"
    docker rm -f "$c" >/dev/null 2>&1 || true
    docker run -d --name "$c" --network "$NET" \
      -e OHT_DEVICE_ID="$dev" -e OHT_INGEST_HOST=backend -e OHT_INGEST_PORT=8080 \
      -e OHT_AGENT_LOG_LEVEL=warn -e OHT_AGENT_COMPRESS=gzip \
      -v "$(wp "$RUNS/$name")":"/logs/$name":ro \
      -v "$(wp "$st/db")":/fluent-bit/db -v "$(wp "$st/buffer")":/fluent-bit/buffer \
      -v "$(wp agent/fluent-bit)/fluent-bit.conf":/fluent-bit/etc/fluent-bit.conf:ro \
      "$FBIMG" >/dev/null
  done
  date -u +%Y-%m-%dT%H:%M:%SZ
  ;;
wait)
  name=${2:?name}
  want=$(cat "$RUNS/$name"/*/*/*.jsonl "$RUNS/$name"/*/*/*/*.jsonl | wc -l)
  echo "want $want"
  while true; do
    got=$(docker exec oht-buf304-clickhouse-1 clickhouse-client --user oht --password oht_local_dev --query \
      "SELECT count() FROM oht.logs FINAL WHERE startsWith(source, '$name/')")
    echo "$(date -u +%H:%M:%S) stored $got / $want"
    [[ $got -ge $want ]] && break
    sleep 15
  done
  ;;
verify)
  name=${2:?name}
  docker run --rm --network "$NET" -v "$(wp bench/noise)":/b:ro -v "$(wp "$RULES")":/rules:ro \
    -v "$(wp "$RUNS")":/runs:ro -v "$(wp "$OUT")":/out "$PYIMG" \
    python -I /b/verify.py --runs-root /runs --run "$name" --rules /rules/noise-rules.json \
    --api http://backend:8080 --clickhouse http://clickhouse:8123 --out "/out/e2e-$name.json"
  ;;
down)
  docker ps -a --format '{{.Names}}' | grep '^buf304-agent-' | xargs -r docker rm -f >/dev/null
  $COMPOSE stop
  ;;
*)
  echo "unknown command $CMD" >&2
  exit 2
  ;;
esac
