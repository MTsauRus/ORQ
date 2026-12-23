#!/usr/bin/env bash
# BUF-306 Kafka 저장 경로 A/B — Windows bind mount와 named volume을 같은 빈 상태 · 같은 입력 · 같은 시간으로 번갈아 잰다.
#
#   LEVEL=L1 DEVICES=200 LINES=20 WORKERS=32 bash bench/queue/kafka_path_ab.sh
#   LEVEL=L2 DEVICES=500 LINES=60 WORKERS=96 bash bench/queue/kafka_path_ab.sh
#
# 실행 하나(ORDER의 칸 하나)
#   1. project(PROJECT, 기본 buf306-ab)를 `down -v`로 비우고, bind면 새 빈 폴더 data/scratch/BUF-306/ab/<LEVEL>-<NN>/kafka
#   2. compose.prototype.yml의 kafka · clickhouse · backend만 up(에이전트 없음). bind = OHT_KAFKA_DATA=<그 폴더>, volume = 기본값
#   3. 실제 mount 종류를 docker inspect로 남김(mount.txt). 조건과 다르면 그 실행을 멈춘다
#   4. 표본기 시작: observe.py(lag · 저장 상태) · metrics_sample.py(프로듀서 지연 · 동시 처리 수) · docker stats(CPU)
#   5. load.py 합성 부하(장비 DEVICES × 초당 LINES줄 · 동시 송신 WORKERS · DURATION초) → 대기 줄 다 보낼 때까지
#   6. 표본기 정지 → verify.py(누락 · 논리 중복 0 확인) → `down -v` · bind 폴더 삭제
# 끝난 실행(summary.json + verify.json이 있는 칸)은 건너뛴다. 끊기면 같은 명령을 다시 부르면 된다.
#
# 순서는 기본 bind volume bind volume bind volume(ORDER로 바꿈). PC 상태가 시간에 따라 바뀌어도 한쪽에만 몰리지 않게 번갈아 돈다.
# 입력은 load.py가 지어낸 줄뿐이다(대외비 §0). 결과: bench/results/buf306/ab/<LEVEL>/<NN>-<mode>/ (git 추적 안 함)
# 요약: python bench/queue/kafka_path_ab_summary.py bench/results/buf306/ab/<LEVEL>
#
# 전제: 이미지 <PROJECT>-backend가 있어야 한다(빌드는 실행마다 하지 않는다).
#   docker build -f infra/backend/Dockerfile -t buf306-ab-backend backend
# 다른 project(oht-prototype 등)는 건드리지 않는다. 호스트 포트는 겹치지 않게 188xx · 198xx를 쓴다.

set -euo pipefail
export MSYS_NO_PATHCONV=1

LEVEL=${LEVEL:?LEVEL 이름(예 L1)}
DEVICES=${DEVICES:?}
LINES=${LINES:?}
WORKERS=${WORKERS:-32}
DURATION=${DURATION:-120}
LINE_BYTES=${LINE_BYTES:-260}
DRAIN=${DRAIN:-300}
ORDER=${ORDER:-bind volume bind volume bind volume}
PROJECT=${PROJECT:-buf306-ab}
PY_IMAGE=${PY_IMAGE:-python:3.13-slim}
ROOT=bench/results/buf306/ab/$LEVEL
SCRATCH=data/scratch/BUF-306/ab

export OHT_BACKEND_HOST_PORT=18880 OHT_CLICKHOUSE_HOST_PORT=18823 OHT_KAFKA_HOST_PORT=19892
unset OHT_KAFKA_DATA OHT_CLICKHOUSE_DATA OHT_PIPELINE_CONCURRENCY OHT_PIPELINE_PARTITIONS
REPO_W=$(pwd -W 2>/dev/null || pwd)
NET="${PROJECT}_default"
mkdir -p "$ROOT"

compose() { docker compose -p "$PROJECT" -f infra/compose.prototype.yml "$@"; }
pyrun() { docker run --rm --network "$NET" -v "$REPO_W/bench:/bench" "$PY_IMAGE" python "$@"; }

if ! docker image inspect "${PROJECT}-backend" >/dev/null 2>&1; then
  echo "이미지 ${PROJECT}-backend가 없다: docker build -f infra/backend/Dockerfile -t ${PROJECT}-backend backend" >&2; exit 1
fi

{
  echo "level=$LEVEL devices=$DEVICES lines=$LINES workers=$WORKERS duration=$DURATION line_bytes=$LINE_BYTES drain=$DRAIN"
  echo "order=$ORDER project=$PROJECT git=$(git rev-parse --short HEAD) dirty=$(git status --porcelain | wc -l)"
  echo "backend_image=$(docker image inspect -f '{{.Id}}' "${PROJECT}-backend")"
  docker info --format 'docker {{.ServerVersion}} · {{.OperatingSystem}} · cpus {{.NCPU}} · mem {{.MemTotal}} · kernel {{.KernelVersion}}'
  echo "other containers running at start:"; docker ps --format '  {{.Names}} {{.Status}}' | grep -v "^  ${PROJECT}-" || true
} > "$ROOT/env.txt"

i=0
for mode in $ORDER; do
  i=$((i + 1))
  nn=$(printf '%02d' "$i")
  run="$nn-$mode"
  dir="$ROOT/$run"
  if [[ -s "$dir/load/summary.json" && -s "$dir/verify.json" ]]; then
    echo "[$LEVEL $run] 이미 끝남 — 건너뜀"; continue
  fi
  rm -rf "$dir"; mkdir -p "$dir"
  pdir="/bench/results/buf306/ab/$LEVEL/$run"
  state="$SCRATCH/$LEVEL-$nn"
  echo "[$LEVEL $run] $(date -u +%H:%M:%SZ) 준비"

  # 1. 빈 상태
  OPS809_SCRATCH=../$state compose down -v --remove-orphans >/dev/null 2>&1 || true
  rm -rf "$state"; mkdir -p "$state"
  env_args=("OPS809_SCRATCH=../$state")
  if [[ $mode == bind ]]; then
    mkdir -p "$state/kafka"
    env_args+=("OHT_KAFKA_DATA=../$state/kafka")
  elif [[ $mode != volume ]]; then
    echo "알 수 없는 mode: $mode" >&2; exit 2
  fi

  # 2. 기동
  env "${env_args[@]}" docker compose -p "$PROJECT" -f infra/compose.prototype.yml \
    up -d --no-build --wait --wait-timeout 240 kafka clickhouse backend >/dev/null 2>"$dir/compose.log"

  # 3. 실제 mount 확인
  docker inspect -f '{{range .Mounts}}{{if eq .Destination "/var/lib/kafka/data"}}{{.Type}} {{if eq .Type "volume"}}{{.Name}}{{else}}{{.Source}}{{end}}{{end}}{{end}}' \
    "${PROJECT}-kafka-1" > "$dir/mount.txt"
  actual=$(cut -d' ' -f1 "$dir/mount.txt")
  want=$([[ $mode == bind ]] && echo bind || echo volume)
  if [[ $actual != "$want" ]]; then
    echo "[$LEVEL $run] mount가 $actual (기대 $want) — 멈춤" >&2; exit 1
  fi
  printf '{"level":"%s","run":"%s","mode":"%s","mount":"%s","devices":%s,"lines":%s,"workers":%s,"duration":%s,"line_bytes":%s,"started":"%s"}\n' \
    "$LEVEL" "$run" "$mode" "$(cat "$dir/mount.txt" | sed 's/\\/\\\\/g')" "$DEVICES" "$LINES" "$WORKERS" "$DURATION" "$LINE_BYTES" \
    "$(date -u +%Y-%m-%dT%H:%M:%SZ)" > "$dir/run.json"

  # 4. 표본기
  sleep 5
  docker run -d --name "${PROJECT}-observe" --network "$NET" -v "$REPO_W/bench:/bench" "$PY_IMAGE" python \
    /bench/queue/observe.py --api http://backend:8080 --interval 1 --out "$pdir/observe.csv" --stop-file "$pdir/.stop" >/dev/null
  docker run -d --name "${PROJECT}-metrics" --network "$NET" -v "$REPO_W/bench:/bench" "$PY_IMAGE" python \
    /bench/queue/metrics_sample.py --api http://backend:8080 --interval 1 --out "$pdir/metrics.csv" --stop-file "$pdir/.stop" >/dev/null
  (
    echo "t,name,cpu,mem"
    s0=$(date +%s)
    while [[ ! -f "$dir/.stop" ]]; do
      docker stats --no-stream --format "{{.Name}},{{.CPUPerc}},{{.MemUsage}}" \
        "${PROJECT}-kafka-1" "${PROJECT}-backend-1" "${PROJECT}-clickhouse-1" 2>/dev/null \
        | sed "s/^/$(( $(date +%s) - s0 )),/"
    done
  ) > "$dir/stats.csv" &
  stats_pid=$!

  # 5. 부하
  echo "[$LEVEL $run] $(date -u +%H:%M:%SZ) 부하 $DEVICES대 × ${LINES}줄/s · 송신 $WORKERS · ${DURATION}s"
  set +e
  pyrun /bench/queue/load.py --api http://backend:8080 --devices "$DEVICES" --lines "$LINES" --line-bytes "$LINE_BYTES" \
    --workers "$WORKERS" --duration "$DURATION" --drain-timeout "$DRAIN" --run "buf306-$LEVEL-$run" \
    --out "$pdir/load" > "$dir/load.log" 2>&1
  load_rc=$?
  set -e

  # 6. 정리
  touch "$dir/.stop"
  docker wait "${PROJECT}-observe" "${PROJECT}-metrics" >/dev/null 2>&1 || true
  docker rm -f "${PROJECT}-observe" "${PROJECT}-metrics" >/dev/null 2>&1 || true
  wait "$stats_pid" 2>/dev/null || true
  pyrun /bench/queue/verify.py --load-dir "$pdir/load" --clickhouse http://clickhouse:8123 --wait 600 \
    > "$dir/verify.log" 2>&1 || true
  if [[ -s "$dir/load/verify.json" ]]; then cp "$dir/load/verify.json" "$dir/verify.json"; fi
  echo "[$LEVEL $run] $(date -u +%H:%M:%SZ) 끝 load_rc=$load_rc $(tail -1 "$dir/verify.log" | cut -c1-160)"
  OPS809_SCRATCH=../$state compose down -v --remove-orphans >/dev/null 2>&1 || true
  rm -rf "$state"
done
echo "[$LEVEL] 전부 끝. 요약: python bench/queue/kafka_path_ab_summary.py $ROOT"
