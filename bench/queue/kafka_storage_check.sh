#!/usr/bin/env bash
# BUF-306 Kafka 저장 위치 확인 — compose 파일마다 Kafka만 띄워 /var/lib/kafka/data 가 실제로 어떤 mount 인지 본다.
#
#   bash bench/queue/kafka_storage_check.sh                 5종 전부, 기본값(named volume)
#   MODE=bind bash bench/queue/kafka_storage_check.sh lb    환경변수로 bind 전환(Linux 호스트 · 폴더째 복사 시험용)
#
# 대상: prototype · lb · lb.scale · kafka3(prototype + 오버레이, 브로커 3개) · store. dist · ci 는 원래 named volume 이다.
# 각 대상을 전용 project(buf306-chk-<대상>)로 띄우고 healthy 를 기다린 뒤 docker inspect 의 Mounts 를 적고,
# 데이터 디렉터리에 Kafka 가 실제로 쓴 파일(meta.properties · __cluster_metadata-0)을 확인한 다음 `down -v` 로 지운다.
# 이 project 는 확인 전용이라 볼륨을 남기지 않는다. 다른 project(oht-prototype 등)는 건드리지 않는다.
# 호스트 포트는 실행 중인 다른 스택과 겹치지 않게 197xx 로 옮긴다. 메시지는 쓰지 않는다(원문 없음).
#
# 결과: bench/results/buf306/storage-check-<MODE>.tsv (git 추적 안 함)
#   target  project  container  type  source  healthy  data_files

set -euo pipefail
export MSYS_NO_PATHCONV=1

MODE=${MODE:-volume}
[[ $MODE == volume || $MODE == bind ]] || { echo "MODE must be volume or bind" >&2; exit 2; }
TARGETS=("$@")
[[ ${#TARGETS[@]} -gt 0 ]] || TARGETS=(prototype lb lb.scale kafka3 store)
OUT=bench/results/buf306
mkdir -p "$OUT"
TSV="$OUT/storage-check-$MODE.tsv"
printf 'target\tproject\tcontainer\ttype\tsource\thealthy\tdata_files\n' > "$TSV"
# bind 경로는 compose 파일 위치(infra/) 기준 상대 경로로 넘긴다. 절대 경로를 주면 그 경로를 쓴다(예: Docker Desktop VM 안 Linux 경로 /var/tmp/…).
BIND_ROOT=${BIND_ROOT:-../data/scratch/BUF-306/storage-check}

# 실행 중인 다른 스택과 포트가 겹치지 않게(기본 19092 · 19192 · 19292 · 19093 · 19094).
export OHT_KAFKA_HOST_PORT=19792 OHT_KAFKA2_HOST_PORT=19793 OHT_KAFKA3_HOST_PORT=19794 OHT_LB_KAFKA_HOST_PORT=19795
# 셸에 남은 덮어쓰기 값이 확인 결과를 바꾸지 않게 지운다. bind 모드에서만 아래에서 다시 준다.
unset OHT_KAFKA_DATA OHT_LB_KAFKA_DATA OHT_STORE_KAFKA_DATA OHT_KAFKA3_DATA_1 OHT_KAFKA3_DATA_2 OHT_KAFKA3_DATA_3

check() {  # check <target> <project> <bind 변수…> -- <compose 인자…> -- <서비스…>
  local target=$1 project=$2; shift 2
  local vars=() files=() services=()
  while [[ $1 != -- ]]; do vars+=("$1"); shift; done; shift
  while [[ $1 != -- ]]; do files+=("$1"); shift; done; shift
  services=("$@")
  local env=()
  if [[ $MODE == bind ]]; then
    local i=1 suffix=''
    for v in "${vars[@]}"; do
      if (( ${#vars[@]} > 1 )); then suffix="-$i"; fi
      env+=("$v=$BIND_ROOT/$target/kafka$suffix"); i=$((i + 1))
    done
  fi
  local compose=(docker compose -p "$project" "${files[@]}")
  if docker ps -a --format '{{.Names}}' | grep -q "^${project}-"; then
    echo "[$target] $project 컨테이너가 이미 있다. 다른 실행일 수 있어 건너뛴다" >&2; return 1
  fi
  echo "[$target] up ${services[*]} ($MODE)"
  env "${env[@]}" "${compose[@]}" up -d --wait --wait-timeout 180 "${services[@]}" >/dev/null 2>&1 \
    || echo "[$target] up --wait 실패(아래 healthy 칸 확인)" >&2
  for s in "${services[@]}"; do
    local c="${project}-${s}-1"
    local mount health files_found
    mount=$(docker inspect -f '{{range .Mounts}}{{if eq .Destination "/var/lib/kafka/data"}}{{.Type}}	{{if eq .Type "volume"}}{{.Name}}{{else}}{{.Source}}{{end}}{{end}}{{end}}' "$c")
    health=$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$c")
    files_found=$(docker exec "$c" sh -c 'ls /var/lib/kafka/data | tr "\n" " "' 2>/dev/null || echo '?')
    printf '%s\t%s\t%s\t%s\t%s\n' "$target" "$project" "$c" "$mount" "$health	$files_found" | tee -a "$TSV"
  done
  env "${env[@]}" "${compose[@]}" down -v --remove-orphans >/dev/null 2>&1
}

for t in "${TARGETS[@]}"; do
  case $t in
    prototype) check prototype buf306-chk-prototype OHT_KAFKA_DATA -- -f infra/compose.prototype.yml -- kafka ;;
    lb)        check lb buf306-chk-lb OHT_LB_KAFKA_DATA -- --env-file infra/lb/lb.env.example -f infra/compose.lb.yml -- kafka ;;
    lb.scale)  check lb.scale buf306-chk-lbscale OHT_LB_KAFKA_DATA -- --env-file infra/lb/lb.scale.env.example \
                 -f infra/compose.lb.scale.yml -- kafka ;;
    kafka3)    check kafka3 buf306-chk-kafka3 OHT_KAFKA3_DATA_1 OHT_KAFKA3_DATA_2 OHT_KAFKA3_DATA_3 -- \
                 -f infra/compose.prototype.yml -f infra/compose.kafka3.yml -- kafka kafka-2 kafka-3 ;;
    store)     check store buf306-chk-store OHT_STORE_KAFKA_DATA -- -f infra/compose.store.yml -- kafka ;;
    *) echo "unknown target: $t" >&2; exit 2 ;;
  esac
done
echo "결과: $TSV"
