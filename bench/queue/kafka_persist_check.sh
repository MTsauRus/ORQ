#!/usr/bin/env bash
# BUF-306 상태 유지 확인 — named volume 위의 Kafka · ClickHouse 상태가 `down`(-v 없이) → `up` 뒤에도 그대로인지,
# 저장 워커가 마지막 commit offset부터 이어 읽는지(유실 0) 본다.
#
#   bash bench/queue/kafka_persist_check.sh
#
# 순서
#   1. 새 project(buf306-persist)로 kafka · clickhouse · backend 기동(compose.prototype.yml 기본값 = named volume)
#   2. 1차 합성 부하 → 전부 저장(lag 0) 확인
#   3. ClickHouse 정지 → 2차 합성 부하(수신은 200, 저장 워커는 실패해 commit 안 함 → lag 생김)
#   4. 스냅샷 A: 토픽 끝 offset 합 · 그룹(oht-store-v1) commit offset 합 · lag
#   5. `down`(-v 없이). 볼륨 두 개가 남았는지 확인
#   6. kafka · clickhouse만 `up` → 스냅샷 B(A와 같아야 한다) + ClickHouse 저장 건수(2단계 끝과 같아야 한다)
#   7. backend `up` → lag 0까지 기다림 → verify.py로 1차 · 2차 각각 누락 0 · 논리 중복 0,
#      INSERT written_rows 합 = 1차 + 2차(이미 저장한 1차를 다시 읽지 않았다)
# 입력은 load.py가 지어낸 줄뿐이다(대외비 §0). 결과: bench/results/buf306/persist/ (git 추적 안 함)
# 끝나도 project를 지우지 않는다(retention 확인이 같은 project를 이어 쓴다). 지우려면 맨 아래 안내의 `down -v`.
#
# 환경변수: PROJECT(기본 buf306-persist) · DEVICES · LINES · DURATION(기본 20 · 10 · 30 → 차수당 6,000줄)

set -euo pipefail
export MSYS_NO_PATHCONV=1

PROJECT=${PROJECT:-buf306-persist}
DEVICES=${DEVICES:-20}
LINES=${LINES:-10}
DURATION=${DURATION:-30}
OUT=bench/results/buf306/persist
# 실행 중인 oht-prototype(18080 · 18123 · 19092) · oht-buf304(18480 · 18523 · 19492)와 겹치지 않는 loopback 포트.
export OHT_BACKEND_HOST_PORT=18780 OHT_CLICKHOUSE_HOST_PORT=18723 OHT_KAFKA_HOST_PORT=19792
export OPS809_SCRATCH=../data/scratch/BUF-306/$PROJECT
unset OHT_KAFKA_DATA OHT_CLICKHOUSE_DATA
COMPOSE=(docker compose -p "$PROJECT" -f infra/compose.prototype.yml)
KAFKA="${PROJECT}-kafka-1"
CH="${PROJECT}-clickhouse-1"
REPO_W=$(pwd -W 2>/dev/null || pwd)
PY=(docker run --rm --network "${PROJECT}_default" -v "$REPO_W/bench:/bench" python:3.13-slim python)

rm -rf "$OUT"; mkdir -p "$OUT"
T0=$(date +%s)
log() { printf '%s\t%s\n' "$(( $(date +%s) - T0 ))" "$*" | tee -a "$OUT/events.tsv"; }

kafka() { docker exec "$KAFKA" "/opt/kafka/bin/$1" --bootstrap-server localhost:9092 "${@:2}"; }
end_offsets() { kafka kafka-get-offsets.sh --topic oht.logs.v1 --time -1 | awk -F: '{s+=$3} END {print s+0}'; }
group_state() {  # "<commit 합> <lag 합>"
  kafka kafka-consumer-groups.sh --describe --group oht-store-v1 2>/dev/null \
    | awk '$2=="oht.logs.v1" {c+=$4; l+=$6} END {print c+0, l+0}'
}
ch() { docker exec "$CH" clickhouse-client --user oht --password oht_local_dev -q "$1"; }
stored() { ch "SELECT count() FROM oht.logs FINAL"; }
inserted_rows() {  # INSERT로 실제 쓴 행 합(병합 전 물리 중복까지 센다)
  ch "SYSTEM FLUSH LOGS" >/dev/null
  ch "SELECT sum(written_rows) FROM system.query_log WHERE type='QueryFinish' AND query_kind='Insert' AND has(tables,'oht.logs')"
}
snapshot() { local e g; e=$(end_offsets); g=$(group_state); echo "end=$e commit=${g% *} lag=${g#* }"; }
wait_lag_zero() {
  for _ in $(seq 1 120); do
    local g; g=$(group_state)
    [[ ${g#* } == 0 && ${g% *} == "$(end_offsets)" ]] && return 0
    sleep 2
  done
  return 1
}
load() {  # load <차수>
  "${PY[@]}" /bench/queue/load.py --api http://backend:8080 --devices "$DEVICES" --lines "$LINES" \
    --duration "$DURATION" --run "buf306-persist-$1" --out "/bench/results/buf306/persist/$1" | tail -1 > "$OUT/load-$1.json"
}

if docker ps -a --format '{{.Names}}' | grep -q "^${PROJECT}-"; then
  echo "$PROJECT 컨테이너가 이미 있다. 새 빈 상태에서 시작하려면 먼저 지운다:" >&2
  echo "  ${COMPOSE[*]} down -v" >&2; exit 1
fi

log "1 up kafka clickhouse backend (기본값 = named volume)"
"${COMPOSE[@]}" up -d --no-build --wait kafka clickhouse backend >/dev/null 2>>"$OUT/compose.log"
docker inspect -f '{{range .Mounts}}{{if eq .Destination "/var/lib/kafka/data"}}{{.Type}} {{.Name}}{{end}}{{end}}' "$KAFKA" \
  | tee "$OUT/kafka-mount.txt"
docker volume inspect -f '{{.Name}} {{.CreatedAt}}' "${PROJECT}_kafka-data" "${PROJECT}_clickhouse-data" > "$OUT/volumes-before.txt"

log "2 1차 부하"
load p1
wait_lag_zero || { log "1차 lag가 0이 안 됨"; exit 1; }
"${PY[@]}" /bench/queue/verify.py --load-dir /bench/results/buf306/persist/p1 --clickhouse http://clickhouse:8123 \
  --wait 120 | tail -1 > "$OUT/verify-p1-before.json"
STORED_P1=$(stored)
log "  1차 저장 $STORED_P1 · $(snapshot)"

log "3 ClickHouse 정지 → 2차 부하(저장 실패 · commit 정지)"
"${COMPOSE[@]}" stop clickhouse >/dev/null 2>>"$OUT/compose.log"
load p2
sleep 5
A=$(snapshot)
log "4 스냅샷 A(down 전): $A"

log "5 down (-v 없이)"
"${COMPOSE[@]}" down >/dev/null 2>&1
docker volume ls --format '{{.Name}}' | grep "^${PROJECT}_" | tee "$OUT/volumes-after-down.txt"

log "6 kafka · clickhouse만 up"
"${COMPOSE[@]}" up -d --no-build --wait kafka clickhouse >/dev/null 2>>"$OUT/compose.log"
docker volume inspect -f '{{.Name}} {{.CreatedAt}}' "${PROJECT}_kafka-data" "${PROJECT}_clickhouse-data" > "$OUT/volumes-after-up.txt"
B=$(snapshot)
STORED_UP=$(stored)
log "  스냅샷 B(up 뒤, 저장 워커 없음): $B · 저장 $STORED_UP"

log "7 backend up → 이어 읽기"
"${COMPOSE[@]}" up -d --no-build --wait backend >/dev/null 2>>"$OUT/compose.log"
wait_lag_zero || { log "재기동 뒤 lag가 0이 안 됨"; exit 1; }
C=$(snapshot)
for p in p1 p2; do
  "${PY[@]}" /bench/queue/verify.py --load-dir "/bench/results/buf306/persist/$p" --clickhouse http://clickhouse:8123 \
    --wait 120 | tail -1 > "$OUT/verify-$p.json"
done
STORED_END=$(stored)
INSERTED=$(inserted_rows)
ACC1=$(sed -n 's/.*"accepted_lines": \([0-9]*\).*/\1/p' "$OUT/load-p1.json")
ACC2=$(sed -n 's/.*"accepted_lines": \([0-9]*\).*/\1/p' "$OUT/load-p2.json")
log "  스냅샷 C(이어 읽은 뒤): $C · 저장 $STORED_END · INSERT 행 합 $INSERTED · 수락 1차 $ACC1 + 2차 $ACC2"

same_ab=$([[ "$A" == "$B" ]] && echo yes || echo no)
same_store=$([[ "$STORED_P1" == "$STORED_UP" ]] && echo yes || echo no)
same_vol=$(diff -q "$OUT/volumes-before.txt" "$OUT/volumes-after-up.txt" >/dev/null && echo yes || echo no)
cat > "$OUT/summary.txt" <<EOF
project            $PROJECT
kafka mount        $(cat "$OUT/kafka-mount.txt")
same volumes       $same_vol (CreatedAt before == after down/up)
snapshot A (down)  $A
snapshot B (up)    $B
offsets/lag same   $same_ab
stored after p1    $STORED_P1
stored after up    $STORED_UP  (same: $same_store)
snapshot C         $C
stored at end      $STORED_END  (accepted p1 $ACC1 + p2 $ACC2 = $((ACC1 + ACC2)))
INSERT rows sum    $INSERTED  (= accepted sum means nothing already stored was read again)
verify p1          $(cat "$OUT/verify-p1.json")
verify p2          $(cat "$OUT/verify-p2.json")
EOF
cat "$OUT/summary.txt"
echo "정리: ${COMPOSE[*]} down -v   (data/scratch/BUF-306/$PROJECT 폴더도 지운다)"
