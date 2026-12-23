#!/usr/bin/env bash
# BUF-306 짧은 보존 확인 — 같은 project(같은 named volume)의 브로커에서 시험 토픽의 닫힌 세그먼트가 보존 시간 뒤 지워지는지 본다.
#
#   PROJECT=buf306-persist bash bench/queue/kafka_retention_check.sh
#
# 운영 토픽(oht.logs.v1, 7일 · 결정 0006)은 건드리지 않는다. 시험 토픽 하나를 만들어
#   retention.ms=RETENTION_MS(기본 60초) · segment.ms=SEGMENT_MS(기본 10초)
# 로 둔다. 둘을 함께 낮춰야 한다: Kafka는 닫힌(roll된) 세그먼트 단위로 지우므로 segment.ms가 7일 기본값이면
# 보존 시간을 줄여도 줄들이 열린 세그먼트에 남는다. 세그먼트는 segment.ms가 지난 뒤 다음 쓰기가 올 때 닫힌다.
# 삭제는 브로커의 보존 점검(log.retention.check.interval.ms, 기본 5분)마다 일어나므로 보존 시간보다 최대 그만큼 늦다.
#
# 순서: 묶음 3개를 SEGMENT_MS보다 길게 띄워 쓴다(세그먼트 3개) → 10초마다 시작 offset · 세그먼트 파일을 적는다
#       → 시작 offset이 앞 두 묶음을 넘으면(닫힌 세그먼트 삭제) 끝. 최대 WAIT_S(기본 480초).
# 값은 지어낸 문자열(buf306-retention-<묶음>-<번호>)이다. 결과: bench/results/buf306/retention/ (git 추적 안 함)
# 끝나면 시험 토픽을 지운다(KEEP_TOPIC=1이면 남김).

set -euo pipefail
export MSYS_NO_PATHCONV=1

PROJECT=${PROJECT:-buf306-persist}
TOPIC=${TOPIC:-buf306.retention-check}
RETENTION_MS=${RETENTION_MS:-60000}
SEGMENT_MS=${SEGMENT_MS:-10000}
PER_BATCH=${PER_BATCH:-100}
WAIT_S=${WAIT_S:-480}
KAFKA="${PROJECT}-kafka-1"
OUT=bench/results/buf306/retention
rm -rf "$OUT"; mkdir -p "$OUT"
T0=$(date +%s)
log() { printf '%s\t%s\t%s\n' "$(( $(date +%s) - T0 ))" "$(date -u +%H:%M:%SZ)" "$*" | tee -a "$OUT/timeline.tsv"; }
kbin() { docker exec -i "$KAFKA" "/opt/kafka/bin/$1" --bootstrap-server localhost:9092 "${@:2}"; }
offset_at() { kbin kafka-get-offsets.sh --topic "$TOPIC" --time "$1" | awk -F: '{print $3}'; }
segments() { docker exec "$KAFKA" sh -c "ls /var/lib/kafka/data/${TOPIC}-0/ | grep '\.log' | tr '\n' ' '"; }

docker inspect -f '{{range .Mounts}}{{if eq .Destination "/var/lib/kafka/data"}}kafka data: {{.Type}} {{if eq .Type "volume"}}{{.Name}}{{else}}{{.Source}}{{end}}{{end}}{{end}}' "$KAFKA" \
  | tee "$OUT/mount.txt"
kbin kafka-configs.sh --describe --entity-type brokers --entity-name 1 --all 2>/dev/null \
  | grep -E "log.retention.check.interval.ms|log.initial.task.delay" | sed 's/^ *//' | cut -d' ' -f1 | tee "$OUT/broker.txt"
kbin kafka-topics.sh --delete --topic "$TOPIC" >/dev/null 2>&1 || true
sleep 2
kbin kafka-topics.sh --create --topic "$TOPIC" --partitions 1 --replication-factor 1 \
  --config "retention.ms=$RETENTION_MS" --config "segment.ms=$SEGMENT_MS" >/dev/null
log "토픽 생성 retention.ms=$RETENTION_MS segment.ms=$SEGMENT_MS"

for b in 1 2 3; do
  seq 1 "$PER_BATCH" | sed "s/^/buf306-retention-$b-/" | kbin kafka-console-producer.sh --topic "$TOPIC" >/dev/null
  log "묶음 $b 씀 → 시작 offset $(offset_at -2) · 끝 offset $(offset_at -1) · 세그먼트 $(segments)"
  (( b < 3 )) && sleep $(( SEGMENT_MS / 1000 + 5 ))
done
WRITTEN_AT=$(date +%s)
CLOSED=$(( PER_BATCH * 2 ))

deleted=no
while (( $(date +%s) - WRITTEN_AT < WAIT_S )); do
  sleep 10
  start=$(offset_at -2)
  log "시작 offset $start · 세그먼트 $(segments)"
  if (( start >= CLOSED )); then deleted=yes; break; fi
done
elapsed=$(( $(date +%s) - WRITTEN_AT ))
{
  echo "topic           $TOPIC (retention.ms=$RETENTION_MS segment.ms=$SEGMENT_MS, $PER_BATCH records x 3 batches)"
  cat "$OUT/mount.txt"
  echo "broker          $(tr '\n' ' ' < "$OUT/broker.txt")"
  echo "closed deleted  $deleted (start offset >= $CLOSED) after ${elapsed}s from the last write"
  echo "final           start=$(offset_at -2) end=$(offset_at -1) segments=$(segments)"
} | tee "$OUT/summary.txt"
[[ ${KEEP_TOPIC:-0} == 1 ]] || kbin kafka-topics.sh --delete --topic "$TOPIC" >/dev/null
[[ $deleted == yes ]]
