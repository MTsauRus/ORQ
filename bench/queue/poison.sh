#!/usr/bin/env bash
# BUF-303 봉투 결함 주입 — 합성 결함 메시지 3종을 원 토픽(oht.logs.v1)에 직접 넣는다.
# 수집 서버를 거치지 않고 들어온 메시지(수동 발행 · 버그 · 버전 순서 실수)를 흉내 낸다.
#
#   bash bench/queue/poison.sh <run> <n> [<tag>]
#
#   종류마다 n건. key = POISON-<tag>-<i>(장비 ID 자리, 파티션에 흩어진다). source는 <run>/... 이라서
#   verify.py가 같은 실행으로 묶어 본다(결함은 저장되면 안 되므로 섞여 저장되면 '200 없이 저장'으로 드러난다).
#     MALFORMED_JSON              JSON이 아닌 값
#     UNSUPPORTED_SCHEMA_VERSION  schema_version 2(봉투만 담은 v2 모양)
#     INVALID_OFFSET              v1 모양인데 offset -1(전에는 ClickHouse가 묶음째 거부하는 독 묶음)
#
# 값은 전부 지어낸 것이다(대외비 §0). 원문 줄 없음.
# 환경변수: COMPOSE(기본 단일 브로커 구성) · TOPIC(기본 oht.logs.v1)

set -euo pipefail
export MSYS_NO_PATHCONV=1

RUN=${1:?usage: poison.sh <run> <n> [<tag>]}
N=${2:-10}
TAG=${3:-p}
COMPOSE=${COMPOSE:-docker compose -p oht-prototype -f infra/compose.prototype.yml}
TOPIC=${TOPIC:-oht.logs.v1}
NOW=$(date -u +%Y-%m-%dT%H:%M:%S.000Z)

lines() {
  local i k src
  for i in $(seq 1 "$N"); do
    k="POISON-${TAG}-$(printf %03d "$i")"
    src="${RUN}/${k}/SideLogger/SIDEA_20300101_00.jsonl"
    printf '%s|not json %s %s\n' "$k" "$TAG" "$i"
    printf '%s|{"schema_version":2,"device_id":"%s","source":"%s","offset":%d,"collected_at":"%s","received_at":"%s","raw":"{}"}\n' \
      "$k" "$k" "$src" "$((i * 10))" "$NOW" "$NOW"
    printf '%s|{"schema_version":1,"device_id":"%s","source":"%s","offset":-1,"log_family":"SideLogger","log_type":"SIDEA","collected_at":"%s","received_at":"%s","event_time":"%s","event_time_source":"collected_at","level":"","event_group":"","event_name":"","data_json":"","parse_status":"INVALID","parse_error":"MALFORMED_JSON","raw":"synthetic"}\n' \
      "$k" "$k" "$src" "$NOW" "$NOW" "$NOW"
  done
}

lines | $COMPOSE exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 \
  --topic "$TOPIC" --reader-property parse.key=true --reader-property 'key.separator=|'
echo "poison: $((N * 3)) record(s) to $TOPIC (tag $TAG, run $RUN)"
