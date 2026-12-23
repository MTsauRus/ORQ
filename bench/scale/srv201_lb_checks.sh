#!/usr/bin/env bash
# SRV-201 LB 경유 확인: 전송 8 MiB 초과는 LB 413(source:lb), 같은 내용 gzip은 LB를 지나 수신 서버 413 INFLATED_TOO_LARGE,
# Kafka 중단 중 POST는 503 KAFKA_UNAVAILABLE(LB 504로 바뀌지 않음), 복귀 뒤 재전송 200.
#
# 전용 프로젝트 oht-lb-scale만 쓴다. Kafka를 잠깐 멈췄다가 반드시 다시 켠다. 입력은 합성.
#   docker compose --env-file infra/lb/lb.scale.env.example -p oht-lb-scale -f infra/compose.lb.scale.yml --profile scale2 up -d --wait
#   bash bench/scale/srv201_lb_checks.sh
#
# Git Bash(Windows): docker compose exec에 컨테이너 경로를 넘기므로 MSYS_NO_PATHCONV=1을 쓴다. 그래서 임시 파일은
# /tmp가 아니라 저장소 상대 경로(data/scratch/SRV-201/lbtmp)에 둔다.
set -u
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/../.."
C="docker compose --env-file infra/lb/lb.scale.env.example -p oht-lb-scale -f infra/compose.lb.scale.yml --profile scale2"
LB=${LB:-http://127.0.0.1:18100}
TMP=data/scratch/SRV-201/lbtmp
rm -rf "$TMP"; mkdir -p "$TMP"
FAIL=0
ok()  { echo "PASS $*"; }
bad() { echo "FAIL $*"; FAIL=$((FAIL+1)); }

echo "== 1. 전송 8 MiB 초과는 LB가 직접 413(source:lb)"
head -c $((8*1024*1024 + 1)) /dev/zero | tr '\0' 'x' > "$TMP/big.ndjson"
code=$(curl -s -o "$TMP/r1" -w '%{http_code}' -H 'Content-Type: application/x-ndjson' --data-binary @"$TMP/big.ndjson" "$LB/api/v1/logs")
body=$(cat "$TMP/r1")
[ "$code" = 413 ] && echo "$body" | grep -q '"source":"lb"' && ok "8 MiB+1 비압축 -> 413 $body" || bad "8 MiB+1 -> $code $body"
gzip -c "$TMP/big.ndjson" > "$TMP/big.gz"
code=$(curl -s -o "$TMP/r2" -w '%{http_code}' -H 'Content-Type: application/x-ndjson' -H 'Content-Encoding: gzip' --data-binary @"$TMP/big.gz" "$LB/api/v1/logs")
body=$(cat "$TMP/r2")
echo "$body" | grep -q '"error":"INFLATED_TOO_LARGE"' && ! echo "$body" | grep -q '"source":"lb"' && [ "$code" = 413 ] \
  && ok "같은 내용 gzip(전송 $(wc -c < "$TMP/big.gz") bytes) -> LB 통과, 수신 서버 413 INFLATED_TOO_LARGE" || bad "gzip -> $code $body"

echo "== 2. Kafka 중단 중 POST -> 503 KAFKA_UNAVAILABLE(LB 504 아님)"
SRC="/logs/lbcheck-$(date -u +%Y%m%dT%H%M%SZ)/OHT-LBC/SideLogger/SIDEA_kafka.jsonl"
AT=$(date -u +%Y-%m-%dT%H:%M:%S.000Z)
printf '{"device_id":"OHT-LBC","source":"%s","offset":0,"collected_at":"%s","raw":"{\\"time\\":\\"%s\\",\\"lvl\\":\\"INFO\\",\\"grp\\":\\"LBC\\",\\"ev\\":\\"KAFKA_DOWN\\",\\"data\\":{}}"}\n' "$SRC" "$AT" "$AT" > "$TMP/one.ndjson"
$C stop kafka >/dev/null 2>&1 && ok "kafka 중단"
trap '$C start kafka >/dev/null 2>&1' EXIT
t0=$(date +%s.%N)
code=$(curl -s -o "$TMP/r3" -D "$TMP/h3" -w '%{http_code}' --max-time 40 -H 'Content-Type: application/x-ndjson' --data-binary @"$TMP/one.ndjson" "$LB/api/v1/logs")
t1=$(date +%s.%N)
body=$(cat "$TMP/r3"); ra=$(grep -i '^Retry-After' "$TMP/h3" | tr -d '\r')
secs=$(awk -v a="$t0" -v b="$t1" 'BEGIN{printf "%.1f", b-a}')
[ "$code" = 503 ] && echo "$body" | grep -q KAFKA_UNAVAILABLE && ok "Kafka 중단 -> 503 KAFKA_UNAVAILABLE, $ra, ${secs}초" || bad "Kafka 중단 -> $code $body (${secs}초)"
$C start kafka >/dev/null 2>&1; trap - EXIT
$C up -d --no-build --wait --wait-timeout 180 kafka >/dev/null 2>&1 && ok "kafka 복귀(healthy)"
for _ in $(seq 1 60); do
  code=$(curl -s -o /dev/null -w '%{http_code}' -H 'Content-Type: application/x-ndjson' --data-binary @"$TMP/one.ndjson" "$LB/api/v1/logs")
  [ "$code" = 200 ] && break; sleep 2
done
[ "$code" = 200 ] && ok "복귀 뒤 같은 요청 재전송 -> 200" || bad "복귀 뒤 재전송 -> $code"

rm -rf "$TMP"
echo "RESULT failures=$FAIL"
exit $FAIL
