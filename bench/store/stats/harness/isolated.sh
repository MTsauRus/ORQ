#!/usr/bin/env bash
# DSH-525 격리 ClickHouse(검증 전용). 공식 단일 바이너리로 작업 폴더 안에서만 도는 서버를 띄우고,
# infra/clickhouse/init/001~ 을 그대로 적용한 뒤 gen.py 가짜 데이터를 넣는다. Docker · 기존 DB와 무관하다.
#
#   isolated.sh start <clickhouse 바이너리> <작업 폴더> <http 포트> <tcp 포트> [lz4]
#   isolated.sh load  <clickhouse 바이너리> <작업 폴더> <tcp 포트>      # 병합을 멈추고 묶음마다 part 하나로 넣음
#   isolated.sh stop  <작업 폴더>
#
# lz4: 26.10 이상에서 Java client-v2 0.10.0을 쓰려면 필요(배포 compose의 zz-oht-dist-network-compression.xml과 같은 값).
# 주의: SYSTEM STOP MERGES는 서버를 다시 시작하면 풀린다. 병합 전 상태가 필요하면 재시작 뒤 load를 다시 한다.
# 주의: migration 007 이후 같은 내용 블록은 insert_deduplicate=0으로도 버려진다 → 묶음마다 다른 insert_deduplication_token을 준다.
set -euo pipefail
ROOT=$(git rev-parse --show-toplevel)
cmd=${1:?start|load|stop}
case "$cmd" in
start)
  BIN=${2:?바이너리}; W=$(realpath -m "${3:?작업 폴더}"); HP=${4:?http 포트}; TP=${5:?tcp 포트}; LZ4=${6:-}
  mkdir -p "$W"/{data,tmp,user_files,log}
  prof='<default/>'
  [ "$LZ4" = lz4 ] && prof='<default><network_compression_method>lz4</network_compression_method></default>'
  cat > "$W/config.xml" <<EOF
<clickhouse>
  <logger><level>warning</level><log>$W/log/server.log</log><errorlog>$W/log/err.log</errorlog><console>0</console></logger>
  <listen_host>127.0.0.1</listen_host>
  <http_port>$HP</http_port>
  <tcp_port>$TP</tcp_port>
  <path>$W/data/</path>
  <tmp_path>$W/tmp/</tmp_path>
  <user_files_path>$W/user_files/</user_files_path>
  <mark_cache_size>268435456</mark_cache_size>
  <max_server_memory_usage_to_ram_ratio>0.2</max_server_memory_usage_to_ram_ratio>
  <users><default><password></password><networks><ip>127.0.0.1</ip></networks><profile>default</profile><quota>default</quota></default></users>
  <profiles>$prof</profiles>
  <quotas><default/></quotas>
  <query_log><database>system</database><table>query_log</table><flush_interval_milliseconds>1000</flush_interval_milliseconds></query_log>
</clickhouse>
EOF
  # watchdog을 꺼도 기록한 PID가 서버를 감싼 프로세스일 수 있다(실측). stop은 설정 경로로도 찾는다
  (cd "$W" && CLICKHOUSE_WATCHDOG_ENABLE=0 nohup "$BIN" server --config-file="$W/config.xml" > "$W/log/stdout.log" 2>&1 & echo $! > "$W/server.pid")
  for _ in $(seq 1 60); do curl -s -m 1 "http://127.0.0.1:$HP/ping" > /dev/null && break; sleep 0.5; done
  curl -s -m 2 "http://127.0.0.1:$HP/ping" | grep -q Ok || { echo "서버가 뜨지 않음(로그: $W/log)" >&2; exit 1; }
  for f in "$ROOT"/infra/clickhouse/init/0*.sql; do
    "$BIN" client --port "$TP" --multiquery < "$f" > /dev/null || { echo "migration 실패: $f" >&2; exit 1; }
  done
  echo "서버 $("$BIN" client --port "$TP" -q 'SELECT version()') · http 127.0.0.1:$HP · migration $(ls "$ROOT"/infra/clickhouse/init/0*.sql | wc -l)개 적용"
  ;;
load)
  BIN=${2:?바이너리}; W=$(realpath -m "${3:?작업 폴더}"); TP=${4:?tcp 포트}
  python3 -I "$ROOT/bench/store/stats/harness/gen.py" "$W" > /dev/null
  python3 -I - "$W/insert.sql" "$W/batches" <<'PY'
import os, sys
src, d = sys.argv[1], sys.argv[2]; os.makedirs(d, exist_ok=True)
for n, b in enumerate(x.strip('\n') for x in open(src).read().split('\n;\n') if x.strip()):
    head, _, body = b.partition('\n')
    open(f'{d}/{n:03d}.head', 'w').write(head); open(f'{d}/{n:03d}.jsonl', 'w').write(body + '\n')
PY
  C=("$BIN" client --port "$TP")
  "${C[@]}" -q "SYSTEM STOP MERGES oht.logs_v2"; "${C[@]}" -q "SYSTEM STOP MERGES oht.log_failures"
  "${C[@]}" -q "TRUNCATE TABLE oht.logs_v2"; "${C[@]}" -q "TRUNCATE TABLE oht.log_failures"
  n=0
  for h in "$W"/batches/*.head; do
    n=$((n + 1))
    "${C[@]}" --async_insert=0 --insert_deduplication_token="dsh525-batch-$n" --query "$(cat "$h")" < "${h%.head}.jsonl"
  done
  "${C[@]}" -q "SELECT table, count() AS parts, sum(rows) AS rows FROM system.parts WHERE database = 'oht' AND active AND table IN ('logs_v2', 'log_failures') GROUP BY table ORDER BY table FORMAT TSV"
  ;;
stop)
  W=$(realpath -m "${2:?작업 폴더}")
  [ -f "$W/server.pid" ] || { echo "server.pid 없음: $W" >&2; exit 1; }
  # 기록한 PID가 감싼 프로세스일 수 있어(서버가 한 번 더 갈라짐) 이 작업 폴더 설정으로 뜬 서버도 함께 찾는다
  pat=$(printf '%s' "--config-file=$W/config.xml" | sed 's/[][\.*^$+?(){}|]/\\&/g')
  pids="$(cat "$W/server.pid") $(pgrep -f -- "$pat" || true)"
  [ -n "${pids// /}" ] || { echo "멈출 서버를 찾지 못함: $W" >&2; exit 1; }
  kill $pids 2> /dev/null || true
  for _ in $(seq 1 60); do alive=0; for p in $pids; do kill -0 "$p" 2> /dev/null && alive=1; done; [ $alive = 0 ] && break; sleep 0.5; done
  if [ $alive = 1 ]; then echo "서버가 30초 안에 내려가지 않음(pid $pids)" >&2; exit 1; fi
  pid=$pids
  rm -f "$W/server.pid"; echo "서버 정지(pid $pid)"
  ;;
*) echo "start|load|stop" >&2; exit 2 ;;
esac
