#!/bin/sh
# OPS-821 · LB 능동 상태 검사(active health check). nginx OSS 에는 능동 검사가 없어(nginx Plus 의 health_check) 이 스크립트가 대신한다.
# nginx 공식 이미지 entrypoint 가 /docker-entrypoint.d/*.sh 를 이름순으로 실행한다(25-oht-upstreams.sh 가 upstream 을 만든 뒤).
# 켜져 있으면 검사 루프를 백그라운드로 띄우고 바로 끝난다. 루프는 nginx 와 같은 컨테이너에서 돈다.
#
# 하는 일(1 초마다, OHT_LB_HC_INTERVAL):
#   1. 00-oht-upstreams.conf 의 모든 server(ingest_pool · api_pool)에 HTTP GET(기본 /actuator/health/liveness)을 동시에 보낸다.
#      2xx · 3xx = 성공, 그 밖(연결 실패 · 시간 초과 · 4xx · 5xx) = 실패. 제한 시간 OHT_LB_HC_TIMEOUT(기본 1 s).
#   2. FALL 번 연속 실패한 server 는 그 줄에 `down` 을 붙이고, RISE 번 연속 성공하면 뗀 뒤 `nginx -s reload`.
#      → 죽은 S 로 요청을 보내지 않는다(MAX_FAILS=0 · proxy_next_upstream 만으로는 매 요청이 죽은 S 를 먼저 찔러 보고 넘어갔다).
#   3. 한 pool 의 server 가 전부 실패하면 아무것도 빼지 않는다(fail-open). 검사 경로가 틀렸거나 LB 쪽 네트워크 문제일 때
#      전부 down 이 되어 모든 요청이 즉시 502 가 되는 것을 막는다. 그때 nginx 는 예전처럼 재시도로 버틴다.
#   4. reload 비용을 잰다: `nginx -s reload` 명령 시간, 새 worker 가 다 뜰 때까지(적용 시간), master CPU, 옛 worker 가
#      연결을 정리하며 남아 있는 수 · 시간, nginx 전체 메모리(RSS).
#   5. 결과를 Prometheus 텍스트로 /run/oht-lb-hc/metrics.prom 에 쓴다. nginx 내부 서버(127.0.0.1:8081/oht-lb-hc/metrics)가 이 파일을
#      내주고, lb-metrics 사이드카(infra/lb/metrics/fluent-bit.conf)가 긁어 :9464 로 함께 낸다 → 관측 에이전트 → Grafana 03 장.
#
# 입력(환경변수, compose.lb.gen.yml 이 genlb.env 값을 넘긴다):
#   OHT_LB_HC_ENABLED              true | false(기본 false — 이 스크립트를 마운트하지 않은 compose 와 같음)
#   OHT_LB_HC_INTERVAL             검사 간격(초, 소수 가능, 기본 1)
#   OHT_LB_HC_TIMEOUT              검사 1 회 제한 시간(초, 소수 가능, 기본 1). 간격보다 길면 한 바퀴가 그만큼 길어진다.
#   OHT_LB_HC_FALL · OHT_LB_HC_RISE   몇 번 연속 실패면 빼고 · 몇 번 연속 성공이면 다시 넣나(기본 3 · 2)
#   OHT_LB_HC_INGEST_PATH · OHT_LB_HC_API_PATH   검사 경로(기본 둘 다 /actuator/health/liveness — Rust · Java ingest, Java api 공통)
#   OHT_LB_HC_BENCH_RELOAD_EVERY   reload 비용 측정용(초, 기본 0 = 끔). 0 보다 크면 상태 변화가 없어도 이 간격마다 reload 한다.
#   OHT_LB_PEER_NAMES              지표 라벨 peer 를 IP 대신 S1 · S2 로("<host>=<이름>" 공백 구분, lb-metrics 와 같은 값)
#
# 로그(docker logs 의 "oht-lb-hc:" 줄): 상태가 바뀔 때 · reload 실패 · fail-open 때만 쓴다(측정용 강제 reload 는 지표만).
# 바깥 요청 경로에는 끼어들지 않는다 — 이 루프가 죽어도 nginx 는 마지막 설정으로 계속 돈다(지표의 갱신 시각이 멈춘다).

RUN=/run/oht-lb-hc
CONF=/etc/nginx/conf.d/00-oht-upstreams.conf
BASE=$RUN/upstreams.base
PIDF=/run/nginx.pid

ENABLED="${OHT_LB_HC_ENABLED:-false}"
INTERVAL="${OHT_LB_HC_INTERVAL:-1}"
TIMEOUT="${OHT_LB_HC_TIMEOUT:-1}"
FALL="${OHT_LB_HC_FALL:-3}"
RISE="${OHT_LB_HC_RISE:-2}"
INGEST_PATH="${OHT_LB_HC_INGEST_PATH:-/actuator/health/liveness}"
API_PATH="${OHT_LB_HC_API_PATH:-/actuator/health/liveness}"
BENCH="${OHT_LB_HC_BENCH_RELOAD_EVERY:-0}"
NAMES="${OHT_LB_PEER_NAMES:-}"

# ─────────────────────────────── entrypoint 단계: 검사하고 루프를 띄운 뒤 끝 ───────────────────────────────
if [ "${1:-}" != "--loop" ]; then
    set -eu
    mkdir -p "$RUN"
    chmod 755 "$RUN"
    case "$ENABLED" in
        true|on|yes|1) ;;
        *) rm -f "$RUN/metrics.prom"
           echo "35-oht-healthcheck: 꺼짐(OHT_LB_HC_ENABLED=$ENABLED) — 죽은 S 우회는 proxy_next_upstream 만"
           exit 0 ;;
    esac
    is_pos() { awk -v v="$1" 'BEGIN { exit !(v ~ /^[0-9]+(\.[0-9]+)?$/ && v + 0 > 0) }'; }
    is_pos "$INTERVAL" || { echo "35-oht-healthcheck: OHT_LB_HC_INTERVAL 은 0 보다 큰 초(예 1 · 0.5): $INTERVAL" >&2; exit 1; }
    is_pos "$TIMEOUT" || { echo "35-oht-healthcheck: OHT_LB_HC_TIMEOUT 은 0 보다 큰 초(예 1): $TIMEOUT" >&2; exit 1; }
    case "$FALL" in ''|*[!0-9]*|0) echo "35-oht-healthcheck: OHT_LB_HC_FALL 은 1 이상 정수: $FALL" >&2; exit 1;; esac
    case "$RISE" in ''|*[!0-9]*|0) echo "35-oht-healthcheck: OHT_LB_HC_RISE 는 1 이상 정수: $RISE" >&2; exit 1;; esac
    case "$BENCH" in ''|*[!0-9]*) echo "35-oht-healthcheck: OHT_LB_HC_BENCH_RELOAD_EVERY 는 0 이상 정수(초): $BENCH" >&2; exit 1;; esac
    for p in "$INGEST_PATH" "$API_PATH"; do
        case "$p" in /*) ;; *) echo "35-oht-healthcheck: 검사 경로는 / 로 시작: $p" >&2; exit 1;; esac
        case "$p" in *[!A-Za-z0-9/._~-]*) echo "35-oht-healthcheck: 검사 경로에 허용되지 않는 글자: $p" >&2; exit 1;; esac
    done
    [ -f "$CONF" ] || { echo "35-oht-healthcheck: $CONF 가 없다(25-oht-upstreams.sh 가 먼저 돌아야 한다)" >&2; exit 1; }
    cp "$CONF" "$BASE"
    # 세션을 떼어 entrypoint 가 끝나도 남는다. entrypoint 가 nginx 로 exec 하면 이 루프의 부모는 nginx master(PID 1)가 된다.
    setsid "$0" --loop </dev/null &
    echo "35-oht-healthcheck: 켜짐 interval=${INTERVAL}s timeout=${TIMEOUT}s fall=$FALL rise=$RISE bench_reload_every=${BENCH}s → $RUN/metrics.prom"
    exit 0
fi

# ─────────────────────────────── 검사 루프 ───────────────────────────────
set +e
SELF=$$

log() { echo "oht-lb-hc: $(date -u +%Y-%m-%dT%H:%M:%SZ) $*"; }
# 마이크로초 시각. busybox date 에는 %N 이 없어 adjtimex(커널 시계, STA_NANO 면 tv_usec 칸이 나노초)를 쓴다.
now_us() {
    adjtimex 2>/dev/null | awk '/tv_sec/ { s = $2 } /tv_usec/ { u = $2 } /status/ { st = $2 }
        END { if (int(st / 8192) % 2 == 1) u = int(u / 1000); printf "%d%06d\n", s, u }'
}
fmt_s() { printf '%d.%06d' $(($1 / 1000000)) $(($1 % 1000000)); }   # 마이크로초 → "초.소수"
to_us() { awk -v v="$1" 'BEGIN { printf "%d\n", v * 1000000 }'; }
INTERVAL_US=$(to_us "$INTERVAL")
BENCH_US=$((BENCH * 1000000))

# server 목록: "pool entry" (25-oht-upstreams.sh 가 만든 원본 기준)
awk '/^upstream [A-Za-z0-9_]+ [{]/ { pool = $2 } /^    server / { print pool, $2 }' "$BASE" > "$RUN/peers"
N=0
POOLS=""
while read -r pool entry; do
    N=$((N + 1))
    host=${entry%:*}
    name=$host
    for pair in $NAMES; do [ "${pair%%=*}" = "$host" ] && name=${pair#*=}; done
    case "$name" in *[!A-Za-z0-9._-]*|'') name=$host;; esac
    case "$pool" in ingest_pool) path=$INGEST_PATH;; api_pool) path=$API_PATH;; *) path=/;; esac
    eval "P_POOL_$N=\$pool P_ENTRY_$N=\$entry P_NAME_$N=\$name P_PATH_$N=\$path"
    eval "P_STATE_$N=1 P_WANT_$N=1 P_FAIL_$N=0 P_OK_$N=0 P_UP_$N=1 P_LAT_$N=0 P_CODE_$N=000 P_NOK_$N=0 P_NFAIL_$N=0 P_TDOWN_$N=0 P_TUP_$N=0"
    case " $POOLS " in *" $pool "*) ;; *) POOLS="$POOLS $pool";; esac
done < "$RUN/peers"
for pool in $POOLS; do eval "FO_$pool=0"; done

# reload 누적 값
for reason in state bench; do for result in ok fail timeout; do eval "R_${reason}_${result}=0"; done; done
HB="5000 10000 25000 50000 100000 250000 500000 1000000 2500000 5000000"   # 적용 시간 히스토그램 경계(마이크로초)
HB_TXT="0.005 0.01 0.025 0.05 0.1 0.25 0.5 1 2.5 5"
j=1; for b in $HB; do eval "HC_$j=0"; j=$((j + 1)); done
H_COUNT=0; H_SUM_US=0; SIG_SUM_US=0; CPU_TICKS=0; LAST_APPLY_US=0; LAST_RELOAD_TS=0
DRAIN_US=0            # 옛 worker 가 남아 있던 시간의 합(worker × 마이크로초)
OLD=""                # reload 로 물러난 옛 worker pid(아직 살아 있는 것)
DRAINING=0            # 그 수
RELOAD_START=0        # 마지막 reload 신호 시각
LAST_DRAIN_US=0       # 마지막 reload 부터 옛 worker 가 모두 끝날 때까지
TICK=$(getconf CLK_TCK 2>/dev/null || echo 100)

master() { m=""; [ -r "$PIDF" ] && read -r m 2>/dev/null < "$PIDF"; [ -n "$m" ] && [ -d "/proc/$m" ]; }
# master 의 자식 = worker(현재 + 물러나는 중) + 이 루프. 루프 자신은 뺀다. 한 파일 읽기라 측정 자체의 비용이 작다.
kids() { k=""; read -r k 2>/dev/null < "/proc/$m/task/$m/children"; for p in $k; do [ "$p" != "$SELF" ] && printf '%s ' "$p"; done; }
master_ticks() { l=""; read -r l 2>/dev/null < "/proc/$m/stat"; set -- $l; echo $((${14:-0} + ${15:-0})); }
# 옛 worker 가 살아 있던 시간을 더하고(직전 확인 때의 수 × 지난 시간) 아직 남은 것만 남긴다. 다 끝났으면 마지막 종료 대기 시간을 적는다.
drain_tick() {
    dn=$(now_us)
    DRAIN_US=$((DRAIN_US + DRAINING * (dn - DRAIN_PREV)))
    DRAIN_PREV=$dn
    still=""; DRAINING=0
    for p in $OLD; do [ -d "/proc/$p" ] && { still="$still $p"; DRAINING=$((DRAINING + 1)); }; done
    [ -n "$OLD" ] && [ $DRAINING = 0 ] && LAST_DRAIN_US=$((dn - RELOAD_START))
    OLD=$still
}

probe() {  # $1 = server 번호. 결과 "<http_code> <초>" 를 파일로(백그라운드에서 돌아 변수로 못 돌려준다).
    eval "e=\$P_ENTRY_$1 p=\$P_PATH_$1"
    r=$(curl -s -o /dev/null --connect-timeout "$TIMEOUT" -m "$TIMEOUT" -w '%{http_code} %{time_total}' "http://$e$p" 2>/dev/null)
    echo "${r:-000 $TIMEOUT}" > "$RUN/r.$1"
}

render() {  # P_WANT 이 0 인 server 줄 끝에 down 을 붙인 설정을 표준출력으로
    : > "$RUN/down"
    i=1
    while [ $i -le $N ]; do
        eval "w=\$P_WANT_$i"
        [ "$w" = 0 ] && eval "echo \"\$P_POOL_$i \$P_ENTRY_$i\"" >> "$RUN/down"
        i=$((i + 1))
    done
    awk -v downf="$RUN/down" 'BEGIN { while ((getline l < downf) > 0) d[l] = 1 }
        /^upstream [A-Za-z0-9_]+ [{]/ { pool = $2 }
        /^    server / { if ((pool " " $2) in d) sub(/;$/, " down;") }
        { print }' "$BASE"
}

# reload 하고 비용을 잰다. $1 = state | bench. 결과는 RELOAD_RESULT(ok · fail · timeout)
reload() {
    reason=$1
    master || { RELOAD_RESULT=fail; return; }
    cp "$CONF" "$RUN/prev.conf"
    render > "$CONF.oht-tmp" && mv "$CONF.oht-tmp" "$CONF"
    # 지금 받는 중인 worker 만(앞선 reload 에서 물러나는 중인 OLD 는 뺀다)
    old=""; nold=0
    for p in $(kids); do case " $OLD " in *" $p "*) ;; *) old="$old $p"; nold=$((nold + 1));; esac; done
    c0=$(master_ticks)
    ts=$(now_us)
    if out=$(nginx -s reload 2>&1); then
        ts1=$(now_us)
        RELOAD_RESULT=ok
        while :; do   # 새 worker 가 옛 worker 수만큼 다 떴으면 적용 완료
            new=0
            for p in $(kids); do case " $old $OLD " in *" $p "*) ;; *) new=$((new + 1));; esac; done
            [ $new -ge $nold ] && break
            [ $(($(now_us) - ts)) -gt 5000000 ] && { RELOAD_RESULT=timeout; break; }
            sleep 0.002
        done
        te=$(now_us)
        c1=$(master_ticks)
        apply=$((te - ts))
        SIG_SUM_US=$((SIG_SUM_US + ts1 - ts))
        CPU_TICKS=$((CPU_TICKS + c1 - c0))
        H_COUNT=$((H_COUNT + 1)); H_SUM_US=$((H_SUM_US + apply)); LAST_APPLY_US=$apply; LAST_RELOAD_TS=$te
        j=1; for b in $HB; do [ $apply -le $b ] && eval "HC_$j=\$((HC_$j + 1))"; j=$((j + 1)); done
        drain_tick                       # 이전 세대까지 정산한 뒤 이번 옛 worker 를 더한다
        OLD="$OLD $old"; DRAINING=$((DRAINING + nold)); RELOAD_START=$ts
    else
        cp "$RUN/prev.conf" "$CONF"   # 새 설정을 거부했으면 되돌린다(돌고 있는 nginx 는 옛 설정 그대로)
        RELOAD_RESULT=fail
        log "reload 실패($reason): $(echo "$out" | tr '\n' ' ' | cut -c1-300)"
    fi
    eval "R_${reason}_${RELOAD_RESULT}=\$((R_${reason}_${RELOAD_RESULT} + 1))"
}

write_metrics() {
    t=$RUN/metrics.tmp
    {
        echo '# HELP oht_lb_hc_enabled 1 = LB active health check loop running (OPS-821)'
        echo '# TYPE oht_lb_hc_enabled gauge'
        echo 'oht_lb_hc_enabled 1'
        echo '# HELP oht_lb_hc_config Health check settings as labels'
        echo '# TYPE oht_lb_hc_config gauge'
        echo "oht_lb_hc_config{interval=\"$INTERVAL\",timeout=\"$TIMEOUT\",fall=\"$FALL\",rise=\"$RISE\",bench_reload_every=\"$BENCH\"} 1"
        echo '# HELP oht_lb_hc_last_run_timestamp_seconds Unix time of the last finished check round'
        echo '# TYPE oht_lb_hc_last_run_timestamp_seconds gauge'
        echo "oht_lb_hc_last_run_timestamp_seconds $(fmt_s "$1")"
        echo '# HELP oht_lb_hc_loop_seconds Time spent in the last check round (probes, reload, metrics)'
        echo '# TYPE oht_lb_hc_loop_seconds gauge'
        echo "oht_lb_hc_loop_seconds $(fmt_s "$2")"
        echo '# HELP oht_lb_hc_up Last probe result per server (1 ok, 0 failed)'
        echo '# TYPE oht_lb_hc_up gauge'
        i=1; while [ $i -le $N ]; do eval "echo \"oht_lb_hc_up{pool=\\\"\$P_POOL_$i\\\",peer=\\\"\$P_NAME_$i\\\",target=\\\"\$P_ENTRY_$i\\\"} \$P_UP_$i\""; i=$((i + 1)); done
        echo '# HELP oht_lb_hc_state Server state in the nginx upstream (1 receiving, 0 marked down)'
        echo '# TYPE oht_lb_hc_state gauge'
        i=1; while [ $i -le $N ]; do eval "echo \"oht_lb_hc_state{pool=\\\"\$P_POOL_$i\\\",peer=\\\"\$P_NAME_$i\\\",target=\\\"\$P_ENTRY_$i\\\"} \$P_STATE_$i\""; i=$((i + 1)); done
        echo '# HELP oht_lb_hc_probe_seconds Duration of the last probe per server'
        echo '# TYPE oht_lb_hc_probe_seconds gauge'
        i=1; while [ $i -le $N ]; do eval "echo \"oht_lb_hc_probe_seconds{pool=\\\"\$P_POOL_$i\\\",peer=\\\"\$P_NAME_$i\\\",target=\\\"\$P_ENTRY_$i\\\"} \$P_LAT_$i\""; i=$((i + 1)); done
        echo '# HELP oht_lb_hc_probes_total Probes per server by result'
        echo '# TYPE oht_lb_hc_probes_total counter'
        i=1; while [ $i -le $N ]; do
            eval "echo \"oht_lb_hc_probes_total{pool=\\\"\$P_POOL_$i\\\",peer=\\\"\$P_NAME_$i\\\",target=\\\"\$P_ENTRY_$i\\\",result=\\\"ok\\\"} \$P_NOK_$i\""
            eval "echo \"oht_lb_hc_probes_total{pool=\\\"\$P_POOL_$i\\\",peer=\\\"\$P_NAME_$i\\\",target=\\\"\$P_ENTRY_$i\\\",result=\\\"fail\\\"} \$P_NFAIL_$i\""
            i=$((i + 1)); done
        echo '# HELP oht_lb_hc_transitions_total State changes applied per server'
        echo '# TYPE oht_lb_hc_transitions_total counter'
        i=1; while [ $i -le $N ]; do
            eval "echo \"oht_lb_hc_transitions_total{pool=\\\"\$P_POOL_$i\\\",peer=\\\"\$P_NAME_$i\\\",target=\\\"\$P_ENTRY_$i\\\",to=\\\"down\\\"} \$P_TDOWN_$i\""
            eval "echo \"oht_lb_hc_transitions_total{pool=\\\"\$P_POOL_$i\\\",peer=\\\"\$P_NAME_$i\\\",target=\\\"\$P_ENTRY_$i\\\",to=\\\"up\\\"} \$P_TUP_$i\""
            i=$((i + 1)); done
        echo '# HELP oht_lb_hc_failopen 1 = every server of the pool failed, so none is marked down'
        echo '# TYPE oht_lb_hc_failopen gauge'
        for pool in $POOLS; do eval "echo \"oht_lb_hc_failopen{pool=\\\"$pool\\\"} \$FO_$pool\""; done
        echo '# HELP oht_lb_reload_total nginx reloads by reason (state change, bench) and result'
        echo '# TYPE oht_lb_reload_total counter'
        for reason in state bench; do for result in ok fail timeout; do
            eval "echo \"oht_lb_reload_total{reason=\\\"$reason\\\",result=\\\"$result\\\"} \$R_${reason}_${result}\""
        done; done
        echo '# HELP oht_lb_reload_seconds Time from reload signal until all new workers are running'
        echo '# TYPE oht_lb_reload_seconds histogram'
        j=1; for b in $HB_TXT; do eval "echo \"oht_lb_reload_seconds_bucket{le=\\\"$b\\\"} \$HC_$j\""; j=$((j + 1)); done
        echo "oht_lb_reload_seconds_bucket{le=\"+Inf\"} $H_COUNT"
        echo "oht_lb_reload_seconds_sum $(fmt_s $H_SUM_US)"
        echo "oht_lb_reload_seconds_count $H_COUNT"
        echo '# HELP oht_lb_reload_last_seconds Apply time of the last reload'
        echo '# TYPE oht_lb_reload_last_seconds gauge'
        echo "oht_lb_reload_last_seconds $(fmt_s $LAST_APPLY_US)"
        echo '# HELP oht_lb_reload_last_timestamp_seconds Unix time of the last reload'
        echo '# TYPE oht_lb_reload_last_timestamp_seconds gauge'
        echo "oht_lb_reload_last_timestamp_seconds $(fmt_s $LAST_RELOAD_TS)"
        echo '# HELP oht_lb_reload_last_drain_seconds Time from the last reload until every old worker exited (50 ms resolution)'
        echo '# TYPE oht_lb_reload_last_drain_seconds gauge'
        echo "oht_lb_reload_last_drain_seconds $(fmt_s $LAST_DRAIN_US)"
        echo '# HELP oht_lb_reload_signal_seconds_total Time spent in "nginx -s reload" (config parse in the signal process)'
        echo '# TYPE oht_lb_reload_signal_seconds_total counter'
        echo "oht_lb_reload_signal_seconds_total $(fmt_s $SIG_SUM_US)"
        echo '# HELP oht_lb_reload_master_cpu_seconds_total nginx master CPU used during reloads (clock tick resolution)'
        echo '# TYPE oht_lb_reload_master_cpu_seconds_total counter'
        echo "oht_lb_reload_master_cpu_seconds_total $(fmt_s $((CPU_TICKS * 1000000 / TICK)))"
        echo '# HELP oht_lb_nginx_workers nginx worker processes (active = current config, draining = old config finishing connections)'
        echo '# TYPE oht_lb_nginx_workers gauge'
        echo "oht_lb_nginx_workers{state=\"active\"} $3"
        echo "oht_lb_nginx_workers{state=\"draining\"} $4"
        echo '# HELP oht_lb_nginx_draining_worker_seconds_total Sum over time of draining workers (rate = average draining workers)'
        echo '# TYPE oht_lb_nginx_draining_worker_seconds_total counter'
        echo "oht_lb_nginx_draining_worker_seconds_total $(fmt_s $DRAIN_US)"
        echo '# HELP oht_lb_nginx_rss_bytes Resident memory of all nginx processes (master + workers)'
        echo '# TYPE oht_lb_nginx_rss_bytes gauge'
        echo "oht_lb_nginx_rss_bytes $5"
    } > "$t"
    chmod 644 "$t"
    mv "$t" "$RUN/metrics.prom"
}

# nginx 가 뜰 때까지(최대 60 초) 기다린다. entrypoint 가 이 스크립트 다음에 nginx 를 띄운다.
w=0
while ! master; do
    sleep 0.2; w=$((w + 1))
    [ $w -gt 300 ] && { log "nginx master 가 60 초 안에 안 떴다 — 검사 중지"; exit 1; }
done
log "시작 — server $N 개($(tr '\n' ',' < "$RUN/peers" | sed 's/,$//')) · interval ${INTERVAL}s · timeout ${TIMEOUT}s · fall $FALL · rise $RISE · bench_reload_every ${BENCH}s"
LAST_BENCH=$(now_us)
DRAIN_PREV=$(now_us)

while :; do
    t0=$(now_us)
    master || { sleep 1; continue; }

    # 1. 모든 server 를 동시에 검사(지난 결과가 남아 성공으로 읽히지 않게 먼저 지운다)
    rm -f "$RUN"/r.*
    i=1; while [ $i -le $N ]; do probe $i & i=$((i + 1)); done
    wait

    # 2. 연속 성공 · 실패를 세고 원하는 상태(P_WANT)를 정한다
    i=1
    while [ $i -le $N ]; do
        code=000; lat=$TIMEOUT
        read -r code lat < "$RUN/r.$i"
        case "$code" in 2??|3??) ok=1;; *) ok=0;; esac
        eval "st=\$P_STATE_$i f=\$P_FAIL_$i s=\$P_OK_$i"
        if [ $ok = 1 ]; then f=0; s=$((s + 1)); eval "P_NOK_$i=\$((P_NOK_$i + 1))"
        else s=0; f=$((f + 1)); eval "P_NFAIL_$i=\$((P_NFAIL_$i + 1))"; fi
        want=$st
        [ "$st" = 1 ] && [ $f -ge "$FALL" ] && want=0
        [ "$st" = 0 ] && [ $s -ge "$RISE" ] && want=1
        eval "P_FAIL_$i=$f P_OK_$i=$s P_UP_$i=$ok P_LAT_$i=\$lat P_CODE_$i=\$code P_WANT_$i=$want"
        i=$((i + 1))
    done

    # 3. fail-open: pool 의 server 가 전부 빠지게 되면 아무것도 빼지 않는다
    for pool in $POOLS; do
        alive=0; i=1
        while [ $i -le $N ]; do eval "[ \"\$P_POOL_$i\" = $pool ] && [ \$P_WANT_$i = 1 ] && alive=\$((alive + 1))"; i=$((i + 1)); done
        eval "fo=\$FO_$pool"
        if [ $alive = 0 ]; then
            i=1; while [ $i -le $N ]; do eval "[ \"\$P_POOL_$i\" = $pool ] && P_WANT_$i=1"; i=$((i + 1)); done
            [ "$fo" = 0 ] && log "$pool 의 server 가 전부 검사 실패 — 아무것도 빼지 않는다(fail-open). 검사 경로 · LB 네트워크 · 서버 전체 상태를 본다"
            eval "FO_$pool=1"
        else
            [ "$fo" = 1 ] && log "$pool fail-open 해제(살아 있는 server $alive 개)"
            eval "FO_$pool=0"
        fi
    done

    # 4. 바뀐 게 있으면(또는 측정용 강제 간격이 됐으면) reload
    changed=0; i=1
    while [ $i -le $N ]; do eval "[ \$P_WANT_$i != \$P_STATE_$i ] && changed=1"; i=$((i + 1)); done
    if [ $changed = 1 ]; then
        reload state
        if [ "$RELOAD_RESULT" != fail ]; then
            i=1
            while [ $i -le $N ]; do
                eval "w=\$P_WANT_$i st=\$P_STATE_$i"
                if [ "$w" != "$st" ]; then
                    eval "pool=\$P_POOL_$i name=\$P_NAME_$i entry=\$P_ENTRY_$i code=\$P_CODE_$i lat=\$P_LAT_$i"
                    if [ "$w" = 0 ]; then
                        eval "P_TDOWN_$i=\$((P_TDOWN_$i + 1))"
                        log "$pool $name($entry) → down($FALL 회 연속 실패, 마지막 응답 $code · ${lat}s) · reload $(fmt_s $LAST_APPLY_US)s"
                    else
                        eval "P_TUP_$i=\$((P_TUP_$i + 1))"
                        log "$pool $name($entry) → up($RISE 회 연속 성공) · reload $(fmt_s $LAST_APPLY_US)s"
                    fi
                    eval "P_STATE_$i=$w"
                fi
                i=$((i + 1))
            done
        fi
        LAST_BENCH=$t0
    elif [ $BENCH_US -gt 0 ] && [ $((t0 - LAST_BENCH)) -ge $BENCH_US ]; then
        reload bench
        LAST_BENCH=$t0   # 바퀴 시작 시각 기준 — reload 가 끝난 시각으로 잡으면 다음 바퀴가 1 초에 조금 못 미쳐 한 바퀴씩 건너뛴다
    fi

    # 5. 옛 worker(연결을 정리하며 물러나는 중) · 메모리
    drain_tick
    total=0; files="/proc/$m/status"
    for p in $(kids); do total=$((total + 1)); files="$files /proc/$p/status"; done
    active=$((total - DRAINING))
    rss=$(awk '/^VmRSS:/ { s += $2 } END { printf "%d\n", s * 1024 }' $files 2>/dev/null)
    now=$(now_us)
    write_metrics "$now" $((now - t0)) "$active" "$DRAINING" "${rss:-0}"

    # 6. 다음 바퀴까지 쉰다. 옛 worker 가 남아 있으면 50 ms 마다 확인해 종료 대기 시간을 1 초 단위보다 정확히 센다.
    while :; do
        left=$((INTERVAL_US - ($(now_us) - t0)))
        [ $left -le 0 ] && break
        if [ -n "$OLD" ]; then
            [ $left -gt 50000 ] && left=50000
            sleep "$(fmt_s $left)"
            drain_tick
        else
            sleep "$(fmt_s $left)"
            break
        fi
    done
done
