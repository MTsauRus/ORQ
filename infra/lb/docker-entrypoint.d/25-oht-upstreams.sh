#!/bin/sh
# OPS-817 · upstream 블록 렌더링. nginx 공식 이미지의 entrypoint 가 /docker-entrypoint.d/*.sh 를 이름순으로 실행한다
# (20-envsubst-on-templates.sh 뒤). 이 스크립트는 ingest_pool · api_pool 두 upstream 을 /etc/nginx/conf.d/00-oht-upstreams.conf
# (tmpfs) 에 쓴다. 서버 블록(templates/default.conf.template)은 두 이름만 참조한다.
#
# 입력(환경변수):
#   OHT_LB_INGEST_UPSTREAMS   공백으로 구분한 host:port 목록. 예 "192.168.0.15:18080 192.168.0.16:18080"
#   OHT_LB_INGEST_UPSTREAM    (예전 키) 한 대. 위 변수가 비어 있을 때만 쓴다 → 기존 compose 는 변경 없이 그대로 뜬다.
#   OHT_LB_API_UPSTREAMS · OHT_LB_API_UPSTREAM   같은 규칙(조회 API).
#   OHT_LB_UPSTREAM_MAX_FAILS (기본 1) · OHT_LB_UPSTREAM_FAIL_TIMEOUT (기본 10s) — 기본값은 예전 템플릿과 같다(기존 compose 동작 동일).
#       연결 오류 · 타임아웃이 fail_timeout 안에 max_fails 번이면 그 peer 를 fail_timeout 동안 뺀다. peer 가 하나면 nginx 가 무시한다.
#       배치 C′(G 의 LB, peer 2개)는 genlb.env 가 3 / 5s 를 준다(출발값 · 리허설로 조정).
#       503(수신 거절)은 세지 않는다 — proxy_next_upstream 에 http_503 을 넣지 않아 HTTP 상태로는 다음 peer 로 넘기지 않는다(본문 중복 방지).
#   OHT_LB_UPSTREAM_KEEPALIVE (기본 32) — worker 하나가 upstream 블록마다 남겨 두는 유휴 연결 수(총 동시 요청 제한 아님).
#       부족하면 몰릴 때 넘친 연결을 닫고 다음에 새로 맺는다. Docker Desktop(Windows)에서는 닫힌 연결이 호스트 쪽 TIME_WAIT 로
#       120초 남아 동적 포트(기본 16,384개)를 바닥내고, 그때 새 연결이 "Connection refused" 로 보인다.
#   OHT_LB_RESOLVER          Docker 내부 DNS(기본 127.0.0.11). 서비스 이름(IP 가 아닌 호스트)에만 resolve 를 붙인다.
#   OHT_LB_NEXT_UPSTREAM (기본 non_idempotent) — BUF-312 · OPS-821 · 한 서버가 실패했을 때 그 요청을 살아 있는 서버로 넘길지.
#       non_idempotent: (OPS-821 기본) 연결 실패에 더해 **이미 보낸 POST** 도 오류(받는 도중 끊김 · 응답 없이 닫힘) · 시간 초과면
#                다음 peer 로 한 번 더 보낸다. 본문은 LB 가 다 받아 둔 상태(proxy_request_buffering on)라 Fluent Bit 까지 돌아가지 않는다.
#                첫 S 가 Kafka 에 쓰고 응답 전에 죽었으면 중복이 생길 수 있다 — Fluent Bit 재전송과 같은 종류이고 끝(identity)에서 접는다.
#       connect: 연결을 못 맺은 요청(연결 거부 · 연결 시간 초과)만 다음 peer 로 한 번 더 보낸다. 본문이 아직 upstream 에 안 갔으므로
#                중복이 생기지 않는다. 이미 보낸 POST 는 nginx 가 다음 peer 로 넘기지 않는다(BUF-313 때 기본).
#       off:     예전과 같다. 연결 실패도 바로 502 로 끝나고 agent 가 재전송한다.
#       세 값 모두 503(수신 거절) · 4xx 같은 HTTP 응답은 넘기지 않는다 — 과부하를 옆 서버로 옮기지 않게.
#       peer 가 하나면 넘길 곳이 없으므로 어느 값이든 예전과 같다.
#   OHT_LB_NEXT_UPSTREAM_TIMEOUT (기본 10s) — 첫 시도부터 이 시간이 지나면 넘기지 않는다. 연결 시간 초과(3s)는 넘기고,
#       응답을 30s 기다린 끝의 시간 초과(오래 걸린 요청)는 넘기지 않는 경계다 — 느린 S 의 부하를 옆 S 로 두 배로 옮기지 않게.
#   결과는 /etc/nginx/conf.d/oht-next-upstream.inc(확장자가 .conf 가 아니라 http 블록에 자동 포함되지 않음)로 쓰고,
#   templates/default.conf.template 의 각 proxy location 이 include 한다.
#
# 비어 있으면 조용히 기본값으로 뜨지 않고 바로 실패한다(템플릿과 같은 원칙).
set -eu

out=/etc/nginx/conf.d/00-oht-upstreams.conf
next_out=/etc/nginx/conf.d/oht-next-upstream.inc
ingest="${OHT_LB_INGEST_UPSTREAMS:-${OHT_LB_INGEST_UPSTREAM:-}}"
api="${OHT_LB_API_UPSTREAMS:-${OHT_LB_API_UPSTREAM:-}}"
max_fails="${OHT_LB_UPSTREAM_MAX_FAILS:-1}"
fail_timeout="${OHT_LB_UPSTREAM_FAIL_TIMEOUT:-10s}"
keepalive="${OHT_LB_UPSTREAM_KEEPALIVE:-32}"
resolver="${OHT_LB_RESOLVER:-127.0.0.11}"
next_upstream="${OHT_LB_NEXT_UPSTREAM:-non_idempotent}"
next_timeout="${OHT_LB_NEXT_UPSTREAM_TIMEOUT:-10s}"

if [ -z "$ingest" ]; then
    echo "25-oht-upstreams: OHT_LB_INGEST_UPSTREAMS(또는 OHT_LB_INGEST_UPSTREAM) 가 비어 있다" >&2
    exit 1
fi
if [ -z "$api" ]; then
    echo "25-oht-upstreams: OHT_LB_API_UPSTREAMS(또는 OHT_LB_API_UPSTREAM) 가 비어 있다" >&2
    exit 1
fi
case "$max_fails" in ''|*[!0-9]*) echo "25-oht-upstreams: OHT_LB_UPSTREAM_MAX_FAILS 는 정수여야 한다: $max_fails" >&2; exit 1;; esac
case "$fail_timeout" in ''|*[!0-9smh]*) echo "25-oht-upstreams: OHT_LB_UPSTREAM_FAIL_TIMEOUT 은 10s · 1m 같은 nginx 시간이어야 한다: $fail_timeout" >&2; exit 1;; esac
case "$keepalive" in ''|*[!0-9]*) echo "25-oht-upstreams: OHT_LB_UPSTREAM_KEEPALIVE 는 정수여야 한다: $keepalive" >&2; exit 1;; esac
if [ "$keepalive" -lt 1 ]; then echo "25-oht-upstreams: OHT_LB_UPSTREAM_KEEPALIVE 는 1 이상이어야 한다: $keepalive" >&2; exit 1; fi
case "$next_upstream" in non_idempotent|connect|off) ;; *) echo "25-oht-upstreams: OHT_LB_NEXT_UPSTREAM 은 non_idempotent · connect · off 중 하나: $next_upstream" >&2; exit 1;; esac
case "$next_timeout" in ''|*[!0-9smh]*) echo "25-oht-upstreams: OHT_LB_NEXT_UPSTREAM_TIMEOUT 은 10s · 1m 같은 nginx 시간이어야 한다: $next_timeout" >&2; exit 1;; esac

# 목록 검사: 항목은 host:port(포트 1~65535), host 는 IP 리터럴 또는 DNS 이름([A-Za-z0-9.-_]), 같은 항목 두 번 금지.
check_list() {
    name="$1"; list="$2"; seen=" "
    for entry in $list; do
        host="${entry%:*}"; port="${entry##*:}"
        if [ "$host" = "$entry" ] || [ -z "$host" ] || [ -z "$port" ]; then
            echo "25-oht-upstreams: $name 항목은 host:port 여야 한다: '$entry'" >&2; exit 1
        fi
        case "$port" in ''|*[!0-9]*) echo "25-oht-upstreams: $name 포트가 숫자가 아니다: '$entry'" >&2; exit 1;; esac
        if [ "$port" -lt 1 ] || [ "$port" -gt 65535 ]; then echo "25-oht-upstreams: $name 포트 범위 밖: '$entry'" >&2; exit 1; fi
        case "$host" in *[!A-Za-z0-9._-]*) echo "25-oht-upstreams: $name host 에 허용되지 않는 글자: '$entry'" >&2; exit 1;; esac
        case "$seen" in *" $entry "*) echo "25-oht-upstreams: $name 에 같은 항목이 두 번: '$entry'" >&2; exit 1;; esac
        seen="$seen$entry "
    done
}
check_list ingest_pool "$ingest"
check_list api_pool "$api"

# host:port 가 IP 리터럴이면 resolve 를 붙이지 않는다(붙이면 nginx -t 가 거부한다).
is_ip() {
    case "$1" in
        *[!0-9.]*) return 1 ;;
        *) return 0 ;;
    esac
}

emit_upstream() {
    name="$1"; list="$2"
    need_resolver=0
    for entry in $list; do
        host="${entry%:*}"
        is_ip "$host" || need_resolver=1
    done
    echo "upstream $name {"
    echo "    zone $name 64k;"
    if [ "$need_resolver" = 1 ]; then
        echo "    resolver $resolver valid=10s ipv6=off;"
    fi
    for entry in $list; do
        host="${entry%:*}"
        if is_ip "$host"; then res=""; else res=" resolve"; fi
        echo "    server $entry$res max_fails=$max_fails fail_timeout=$fail_timeout;"
    done
    # worker 별 유휴 연결 캐시(총 동시 요청 제한 아님). backend 쪽 유휴 종료보다 먼저 닫는다.
    echo "    keepalive $keepalive;"
    echo "    keepalive_requests 1000;"
    echo "    keepalive_timeout 15s;"
    echo "}"
}

{
    echo "# OPS-817 · 25-oht-upstreams.sh 가 기동 때 생성. 손으로 고치지 않는다."
    echo "# ingest_pool=\"$ingest\" api_pool=\"$api\" max_fails=$max_fails fail_timeout=$fail_timeout keepalive=$keepalive"
    emit_upstream ingest_pool "$ingest"
    emit_upstream api_pool "$api"
} > "$out"

{
    echo "# BUF-312 · OPS-821 · 25-oht-upstreams.sh 가 기동 때 생성(OHT_LB_NEXT_UPSTREAM=$next_upstream). 손으로 고치지 않는다."
    case "$next_upstream" in
        non_idempotent)
            # error · timeout 은 연결 · 본문 전송 · 응답 헤더 읽기 단계의 실패. non_idempotent 가 있어 이미 보낸 POST 도 넘긴다.
            # 첫 시도부터 next_timeout 이 지난 요청(응답 대기 끝의 시간 초과)과 응답이 클라이언트로 나가기 시작한 요청은 넘기지 않는다.
            echo "proxy_next_upstream error timeout non_idempotent;"
            echo "proxy_next_upstream_tries 2;"
            echo "proxy_next_upstream_timeout $next_timeout;"
            ;;
        connect)
            # 이미 보낸 POST 는 nginx 가 넘기지 않는다 → 수집 POST 에서 실제로 넘어가는 것은 "연결을 못 맺은 요청" 이다(GET 은 위와 같다).
            echo "proxy_next_upstream error timeout;"
            echo "proxy_next_upstream_tries 2;"
            echo "proxy_next_upstream_timeout $next_timeout;"
            ;;
        *)
            echo "proxy_next_upstream off;"
            ;;
    esac
} > "$next_out"

echo "25-oht-upstreams: ingest_pool=[$ingest] api_pool=[$api] max_fails=$max_fails fail_timeout=$fail_timeout keepalive=$keepalive next_upstream=$next_upstream($next_timeout) → $out · $next_out"
