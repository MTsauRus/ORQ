#!/bin/sh
# OPS-821 · 대시보드 화면(compose.dash.yml)의 조회 api upstream 렌더링. nginx 공식 이미지 entrypoint 가 /docker-entrypoint.d/*.sh 를
# 이름순으로 실행한다(20-envsubst-on-templates.sh 뒤). upstream oht_dash_api 를 /etc/nginx/conf.d/00-oht-dash-upstream.conf(tmpfs)에
# 쓰고, 서버 블록(templates/default.conf.template)은 이 이름만 참조한다. LB 의 infra/lb/docker-entrypoint.d/25-oht-upstreams.sh 와 같은 방식.
#
# 입력(환경변수):
#   OHT_DASH_API_UPSTREAMS  공백으로 구분한 host:port 목록. 예 "192.168.0.15:18081 192.168.0.13:18081"(S1 · S2 api).
#   OHT_DASH_API_UPSTREAM   (예전 키) 위 변수가 비어 있을 때만 쓴다 → 예전 dash.env(S1 한 줄)는 고치지 않아도 그대로 뜬다.
# 동일 가중치 round-robin, sticky 없음 — 두 api 가 같은 ClickHouse · 같은 Kafka 클러스터를 보고, 검색 cursor 는 서버에 상태가 없다.
# max_fails=0: 한 번의 실패로 api 를 빼지 않는다. 실패한 요청은 템플릿의 proxy_next_upstream 이 다른 api 로 한 번 더 보낸다.
# 비어 있거나 형식이 틀리면 조용히 기본값으로 뜨지 않고 바로 실패한다(예전 템플릿과 같은 원칙).
set -eu

out=/etc/nginx/conf.d/00-oht-dash-upstream.conf
list="${OHT_DASH_API_UPSTREAMS:-${OHT_DASH_API_UPSTREAM:-}}"

if [ -z "$list" ]; then
    echo "25-oht-dash-upstream: OHT_DASH_API_UPSTREAMS(또는 OHT_DASH_API_UPSTREAM) 가 비어 있다" >&2
    exit 1
fi

# 항목은 host:port(포트 1~65535), host 는 IP 리터럴 또는 DNS 이름, 같은 항목 두 번 금지.
seen=" "
for entry in $list; do
    host="${entry%:*}"; port="${entry##*:}"
    if [ "$host" = "$entry" ] || [ -z "$host" ] || [ -z "$port" ]; then
        echo "25-oht-dash-upstream: 항목은 host:port 여야 한다: '$entry'" >&2; exit 1
    fi
    case "$port" in ''|*[!0-9]*) echo "25-oht-dash-upstream: 포트가 숫자가 아니다: '$entry'" >&2; exit 1;; esac
    if [ "$port" -lt 1 ] || [ "$port" -gt 65535 ]; then echo "25-oht-dash-upstream: 포트 범위 밖: '$entry'" >&2; exit 1; fi
    case "$host" in *[!A-Za-z0-9._-]*) echo "25-oht-dash-upstream: host 에 허용되지 않는 글자: '$entry'" >&2; exit 1;; esac
    case "$seen" in *" $entry "*) echo "25-oht-dash-upstream: 같은 항목이 두 번: '$entry'" >&2; exit 1;; esac
    seen="$seen$entry "
done

{
    echo "# OPS-821 · 25-oht-dash-upstream.sh 가 기동 때 생성. 손으로 고치지 않는다."
    echo "upstream oht_dash_api {"
    # 공유 메모리: worker 들이 round-robin 순번을 같이 쓴다. 없으면 worker 마다 첫 요청을 첫 api 로 보내 한쪽에 몰린다(시험 18:2).
    echo "    zone oht_dash_api 64k;"
    for entry in $list; do
        echo "    server $entry max_fails=0;"
    done
    echo "    keepalive 16;"
    echo "}"
} > "$out"

echo "25-oht-dash-upstream: oht_dash_api=[$list] → $out"
