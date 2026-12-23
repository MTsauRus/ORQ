"""OPS-806 · 대시보드 8장 배치. 위→아래 = 상태 → 이유·영향 → 처리량·대기열 → 상세. 파이프라인 순서를 지킨다."""
from __future__ import annotations

import grafana as g
from keymetrics import GROUPS, KEY_METRICS
from signals import SIGNALS, STAGES, STAGE_BY_ID, H_DASH as H, H_ANY, hsub, API_URI

R = '[$__rate_interval]'
UNIT_TEXT = {'percent': '%', 's': '초', 'none': '건·개', 'bytes': '바이트'}

BOARDS = {
    'oht-overview': ('01 한눈에 보기', '시험 중 항상 띄워 두는 화면. 어느 구간이 빨갛고, 왜 빨갛고, 줄이 어디서 줄어드는지.'),
    'oht-agent': ('02 수집 · 발생기 · Fluent Bit', '장비별 Fluent Bit 가 발생량을 따라 읽고 보내는지, 어느 장비가 재시도 · 버퍼 쌓임 · 폐기 중인지.'),
    'oht-entry': ('03 입구 · 수신 · 조회 (LB · ingest · API)', 'LB 상태코드, ingest 수락 · 거절 · 유입 상한, Kafka 발행 대기, 조회 API 오류 · 지연.'),
    'oht-queue-store': ('04 큐 · 저장 (Kafka · store)', '밀림이 커지는지, 가장 오래된 미처리가 몇 초인지, 적재 실패 · 격리 · 저장 검증 이상.'),
    'oht-clickhouse': ('05 DB (ClickHouse)', '행이 들어오는지, parts 가 지연 · 거부 한도에 가까운지, 병합 · 메모리 · 디스크 · 조회 부하.'),
    'oht-resources': ('06 자원 (노트북 · 컨테이너 · JVM)', '어느 노트북 · 컨테이너가 CPU · 메모리 포화인지, OOM, Fluent Bit 대당 메모리.'),
    'oht-obs-path': ('07 관측 경로', '그래프가 비거나 늦을 때: 어느 수집 대상이 죽었는지, 에이전트 → 관측 서버 전송이 밀리는지.'),
    'oht-key': ('08 핵심 지표 10 (실험 비교)', '실험 구간의 평균 · 상한 10개. 구현(Spring · Rust) · 설정이 달라도 같은 식으로 비교한다. bench/obs/key_metrics.py 가 같은 값을 기록한다.'),
}
NAV = [g.link_to(uid, title) for uid, (title, _) in BOARDS.items()]
NAV.append({'type': 'link', 'title': '실시간 파이프라인', 'url': '/public/oht-pipeline/index.html',
            'targetBlank': True, 'icon': 'external link'})


def _lr(expr, **labels):
    for k, v in labels.items():
        expr = f'label_replace({expr}, "{k}", "{v}", "", "")'
    return expr


# ── 공통 패널 ───────────────────────────────────────────────────────────────────────────────

def problems_table(stage_ids, title='지금 문제', h=None):
    sigs = [s for s in SIGNALS if s.stage in stage_ids]
    lab = lambda s: dict(stage=STAGE_BY_ID[s.stage].title, signal=s.title, kind=s.kind, unit=UNIT_TEXT.get(s.unit, s.unit),
                         rule=s.rule_text())
    state_q = ' or '.join(_lr(f'({s.state(H)}) > 0', **lab(s)) for s in sigs)
    value_q = ' or '.join(_lr(f'({s.q(H)})', **lab(s)) for s in sigs)
    desc = ('지금(고정 창 기준) 주의·위험인 신호만 보인다. 위험이 위로 온다. "현재 값"은 신호의 값(장비 신호는 문제 대상 수). '
            '복구되면 판정 창(2~10분)이 지난 뒤 사라진다. 지난 사고는 "시험 구간 누적" 표에서 본다. 비어 있으면 문제 없음.')
    return g.table(title, desc, [state_q, value_q],
                   renames={'stage': '구간', 'signal': '신호', 'kind': '종류', 'unit': '단위', 'rule': '기준',
                            'Value #A': '상태', 'Value #B': '현재 값'},
                   state_col='상태', sort_col='상태', filter_not_null='상태')


def coverage_table(jobs_regex='.+'):
    sel = f'up{{{H},job=~"{jobs_regex}"}}'
    q_exp = f'count by (job) ({sel})'
    q_ok = f'sum by (job) ({sel})'
    q_st = f'(count by (job) ({sel}) - sum by (job) ({sel}) > bool 0) + (sum by (job) ({sel}) == bool 0)'
    desc = ('수집 작업별 기대 대상 수(설정된 대상)와 지금 긁히는 수. 상태: 정상=전부 / 주의=일부 실패 / 위험=전부 실패. '
            '표에 없는 작업은 이 구성에 배치되지 않은 것(미배치)이다. 관측 실패는 해당 구간 신호등도 노랑·빨강으로 만든다.')
    return g.table('관측 범위', desc, [q_st, q_exp, q_ok],
                   renames={'job': '수집 작업', 'Value #A': '상태', 'Value #B': '기대 대상', 'Value #C': '수집 정상'},
                   state_col='상태', sort_col='상태')


def history_table():
    items = [
        ('Fluent Bit 재시도 포기(회)', '유실 확정', 'sum(increase(fluentbit_output_retries_failed_total{H}[$__range]))'),
        ('Fluent Bit 폐기(레코드)', '유실 확정', 'sum(increase(fluentbit_output_dropped_records_total{H}[$__range]))'),
        ('Kafka 보존 삭제(레코드)', '유실 확정', 'max(increase(oht_queue_retention_lost_total{H}[$__range]))'),
        ('ingest 4xx 거절(요청)', '오류', 'sum(increase(oht_ingest_requests_total{H,result=~"rejected_4.."}[$__range]))'),
        ('LB 수집 폐기 응답 400·413·415(요청)', '오류', 'sum(increase(oht_lb_http_requests_total{H,route="ingest",status=~"400|413|415"}[$__range]))'),
        ('LB 앞단 포기 408·499(요청)', '지연', 'sum(increase(oht_lb_http_requests_total{H,route="ingest",status=~"408|499"}[$__range]))'),
        ('LB 502·504(요청)', '오류', 'sum(increase(oht_lb_http_requests_total{H,status=~"502|504"}[$__range]))'),
        ('ingest 바쁨 거절 503(요청)', '포화', 'sum(increase(oht_ingest_requests_total{H,result="rejected_busy"}[$__range]))'),
        ('적재 실패 배치', '오류', 'sum(increase(oht_pipeline_batches_total{H,result="store_failed"}[$__range]))'),
        ('처리 차단(격리 실패) 배치', '처리 차단', 'sum(increase(oht_pipeline_batches_total{H,result="quarantine_failed"}[$__range]))'),
        ('격리 레코드', '오류', 'sum(increase(oht_pipeline_quarantined_total{H}[$__range]))'),
        ('저장 검증 이상: 행 수 불일치', '검증 이상', 'sum(increase(oht_store_insert_written_rows_anomaly_total{H,check="mismatch"}[$__range]))'),
        ('저장 검증 이상: 행 수 정보 없음', '검증 이상', 'sum(increase(oht_store_insert_written_rows_anomaly_total{H,check="missing"}[$__range]))'),
    ]
    q = ' or '.join(_lr(f'({hsub(e)}) or vector(0)', item=name, kind=kind) for name, kind, e in items)
    desc = ('대시보드 시간 범위 동안의 누적. "지금 문제"와 달리 복구돼도 남는다(시험 결과 판정용). 유실 확정은 0이어야 한다. '
            '최종 유실 판정은 QA-915 verify(줄 단위 대조) 리포트로 한다. Fluent Bit 재시작으로 카운터가 0부터 다시 세면 그 앞은 빠진다.')
    t = g.table('시험 구간 누적', desc, [q], renames={'item': '항목', 'kind': '분류', 'Value': '누적'}, sort_col='분류', sort_desc=False)
    t['fieldConfig']['overrides'].append({'matcher': {'id': 'byName', 'options': '누적'}, 'properties': [
        {'id': 'custom.cellOptions', 'value': {'type': 'color-text'}},
        {'id': 'thresholds', 'value': g.steps(None, 1, 'up', 'text')}, {'id': 'decimals', 'value': 0}]})
    return t


def stage_row(layout, stage_ids, w=3, h=4):
    for sid in stage_ids:
        st = STAGE_BY_ID[sid]
        names = ', '.join(s.title for s in st.signals)
        desc = (f'{st.title} 구간의 최악 상태. 신호({names})와 관측 범위(대상 일부·전부 실패) 중 가장 나쁜 값. '
                f'"미배치" = 이 구성에 수집 대상이 없음. 누르면 상세 대시보드로 간다. 왜 그런지는 아래 "지금 문제" 표.')
        layout.put(g.state_tile(st.title, desc, st.status(H), g.link_to(st.board, f'{st.title} 상세')), w, h)


def flow_series():
    return [
        (f'sum(rate(oht_sim_lines_total{{{H}}}{R}))', '발생(유일 줄)'),
        (f'sum(rate(fluentbit_input_records_total{{{H},name=~"tail.*"}}{R}))', 'Fluent Bit 읽음'),
        (f'sum(rate(fluentbit_output_proc_records_total{{{H}}}{R}))', 'Fluent Bit 전송 성공(재전송 포함)'),
        (f'sum(rate(oht_ingest_records_total{{{H}}}{R}))', 'ingest 수락(재전송 포함)'),
        (f'sum(rate(kafka_topic_partition_current_offset{{{H},topic="oht.logs.v1"}}{R}))', 'Kafka 기록'),
        (f'sum(rate(oht_pipeline_records_total{{{H}}}{R}))', 'store 적재(물리 행)'),
    ]


FLOW_DESC = ('같은 단위(줄/초)로 단계별 처리량. 옆 단계와 차이가 계속 나면 그 사이에 쌓이는 중(불일치 후보)이다. '
             '주의: 발생은 유일 줄, Fluent Bit 전송 · ingest 수락 · store 적재는 재전송 · 재처리 중복을 포함한 물리 수라 같지 않을 수 있다. '
             '밀린 로그를 따라잡을 때는 아래 단계가 위 단계보다 크다(정상). 최종 일치는 QA-915 verify 로 본다.')

LAG_EXPR = ('(sum(kafka_consumergroup_lag_sum{H,consumergroup="oht-store-v1",topic="oht.logs.v1"})'
            ' or max(oht_queue_lag{H} == oht_queue_lag{H}))')
LAG_EXPR = hsub(LAG_EXPR)


def pct_by_instance(used, limit):
    return f'max by (host, instance) ({used}{{{H}}} / {limit}{{{H}}}) * 100'


def store_insert_util(sel):
    """SRV-218: store INSERT 자리 사용률(%). Rust = 지금 INSERT 안에 있는 writer ÷ writer 수. Spring 은 writer 지표가 없어
    INSERT 에 쓴 시간 합 ÷ 워커 수(워커가 INSERT 를 직접 하므로 같은 뜻). "저장 워커 바쁨"(poll 대기 비율의 반대)은 소비자 점유율이라
    commit 왕복 · INSERT 대기 · 해독이 섞여 네트워크가 막혀도 100% 가 된다. DB 에 넣는 손이 모자란지는 이 식이다."""
    workers = f'(sum(oht_pipeline_workers{{{sel}}}) or count(kafka_consumer_poll_idle_ratio_avg{{{sel}}}))'
    return (f'((max(oht_store_writers_busy{{{sel}}}) / max(oht_store_insert_capacity{{{sel}}}) * 100)'
            f' or (sum(rate(oht_store_insert_seconds_sum{{{sel}}}{R})) / {workers} * 100))')


def net_series(kafka_only=False):
    """구간 사이 네트워크(bit/초). G→LB · LB→ingest 는 바이트 카운터 실측(압축된 그대로).
    Kafka→store 는 Kafka(exporter) · store · cAdvisor 어디에도 바이트 지표가 없어 store 가 소비한 행 수 × 행당 압축 크기로 추정한다.
    행당 크기는 ingest 가 잰 압축 본문(body) 바이트의 최근 1시간 평균 — 발생이 끝나 ingest 유입이 0 이어도 남아야 소진 구간이 그려진다.
    비율은 host 선택과 무관하게 전체(H_ANY)로 계산한다(ingest 는 S, store 는 D 에 있어 host 하나만 고르면 한쪽이 빈다)."""
    rows = f'sum(rate(oht_pipeline_records_total{{{H}}}{R}))'
    recs = f'clamp_min(sum(increase(oht_ingest_records_total{{{H_ANY}}}[1h])), 1)'
    per_wire = f'(sum(increase(oht_ingest_body_bytes_sum{{{H_ANY}}}[1h])) / {recs})'
    store_host = f'(max by (host) (up{{{H},job="oht-backend",role="store"}}) == 1)'
    kafka = [(f'sum(rate(container_network_receive_bytes_total{{{H},id="/",interface="eth0"}}{R}) and on (host) {store_host}) * 8',
              'store PC NIC 수신 · 실측'),
             (f'{rows} * {per_wire} * 8', 'Kafka(S)→store(D) · 추정')]
    if kafka_only:
        return kafka
    return [(f'sum(rate(oht_lb_http_request_bytes_sum{{{H}}}{R})) * 8', 'G→LB(S) · 실측'),
            (f'sum(rate(oht_ingest_body_bytes_sum{{{H}}}{R})) * 8', 'LB→ingest(S) · 실측')] + kafka


NET_DESC = ('구간 사이를 지나는 초당 비트. G→LB · LB→ingest 는 LB · ingest 가 센 요청 본문 바이트(gzip 압축된 그대로)다. '
            '**store PC NIC 수신**은 store 가 떠 있는 PC 의 Docker VM 이 LAN 에서 받은 실제 바이트(cAdvisor id="/" eth0)로, '
            'store 가 DB PC(D)에 따로 있는 배치 B 에서는 Kafka→store 실측이다(관측 긁기 · 전송분 수 kbit 포함). store 가 LB 와 같은 PC 에 있으면 G→LB 까지 섞인다. '
            '**Kafka→store 추정**은 store 가 소비한 행/초 × 행당 압축 크기(입구 gzip 압축률)로, 실측이 없는 PC(자원 수집 꺼짐)에서도 그려진다. '
            '행당 크기는 최근 1시간 평균이라 발생이 끝난 뒤 소진 구간에도 남는다.')

def srv_label(expr: str) -> str:
    """host 라벨을 서버 이름 srv 로(dist-app · dist-q → S1, dist-app-2 · dist-q-2 → S2, 그 밖은 host 그대로)."""
    e = f'label_replace({expr}, "srv", "$1", "host", "(.*)")'
    e = f'label_replace({e}, "srv", "S1", "host", "dist-(app|q)")'
    return f'label_replace({e}, "srv", "S2", "host", "dist-(app|q)-2")'


# 2026-11-11: 03 상태코드 설명(사용자 요청). 오류 응답 · 상태코드 패널이 같이 쓴다.
STATUS_GLOSSARY = ('**상태코드**: 200 = 받아서 Kafka 에 넣음. '
                   '503 = ingest 가 지금 못 받음(Service Unavailable) — 유입 상한에 걸림(바쁨) 또는 Kafka 발행 실패 → 재시도. '
                   '502 = LB 가 ingest 에 연결 못 함 · 연결이 끊김(Bad Gateway) → 재시도. '
                   '504 = ingest 가 제한 시간 안에 응답 안 함(Gateway Timeout) → 재시도. '
                   '408 = 보내는 쪽 본문이 제한 시간(client_body_timeout) 안에 다 안 옴(Request Timeout) → 재시도. '
                   '499 = 응답 전에 보내는 쪽(Fluent Bit)이 기다리다 연결을 끊음(nginx 전용 코드) → 재시도. '
                   '400 = 요청 형식 오류(Bad Request). 대부분은 408 로 끊긴 연결에 남은 본문 조각이라 ingest 까지 가지 않는다. '
                   '413 = 본문이 8 MiB 를 넘음(Payload Too Large) → **버림**. '
                   '415 = 지원하지 않는 형식 · 압축(Unsupported Media Type) → **버림**.')


# ── 01 한눈에 보기 ───────────────────────────────────────────────────────────────────────────

def overview():
    L = g.Layout()
    L.put(g.text('', '**읽는 법** 위→아래: 구간 신호등(상태) → 지금 문제(왜) → 처리량·대기열(어디서 쌓이나) → 지연·포화·누적(상세). '
                 '초록 정상 · 노랑 주의 · 빨강 위험 · 회색 미배치(수집 대상 없음). 칸을 누르면 그 구간 상세 장으로.'), 24, 2)
    L.newline()
    L.put(g.stat('시험 실행', '발생기 실행기가 지금 발생 중인지(oht_sim_running).',
                 f'max(oht_sim_running{{{H}}})', mappings=[{'type': 'value', 'options': {
                     '1': {'text': '실행 중', 'color': 'blue', 'index': 0}, '0': {'text': '정지', 'color': g.GRAY, 'index': 1}}}],
                 no_value='발생기 미배치'), 4, 3)
    L.put(g.stat('실행 ID', '현재(또는 마지막) 발생기 실행 ID.', f'max by (run_id) (oht_sim_run_info{{{H}}})', text_mode='name',
                 legends=['{{run_id}}'], no_value='-'), 6, 3)
    # 2026-11-11: 발생기 2대(G1 · G2)면 각 노트북 값의 합이어야 한다. max 는 한 대 값만 보였다.
    L.put(g.stat('목표 장비 (발생기 합)', '발생 노트북마다 발생기에 준 차량 대수(oht_sim_vehicles)의 합. 발생기 2대면 두 대 합이다. '
                 '한 대 값만 나오면 다른 발생 노트북의 관측 에이전트가 안 보내는 것 — 옆 "관측 지연"이 빨개진다.',
                 f'sum(max by (host) (oht_sim_vehicles{{{H}}}))', no_value='-'), 4, 3)
    L.put(g.stat('Fluent Bit 수집 중 / 기대', '모든 발생 노트북의 Fluent Bit 컨테이너 중 지금 긁히는 수 / 설정된 수(합). 묶음 모드에서는 컨테이너 수라 목표 장비보다 작은 게 정상이다. '
                 '발생기 2대인데 한 대 분량만 나오면 그 노트북의 관측 에이전트가 안 보내는 것이다(옆 "관측 지연").',
                 [f'sum(up{{{H},job="fluentbit"}})', f'count(up{{{H},job="fluentbit"}})'], legends=['수집 중', '기대'],
                 no_value='-'), 5, 3)
    # 2026-11-11: 표본이 아예 끊긴 노트북은 timestamp(up) 에서 사라져 "최신"으로 보였다. 최근 30분 안의 마지막 표본 시각으로 본다.
    L.put(g.stat('관측 지연 (가장 늦은 PC)', '노트북(host)마다 관측 에이전트가 보낸 마지막 표본이 몇 초 전인지 중 가장 큰 값(최근 30분 안에 보낸 적 있는 노트북만). '
                 '0~수십 초가 정상. 60초 주의 · 300초 위험 — 그 노트북의 그래프가 늦거나 끊겼다(에이전트 정지 · 전송 끊김). '
                 '실험 뒤 노트북을 끄면 30분 동안 빨갛다가 사라진다.',
                 f'time() - min(max by (host) (last_over_time(timestamp(up{{{H}}})[30m:15s])))', unit='s', warn=60, crit=300,
                 decimals=0), 5, 3)
    L.newline()
    stage_row(L, [s.id for s in STAGES])
    L.newline()
    L.put(problems_table([s.id for s in STAGES]), 15, 6)
    L.put(coverage_table(), 9, 6)
    L.newline()
    L.put(g.timeseries('처리량 (줄/초)', FLOW_DESC, flow_series(), unit='short', decimals=0), 8, 7)
    L.put(g.timeseries('대기열 — Kafka 밀림 · 가장 오래된 미처리', '밀림(건, 왼쪽 축)과 가장 오래된 미처리 나이(초). 나이 임계선 60초 주의 · 300초 위험(초기값). '
                       '계속 오르면 저장이 유입을 못 따라가는 중. 나이는 노트북 시계 차이만큼 틀릴 수 있다.',
                       [(LAG_EXPR, 'Kafka 밀림(건)'),
                        (f'max(oht_queue_oldest_unprocessed_seconds{{{H}}} == oht_queue_oldest_unprocessed_seconds{{{H}}})', '가장 오래된 미처리(초)')],
                       unit='short'), 8, 7)
    L.put(g.timeseries('구간 사이 네트워크 (bit/초)', NET_DESC + ' 자세한 선은 03(G→LB) · 04(Kafka→store).', net_series(), unit='bps',
                       decimals=1, fill=0), 8, 7)
    L.section('지연 · 포화 · 누적')
    lat = [('ingest.p95', 'ingest 응답 p95'), ('lb.p95', 'LB 수집 p95'), ('store.insertp95', 'INSERT p95'), ('api.p95', '조회 p95'),
           ('kafka.oldest', '가장 오래된 미처리')]
    from signals import SIGNAL_BY_ID as S
    for sid, title in lat:
        s = S[sid]
        L.put(g.stat(title, s.description(), s.q(H), unit=s.unit, warn=s.warn, crit=s.crit, direction=s.direction, decimals=2,
                     no_value='데이터 없음'), 3, 3)
    L.put(g.stat('Kafka 밀림', '저장되지 않은 레코드 수(kafka-exporter 가 있으면 그 값, 없으면 store 관측값).', LAG_EXPR, unit='short',
                 decimals=0, no_value='데이터 없음'), 3, 3)
    L.put(g.stat('ingest 수락 (줄/초)', '최근 2분 ingest 가 수락한 레코드 속도.', f'sum(rate(oht_ingest_records_total{{{H}}}[2m]))',
                 unit='short', decimals=0, no_value='데이터 없음'), 3, 3)
    L.put(g.stat('store 적재 (줄/초)', '최근 2분 store 가 ClickHouse 에 넣은 레코드 속도.', f'sum(rate(oht_pipeline_records_total{{{H}}}[2m]))',
                 unit='short', decimals=0, no_value='데이터 없음'), 3, 3)
    L.newline()
    sat = [
        (f'max({pct_by_instance("oht_ingest_inflight_requests", "oht_ingest_inflight_limit_requests")})', 'ingest 유입 상한(요청)'),
        (f'max({pct_by_instance("oht_ingest_inflight_bytes", "oht_ingest_inflight_limit_bytes")})', 'ingest 유입 상한(바이트)'),
        (f'max(100 - fluentbit_output_chunk_available_capacity_percent{{{H}}})', 'Fluent Bit 버퍼 최대'),
        (f'max((1 - node_memory_MemAvailable_bytes{{{H}}} / node_memory_MemTotal_bytes{{{H}}}) * 100)', 'Docker VM 메모리 최대'),
        (f'max(container_memory_working_set_bytes{{{H}}} / (container_spec_memory_limit_bytes{{{H}}} > 0)) * 100', '컨테이너 메모리/한도 최대'),
        (f'max(sum by (host, instance) (jvm_memory_used_bytes{{{H},area="heap"}}) / sum by (host, instance) (jvm_memory_max_bytes{{{H},area="heap"}} > 0)) * 100', 'JVM 힙 최대'),
        (f'max(ClickHouseAsyncMetrics_MaxPartCountForPartition{{{H}}}) / 1000 * 100', 'ClickHouse parts / 지연 한도'),
        (store_insert_util(f'{H},role=~"store|all"'), 'store INSERT 자리 사용률'),
    ]
    L.put(g.bargauge('포화 상위 (사용률 %)', '가장 바쁜 인스턴스 기준 사용률. 70% 주의 · 90% 위험. 모두 "클수록 나쁨"으로 맞췄다(버퍼는 여유가 아니라 사용률). '
                     '어느 인스턴스인지는 03 · 06 에서. store 는 INSERT 자리(writer) 사용률이다 — 소비자 점유(poll 대기의 반대)는 commit 대기까지 '
                     '바쁨으로 세어 store 밖이 막혀도 100% 가 되므로 04 로 내렸다.', sat), 10, 8)
    L.put(history_table(), 14, 8)
    # OPS-817 배치 C′: 서버 2대(S1 · S2). host = 각 서버의 관측 에이전트 라벨, peer = LB 가 보낸 서버 이름(genlb.env OHT_LB_PEER_NAMES).
    L.section('서버별 (S1 · S2) — 분배가 고른가')
    L.put(g.timeseries('서버별 ingest 수락 (줄/초)', '서버(host)별 ingest 가 수락한 레코드 속도. 배치 C′(S1 dist-app · S2 dist-app-2)에서 두 선이 비슷해야 LB 분배가 고른 것이다. '
                       '한 대만 띄운 1S 기준선은 선이 하나다. 서버별 지연 · 거절 · GC 비교는 03 의 「서버별」.',
                       [(f'sum by (host) (rate(oht_ingest_records_total{{{H}}}{R}))', '{{host}}')], unit='short', decimals=0, stack=True), 12, 6)
    L.put(g.timeseries('LB → 서버별 요청 (요청/초)', 'G 의 LB 가 수집 요청을 어느 서버(peer)로 보냈는지. 쌓은 높이 = LB 가 받은 전체, none = ingest 까지 못 간 요청(앞단 포기 · 폐기). '
                       '2대면 반반 근처여야 하고 한쪽이 계속 작으면 그 서버가 빠져 있거나(fail_timeout) 느린 것이다.',
                       [(f'sum by (peer) (rate(oht_lb_http_requests_total{{{H},route="ingest"}}{R}))', '{{peer}}')], unit='reqps', stack=True), 12, 6)
    return g.dashboard('oht-overview', BOARDS['oht-overview'][0], BOARDS['oht-overview'][1], L, links=NAV, tags=['overview'])


def per_device(expr):
    """장비 라벨을 dev 로 맞춘다. 묶음 agent 는 device 가 묶음 범위라 출력 이름(http.OHT-0001)에서 꺼낸다."""
    named = r'(?:http|tail)\\.(.+-[0-9]+)'
    return f'label_replace(label_replace({expr}, "dev", "$1", "device", "(.*)"), "dev", "$1", "name", "{named}")'


# ── 02 수집 ───────────────────────────────────────────────────────────────────────────────

def agent_board():
    D = f'{H},device=~"$device"'
    L = g.Layout()
    stage_row(L, ['gen', 'agent'], w=4, h=4)
    L.put(g.stat('Fluent Bit 수집 중 / 기대', 'Fluent Bit 컨테이너 중 긁히는 수 / 설정된 수.',
                 [f'sum(up{{{D},job="fluentbit"}})', f'count(up{{{D},job="fluentbit"}})'], legends=['수집 중', '기대'], no_value='-'), 4, 4)
    L.put(g.text('읽는 법', '발생 → 읽음 → 전송 성공이 같은 속도면 정상. 읽음이 처지면 **파일 감시**(stat 폴링 CPU), 전송 성공이 처지면서 재시도·버퍼가 오르면 **서버 쪽**(03). '
                 '장비가 많아 선 대신 합계·분포·문제 장비 수·상위 10대 표로 본다.'), 12, 4)
    L.newline()
    L.put(problems_table(['gen', 'agent']), 24, 5)
    L.section('계수 — 발생 · 읽음 · 전송')
    L.put(g.timeseries('발생 · 읽음 · 전송 (줄/초)', '발생기 생성 줄(유일), Fluent Bit 이 파일에서 읽은 줄, 서버가 2xx 로 받아 준 줄(재전송 포함).',
                       [(f'sum(rate(oht_sim_lines_total{{{H}}}{R}))', '발생'),
                        (f'sum(rate(fluentbit_input_records_total{{{D},name=~"tail.*"}}{R}))', '읽음'),
                        (f'sum(rate(fluentbit_input_records_total{{{D},name=~"storage_backlog.*"}}{R}))', '재시작 뒤 디스크 버퍼에서 다시 읽음'),
                        (f'sum(rate(fluentbit_output_proc_records_total{{{D}}}{R}))', '전송 성공')], unit='short', decimals=0), 12, 7)
    L.put(g.timeseries('재시도 · 포기 · 폐기 (회/초)', '재시도는 서버가 못 받을 때 정상 동작. 포기·폐기는 유실.',
                       [(f'sum(rate(fluentbit_output_retries_total{{{D}}}{R}))', '재시도'),
                        (f'sum(rate(fluentbit_output_retries_failed_total{{{D}}}{R}))', '재시도 포기'),
                        (f'sum(rate(fluentbit_output_dropped_records_total{{{D}}}{R}))', '폐기 레코드'),
                        (f'sum(rate(fluentbit_output_errors_total{{{D}}}{R}))', '출력 오류')], unit='short'), 12, 7)
    L.section('대기열 — 버퍼 · 지연')
    s = __import__('signals').SIGNAL_BY_ID
    L.put(g.timeseries('디스크 버퍼 사용률 (%)', s['agent.buffer'].description(),
                       [(f'max(100 - fluentbit_output_chunk_available_capacity_percent{{{D}}})', '최대'),
                        (f'quantile(0.95, 100 - fluentbit_output_chunk_available_capacity_percent{{{D}}})', 'p95'),
                        (f'avg(100 - fluentbit_output_chunk_available_capacity_percent{{{D}}})', '평균')],
                       unit='percent', warn=50, crit=80), 8, 7)
    L.put(g.timeseries('문제 장비 수', '상태별 장비 수(순간값). 폐기 · 재시도 포기는 1대라도 위험, 입력 정지는 2분 넘게 이어질 때 신호가 된다. '
                       '"메모리 넘침 → 디스크"는 입력 메모리 한도(32M)를 넘어 디스크 버퍼로 넘기는 중인 수로, 유실이 아니라 참고용이다.',
                       [(f'count(max by (host, device) (fluentbit_input_ingestion_paused{{{D}}}) == 1) or vector(0)', '입력 정지'),
                        (f'count(max by (host, device) (fluentbit_input_storage_overlimit{{{D}}}) == 1) or vector(0)', '메모리 넘침 → 디스크(참고)'),
                        (f'count(increase(fluentbit_output_retries_total{{{D}}}[5m]) > 0) or vector(0)', '재시도 중(5분)'),
                        (f'count(increase(fluentbit_output_dropped_records_total{{{D}}}[10m]) > 0) or vector(0)', '폐기(10분)')],
                       unit='short', decimals=0), 8, 7)
    L.put(g.timeseries('전송 지연 p50 · p95 (초)', 'Fluent Bit 이 묶음을 보내고 응답을 받기까지(출력 지연 히스토그램). 전송이 있어야 값이 생긴다.',
                       [(f'histogram_quantile(0.5, sum by (le) (rate(fluentbit_output_latency_seconds_bucket{{{D}}}{R})))', 'p50'),
                        (f'histogram_quantile(0.95, sum by (le) (rate(fluentbit_output_latency_seconds_bucket{{{D}}}{R})))', 'p95')],
                       unit='s', warn=1, crit=5), 8, 7)
    L.section('장비별 — 상위 10대')
    top = lambda e: f'topk(10, {e})'
    L.put(g.table('재시도 많은 장비 (10분)', '최근 10분 재시도 횟수 상위 10대.',
                  [top(f'sum by (dev) ({per_device(f"increase(fluentbit_output_retries_total{{{D}}}[10m])")}) > 0')],
                  renames={'dev': '장비', 'Value': '재시도(10분)'}, sort_col='재시도(10분)'), 8, 8)
    L.put(g.table('버퍼 사용 높은 장비', '디스크 버퍼 사용률 상위 10대.',
                  [top(f'max by (dev) ({per_device(f"(100 - fluentbit_output_chunk_available_capacity_percent{{{D}}})")}) > 0')],
                  renames={'dev': '장비', 'Value': '버퍼 사용(%)'}, sort_col='버퍼 사용(%)', units={'버퍼 사용(%)': 'percent'}), 8, 8)
    L.put(g.table('파일 열기 · 회전 (10분)', '장비별 새로 연 파일·회전 수.',
                  [top(f'sum by (dev) ({per_device(f"increase(fluentbit_input_files_opened_total{{{D}}}[10m])")})'),
                   top(f'sum by (dev) ({per_device(f"increase(fluentbit_input_files_rotated_total{{{D}}}[10m])")})')],
                  renames={'dev': '장비', 'Value #A': '열기', 'Value #B': '회전'}, sort_col='열기'), 8, 8)
    var = [g.host_var(), g.query_var('device', '장비(묶음)', f'label_values(fluentbit_input_records_total{{{H}}}, device)')]
    return g.dashboard('oht-agent', BOARDS['oht-agent'][0], BOARDS['oht-agent'][1], L, variables=var, links=NAV, tags=['agent'])


# ── 03 입구 · 수신 · 조회 ─────────────────────────────────────────────────────────────────────

def entry_board():
    S = __import__('signals').SIGNAL_BY_ID
    L = g.Layout()
    stage_row(L, ['lb', 'ingest', 'api'], w=4, h=4)
    L.put(g.text('읽는 법', '**어디가 느린가**: 「요청 1건 소요 시간」에서 앞단 대기가 크면 G~LB(회선 · 보내는 PC), ingest 처리가 크면 서버 쪽. '
                 '서버 쪽이면 유입 상한 사용률 → 바쁨 거절 사유 → CPU 순서로 본다. '
                 '**분배**: LB 는 S1 · S2 에 같은 가중치로 번갈아 보낸다(라운드 로빈, 고정 배정 없음). 상태 검사에 실패한 서버는 잠시 뺀다. '
                 '**상태코드**: 413 · 415 만 묶음을 버리고 나머지(503 · 502 · 504 · 408 · 499)는 Fluent Bit 이 다시 보낸다. 자세한 뜻은 「오류 응답」 설명. '
                 'LB 지표는 UDP 로 받아 추세 · 비율용이다.'), 12, 4)
    L.newline()
    L.put(problems_table(['lb', 'ingest', 'api']), 24, 5)
    L.section('LB — 어디가 느린가 · 얼마나 몰리나')
    ing = f'{H},route="ingest"'
    cnt = f'sum(rate(oht_lb_http_request_seconds_count{{{ing}}}{R}))'
    avg_client = f'sum(rate(oht_lb_http_client_seconds_sum{{{ing}}}{R})) / {cnt}'
    avg_upstream = f'sum(rate(oht_lb_http_upstream_seconds_sum{{{ing}}}{R})) / {cnt}'
    L.put(g.stat('앞단 대기 평균', S['lb.clientwait'].description(), S['lb.clientwait'].q(H), unit='s', warn=1, crit=5, decimals=2,
                 no_value='데이터 없음'), 4, 3)
    L.put(g.stat('ingest 처리 평균', '수집 요청 1건에서 LB 가 ingest 응답을 기다린 평균 시간(최근 5분).',
                 f'sum(rate(oht_lb_http_upstream_seconds_sum{{{ing}}}[5m])) / sum(rate(oht_lb_http_upstream_seconds_count{{{ing}}}[5m]))',
                 unit='s', warn=1, crit=5, decimals=2, no_value='데이터 없음'), 4, 3)
    L.put(g.stat('열린 연결', '보내는 쪽(G 의 Fluent Bit)이 LB 에 지금 열어 둔 TCP 연결 수.', f'sum(nginx_connections_active{{{H}}})', unit='short', decimals=0,
                 no_value='데이터 없음'), 4, 3)
    L.put(g.stat('수신 회선', 'G→LB 로 들어오는 요청 바이트 속도(최근 2분, 압축된 그대로).', f'sum(rate(oht_lb_http_request_bytes_sum{{{H}}}[2m])) * 8',
                 unit='bps', decimals=1, no_value='데이터 없음'), 4, 3)
    L.put(g.stat('앞단 포기 비율 (5분)', S['lb.clientabort'].description(), S['lb.clientabort'].q(H), unit='percent', warn=1, decimals=2,
                 no_value='데이터 없음'), 4, 3)
    L.put(g.stat('버려진 응답 413·415 (10분)', S['lb.4xx'].description(), S['lb.4xx'].q(H), unit='none', crit=1, decimals=0,
                 no_value='데이터 없음'), 4, 3)
    L.newline()
    # 2026-11-11: 03 정리(사용자 요청). 응답 p95 · 회선 사용량 패널은 뺐다(p95 는 신호 표 · 서버별 p95, 회선은 위 「수신 회선」 · 서버별 수신 회선).
    # 쌓기(stack)는 「요청 1건 소요 시간」만 남겼다 — 쌓으면 위 선이 아래 선을 더한 높이라 값이 비슷해도 한 선이 위로 떠 보였다.
    L.put(g.timeseries('수집 요청 상태코드 (요청/초)', 'LB 에서 본 POST /api/v1/logs 의 상태코드별 속도. ' + STATUS_GLOSSARY,
                       [(f'sum by (status) (rate(oht_lb_http_requests_total{{{ing}}}{R}))', '{{status}}')], unit='reqps'), 12, 7)
    L.put(g.timeseries('요청 1건 소요 시간 — 어디서 걸렸나 (평균, 초)', '수집 요청 1건의 평균 시간을 앞단(G~LB)과 ingest 처리(LB→ingest)로 나눠 쌓았다. 쌓은 높이 = LB 에서 잰 전체 시간.',
                       [(avg_client, '앞단 대기(G~LB)'), (avg_upstream, 'ingest 처리(LB→ingest)')], unit='s', warn=1, crit=5,
                       stack=True, fill=40), 12, 7)
    L.newline()
    L.put(g.timeseries('동시 연결 수', '보내는 쪽(G 의 Fluent Bit)이 LB 에 열어 둔 TCP 연결 수(nginx stub_status). Fluent Bit 출력마다 연결을 열어 두고(keep-alive) '
                       '여러 요청에 다시 쓰므로, 장비(출력)가 많을수록 크다. 열린 연결 = 헤더 읽는 중 + 처리 중 + 유휴. '
                       '상한은 nginx worker_connections(4096) × worker 수이고, 넘으면 오른쪽 「버린 연결」이 생긴다.',
                       [(f'sum(nginx_connections_active{{{H}}})', '열린 연결'),
                        (f'sum(nginx_connections_writing{{{H}}})', '처리 중(본문 수신 · ingest 대기 · 응답)'),
                        (f'sum(nginx_connections_reading{{{H}}})', '요청 헤더 읽는 중'),
                        (f'sum(nginx_connections_waiting{{{H}}})', '유휴(keepalive)')], unit='short', decimals=0, fill=0), 12, 7)
    L.put(g.timeseries('새 연결 · 버린 연결 (개/초)', '**새 연결** = LB 가 새로 받은 TCP 연결 속도. 연결을 다시 쓰면(keep-alive) 요청이 많아도 낮다 — 평소 요청 수백/초에 새 연결 수/초. '
                       '높게 이어지면 연결이 자꾸 끊겨 다시 맺는 중이다(keep-alive 시간 초과 · 408/499 끊김 · nginx reload). 새 연결마다 TCP 연결 비용이 들어 앞단 대기가 늘어난다. '
                       '**버린 연결** = 받았지만 연결 한도(worker_connections)를 넘어 바로 닫은 연결(수락 − 처리). 0 이어야 하고, 0 보다 크면 그 연결의 요청은 '
                       'Fluent Bit 에서 연결 오류로 재시도된다 → worker_connections 를 올린다.',
                       [(f'sum(rate(nginx_connections_accepted{{{H}}}{R}))', '새 연결'),
                        (f'sum(rate(nginx_connections_accepted{{{H}}}{R})) - sum(rate(nginx_connections_handled{{{H}}}{R}))', '버린 연결')],
                       unit='short'), 12, 7)
    L.newline()
    # 2026-11-11: 가장 많은 오류인 503 이 빠져 있었고, 400 을 413·415 와 묶어 "폐기"로 보이게 했다(실제 폐기 0). 버려지는 것 · 재시도되는 것으로 나눴다.
    L.put(g.timeseries('오류 응답 — 버려짐 · 재시도됨 (요청/초)', STATUS_GLOSSARY + ' '
                       '**버려짐**(유실)은 413 · 415 뿐이고 0 이어야 한다. 나머지는 Fluent Bit 이 같은 묶음을 다시 보내 유실이 아니지만, 늘면 그만큼 밀리고 재전송 중복이 생길 수 있다. '
                       '실제로 버려진 레코드는 02 「재시도 · 포기 · 폐기」의 폐기 레코드로 확정한다.',
                       [(f'sum(rate(oht_lb_http_requests_total{{{ing},status=~"413|415"}}{R}))', '413·415 버려짐(유실)'),
                        (f'sum(rate(oht_lb_http_requests_total{{{ing},status="503"}}{R}))', '503 ingest 바쁨 · Kafka 발행 실패 → 재시도'),
                        (f'sum(rate(oht_lb_http_requests_total{{{H},status=~"502|504"}}{R}))', '502·504 서버에 못 닿음 → 재시도'),
                        (f'sum(rate(oht_lb_http_requests_total{{{ing},status=~"408|499"}}{R}))', '408·499 앞단 끊김 → 재시도'),
                        (f'sum(rate(oht_lb_http_requests_total{{{ing},status="400"}}{R}))', '400 (대부분 408 뒤 조각)'),
                        (f'sum(rate(oht_lb_http_requests_total{{{H},route="unparsed"}}{R}))', 'unparsed (LB 지표 해석 실패)')], unit='reqps'), 24, 6)
    # 서버 2대(S1 · S2) 비교. peer = LB 가 그 요청을 보낸 서버(route.lua 가 OHT_LB_PEER_NAMES 로 S1 · S2 이름을 붙인다. 없으면 IP),
    # host = 각 서버 관측 에이전트의 라벨(dist-app · dist-app-2 → srv_label 로 S1 · S2). 두 서버의 instance 는 둘 다 ingest-1:8080 이라 instance 로는 못 가른다.
    L.section('서버별 — LB 분배 · ingest (S1 · S2)')
    L.put(g.text('읽는 법', 'G 의 LB 가 S1 · S2 의 ingest 로 같은 비율로 번갈아 보낸다(라운드 로빈). 범례의 **S1 · S2** 는 서버 이름이다 '
                 '(LB 쪽 그래프는 LB 가 붙인 이름, ingest 쪽 그래프는 그 서버 관측 에이전트 이름 dist-app = S1 · dist-app-2 = S2 를 바꿔 쓴 것). '
                 '두 서버의 요청 수 · 처리 시간 · 수락 · 거절이 비슷해야 정상이다. 한쪽만 느리거나 503 이 몰리면 그 서버(또는 G→그 서버 회선)를, '
                 '분배 자체가 치우치면 아래 「서버별 배정 상태」(그 서버가 빠졌는지)를 본다. 서버를 한 대만 띄우면 선이 하나다.'), 24, 3)
    L.newline()
    IN2 = f'{H},role=~"ingest|all"'
    peer_cnt = f'sum by (peer) (rate(oht_lb_http_requests_total{{{ing},peer!="none"}}{R}))'
    L.put(g.timeseries('LB → 서버별 요청 (요청/초)', '수집 요청이 어느 서버로 갔는지(서버까지 간 요청만). 2대면 두 선이 겹쳐야 한다. '
                       '서버까지 못 간 요청(앞단 끊김 408 · 499 등)은 위 「오류 응답」에서 본다.',
                       [(peer_cnt, '{{peer}}')], unit='reqps', fill=0), 8, 7)
    L.put(g.timeseries('서버별 분배 비율 (%)', '서버별 요청 수 ÷ 서버까지 간 전체. 2대면 50 : 50 근처여야 한다. 한쪽이 계속 작으면 그 서버가 LB 에서 빠져 있거나(상태 검사) 느려서 덜 가는 것이다.',
                       [(f'{peer_cnt} / scalar(sum(rate(oht_lb_http_requests_total{{{ing},peer!="none"}}{R}))) * 100', '{{peer}}')],
                       unit='percent', fill=0), 8, 7)
    L.put(g.timeseries('서버별 ingest 처리 p95 (초)', 'LB 가 그 서버의 응답을 기다린 시간의 p95(서버까지 간 요청만). 한 서버만 높으면 그 서버의 유입 상한 · CPU 를 본다.',
                       [(f'histogram_quantile(0.95, sum by (le, peer) (rate(oht_lb_http_upstream_seconds_bucket{{{ing}}}{R})))', '{{peer}}')],
                       unit='s', warn=1, crit=5), 8, 7)
    L.newline()
    L.put(g.timeseries('서버별 거절 · 오류 응답 (요청/초)', '그 서버가 돌려준 429 · 5xx(503 = 그 서버가 바쁨 · 502 · 504 = 그 서버에 못 닿음). 한쪽에만 몰리면 그 서버 문제다.',
                       [(f'sum by (peer, upstream_status) (rate(oht_lb_http_requests_total{{{ing},upstream_status=~"429|5.."}}{R}))', '{{peer}} {{upstream_status}}')],
                       unit='reqps', fill=0), 8, 7)
    L.put(g.timeseries('서버별 수신 회선 (bit/초)', 'LB 가 그 서버로 넘긴 요청 본문(압축된 그대로)을 비트로 환산. G→S1 · G→S2 회선 부담을 나눠 본다.',
                       [(f'sum by (peer) (rate(oht_lb_http_request_bytes_sum{{{ing},peer!="none"}}{R})) * 8', '{{peer}}')], unit='bps', fill=0), 8, 7)
    L.put(g.timeseries('서버별 ingest 수락 (줄/초)', '각 서버의 ingest 가 수락한 레코드 속도. 위 LB 분배 비율과 같은 비율이어야 한다.',
                       [(srv_label(f'sum by (host) (rate(oht_ingest_records_total{{{H}}}{R}))'), '{{srv}}')], unit='short', decimals=0, fill=0), 8, 7)
    L.newline()
    L.put(g.timeseries('서버별 유입 상한 사용률 (%)', S['ingest.satreq'].description() + '\n\n**선**: 「S1 요청 수」 = 지금 처리 중인 요청 수 ÷ 동시 요청 상한, '
                       '「S1 바이트」 = 처리 중인 요청 본문 바이트 합 ÷ 바이트 상한. 둘 중 하나라도 100% 에 닿으면 그 서버가 503(바쁨)으로 거절한다.',
                       [(srv_label(f'max by (host) (oht_ingest_inflight_requests{{{H}}} / oht_ingest_inflight_limit_requests{{{H}}}) * 100'), '{{srv}} 요청 수'),
                        (srv_label(f'max by (host) (oht_ingest_inflight_bytes{{{H}}} / oht_ingest_inflight_limit_bytes{{{H}}}) * 100'), '{{srv}} 바이트')],
                       unit='percent', warn=70, crit=90), 12, 7)
    L.put(g.timeseries('서버별 ingest CPU (%)', 'ingest 프로세스 CPU(그 PC 코어 전체 대비). 두 서버가 비슷해야 하고, 한쪽만 높으면 분배 쏠림 또는 그 PC 의 다른 부하다.',
                       [(srv_label(f'max by (host) (process_cpu_usage{{{IN2}}}) * 100'), '{{srv}}')], unit='percent', fill=0), 12, 7)
    # ── OPS-821 · LB 능동 상태 검사(infra/lb/docker-entrypoint.d/35-oht-healthcheck.sh). lb-metrics :9464 로 나온다.
    # 2026-11-11: reload 비용 측정 패널(적용 시간 · 1회 비용 · worker · RSS · 같이 볼 것)은 뺐다. 평소에는 상태가 바뀔 때만 reload 해 드물다.
    L.section('LB — 서버 상태 검사')
    L.put(g.text('읽는 법', 'LB 안의 스크립트가 1 초마다 S1 · S2 의 ingest · api 에 `/actuator/health/liveness` 를 보내, '
                 '3 번 연속 실패한 서버를 LB 배정에서 빼고 2 번 연속 성공하면 되돌린다(그때마다 nginx 설정 다시 읽기 = reload). '
                 'pool 의 서버가 전부 실패하면 아무것도 빼지 않는다(fail-open).'), 24, 2)
    L.newline()
    L.put(g.stat('상태 검사', '1 = LB 안 검사 루프가 돌고 있음, 0 = 꺼짐(OHT_LB_HC_ENABLED=false). 값이 없으면 LB 지표 자체가 안 들어오는 것이다.',
                 f'max(oht_lb_hc_enabled{{{H}}})', decimals=0, no_value='데이터 없음',
                 mappings=[{'type': 'value', 'options': {'0': {'text': '꺼짐', 'color': g.GRAY, 'index': 0},
                                                         '1': {'text': '켜짐', 'color': g.GREEN, 'index': 1}}}]), 6, 3)
    L.put(g.stat('뺀 서버 수', '상태 검사로 LB 배정에서 뺀 서버(pool 별로 센다). 0 이어야 정상.',
                 f'count(max by (pool, peer) (oht_lb_hc_state{{{H}}}) == 0) or vector(0)', warn=1, decimals=0, no_value='데이터 없음'), 6, 3)
    L.put(g.stat('fail-open pool', 'pool 의 서버가 전부 검사에 실패해 아무것도 빼지 않은 pool 수. 0 이어야 정상 — 1 이면 검사 경로 · LB 네트워크 · 두 서버 모두를 본다.',
                 f'sum(oht_lb_hc_failopen{{{H}}})', crit=1, decimals=0, no_value='데이터 없음'), 6, 3)
    L.put(g.stat('마지막 검사 후 (초)', '검사 루프가 마지막으로 한 바퀴를 끝낸 뒤 지난 시간. 간격(기본 1 초) + 수집 주기(15 초) 안이어야 하고, 계속 늘면 루프가 멈춘 것이다.',
                 f'time() - max(oht_lb_hc_last_run_timestamp_seconds{{{H}}})', unit='s', warn=30, crit=120, decimals=0, no_value='데이터 없음'), 6, 3)
    L.newline()
    L.put(g.timeseries('서버별 배정 상태 (1 받음 · 0 뺌)', '상태 검사가 LB 배정에 적용한 상태. 0 으로 내려간 구간 동안 그 서버로는 요청이 가지 않았다.',
                       [(f'min by (pool, peer) (oht_lb_hc_state{{{H}}})', '{{pool}} {{peer}}')], unit='none', decimals=0, fill=0), 6, 7)
    L.put(g.timeseries('상태 검사 실패 (회/초)', '서버별 검사 실패 속도(연결 실패 · 시간 초과 · 4xx · 5xx). 간격이 1 초면 계속 실패할 때 1.',
                       [(f'sum by (pool, peer) (rate(oht_lb_hc_probes_total{{{H},result="fail"}}{R}))', '{{pool}} {{peer}}')], unit='short'), 6, 7)
    L.put(g.timeseries('상태 검사 응답 시간 (초)', '서버별 마지막 검사의 응답 시간(LB→서버 새 연결 + liveness 응답). 제한 시간(기본 1 초)에 붙으면 시간 초과다.',
                       [(f'max by (pool, peer) (oht_lb_hc_probe_seconds{{{H}}})', '{{pool}} {{peer}}')], unit='s', fill=0), 6, 7)
    L.put(g.timeseries('nginx reload 횟수 (회/분)', 'reload 를 왜(state = 서버 상태 변화 · bench = 측정용 강제 간격) 했고 결과가 어땠는지(ok · fail = 새 설정 거부 · timeout = 5 초 안에 새 worker 가 안 뜸).',
                       [(f'sum by (reason, result) (increase(oht_lb_reload_total{{{H}}}[1m]))', '{{reason}} {{result}}')], unit='short'), 6, 7)
    # 2026-11-11: ingest 는 Rust 로 바뀌어 JVM(GC · 힙) · Tomcat · Kafka 프로듀서 지표가 없다 — 그 패널들은 뺐다.
    # 유입 상한 사용률은 위 서버별 패널 하나로 합쳤고, 동시 처리 요청은 그 패널의 분자와 같아 뺐다.
    L.section('ingest — 수락 · 거절')
    L.put(g.timeseries('수집 요청 결과 (요청/초)', 'ingest 가 요청마다 낸 결과. accepted = 수락 · rejected_busy = 503 바쁨 · rejected_4xx = 형식 · 크기 · '
                       'kafka_unavailable = Kafka 발행 실패(Rust ingest 의 유일한 발행 지표) · empty_body = 연결 확인용 빈 요청.',
                       [(f'sum by (result) (rate(oht_ingest_requests_total{{{H}}}{R}))', '{{result}}')], unit='reqps'), 8, 7)
    L.put(g.timeseries('바쁨 거절 사유 (회/초)', '503 INGEST_BUSY 가 어느 유입 상한에서 났는지. 요청 수 상한과 처리 중 바이트 상한이며, 값은 ingest 설정을 따른다.',
                       [(f'sum(rate(oht_ingest_busy_total{{{H},limit="requests"}}{R}))', '요청 수 상한'),
                        (f'sum(rate(oht_ingest_busy_total{{{H},limit="bytes"}}{R}))', '바이트 상한')], unit='short'), 8, 7)
    ok = f'{H},uri="/api/v1/logs",method="POST",status="200"'
    L.put(g.timeseries('ingest 수락 응답 p50 · p95 (200만)', S['ingest.p95'].description(),
                       [(f'histogram_quantile(0.5, sum by (le) (rate(http_server_requests_seconds_bucket{{{ok}}}{R})))', 'p50'),
                        (f'histogram_quantile(0.95, sum by (le) (rate(http_server_requests_seconds_bucket{{{ok}}}{R})))', 'p95')],
                       unit='s', warn=1, crit=5), 8, 7)
    L.newline()
    L.put(g.timeseries('Fluent Bit 묶음 1개에 든 줄 수', 'Fluent Bit 은 장비 로그 여러 줄을 묶음(chunk) 하나로 모아 요청 1건으로 보낸다. 이 값 = 수락한 줄 ÷ 수락한 요청 = 묶음 1개의 평균 줄 수.',
                       [(f'sum(rate(oht_ingest_records_total{{{H}}}{R})) / sum(rate(oht_ingest_requests_total{{{H},result="accepted"}}{R}))', '줄/요청')],
                       unit='short', decimals=0), 8, 7)
    L.put(g.timeseries('레코드 VALID · INVALID (줄/초)', '수락한 요청 안의 레코드. INVALID = 원문 형식 불량(저장은 됨).',
                       [(f'sum by (parse_status) (rate(oht_ingest_records_total{{{H}}}{R}))', '{{parse_status}}')], unit='short'), 8, 7)
    # 2026-11-11: 재전송 중복은 추세 그래프 2개 · 응답 못 받은 요청을 빼고 "몇 % 가 중복으로 저장됐나" 하나로 줄였다.
    dup = (f'clamp_min(sum(increase(oht_ingest_records_total{{{H}}}[$__range])) - sum(increase(fluentbit_output_proc_records_total{{{H}}}[$__range])), 0)')
    L.put(g.stat('재전송 중복 추정 (%)', 'ingest 가 받아 저장했는데 Fluent Bit 은 응답을 못 받아(끊김 · 시간 초과) 같은 묶음을 다시 보낸 줄의 비율. '
                 '(ingest 수락 줄 − Fluent Bit 전송 성공 줄) ÷ Fluent Bit 전송 성공 줄, 대시보드 시간 범위 누적. 그만큼 DB 에 같은 줄이 두 번 들어갔을 수 있다. '
                 '최종 판정은 QA-915 verify 로 한다.',
                 f'{dup} / clamp_min(sum(increase(fluentbit_output_proc_records_total{{{H}}}[$__range])), 1) * 100',
                 unit='percent', warn=1, crit=5, decimals=2, no_value='데이터 없음'), 4, 7)
    L.put(g.stat('재전송 중복 추정 (줄)', '위 비율의 줄 수(시간 범위 누적).', dup, unit='locale', decimals=0, no_value='데이터 없음'), 4, 7)
    # 2026-11-11: 조회는 프론트(장비 목록 · 요약 · 실시간)가 부르는 /api/v1/* 전부로 넓혔다. 예전에는 /api/v1/logs/* 만 세어 화면 사용이 안 잡혔다.
    L.section('조회 API')
    q_sel = f'{H},{API_URI}'
    L.put(g.timeseries('조회 요청 (경로별, 요청/초)', 'api 서버가 받은 조회 요청(프론트 화면 · 조회 부하 도구). 수집 POST /api/v1/logs 와 실시간 스트림(오래 열린 연결)은 뺐다. '
                       '조회 부하가 없으면 비어 있다.',
                       [(f'sum by (uri) (rate(http_server_requests_seconds_count{{{q_sel}}}{R}))', '{{uri}}')], unit='reqps'), 8, 7)
    L.put(g.timeseries('조회 응답 p95 (경로별)', S['api.p95'].description(),
                       [(f'histogram_quantile(0.95, sum by (le, uri) (rate(http_server_requests_seconds_bucket{{{q_sel}}}{R})))', '{{uri}}')],
                       unit='s', warn=1, crit=5), 8, 7)
    L.put(g.timeseries('조회 오류 · 거절 (요청/초)', S['api.errors'].description() + '\n\n거절 = 동시 실행 상한에 걸려 503 으로 돌려보낸 검색 · 실시간 연결.',
                       [(f'sum by (status) (rate(http_server_requests_seconds_count{{{q_sel},status=~"4..|5.."}}{R}))', '{{status}}'),
                        (f'sum by (reader) (rate(oht_query_rejected_total{{{H}}}{R}))', '검색 거절 {{reader}}'),
                        (f'sum(rate(oht_sse_rejected_total{{{H}}}{R}))', '실시간 연결 거절')], unit='reqps'), 8, 7)
    return g.dashboard('oht-entry', BOARDS['oht-entry'][0], BOARDS['oht-entry'][1], L, links=NAV, tags=['entry'])


# ── 04 큐 · 저장 ──────────────────────────────────────────────────────────────────────────────

def queue_store_board():
    # 2026-11-11: 04 정리(사용자 요청). store 는 Rust 가 표준 — JVM(GC · 힙) 패널과 Spring 설명을 뺐다.
    # 뺀 것: Kafka→store 네트워크 추정 · 소비 행 · 행당 크기(store 가 Kafka 와 같은 PC 라 의미 없음), 워커 수 · 워커당 파티션(위 stat 과 중복),
    # store GC · 힙, INSERT 빈도(배치 결과와 같음). 쌓기는 「묶음 처리 단계별 시간」만 남겼다.
    S = __import__('signals').SIGNAL_BY_ID
    L = g.Layout()
    stage_row(L, ['kafka', 'store'], w=4, h=4)
    L.put(g.text('읽는 법', '**기록 > 적재**가 계속되면 밀림이 커진다. 적재가 평평한 천장에 붙으면 아래 **왜 막히나**에서 '
                 'INSERT 자리 사용률 → 단계별 시간 → INSERT 시간(store vs ClickHouse) 순으로 본다. '
                 '서버마다 Kafka(샤드) 하나와 그 샤드를 읽는 store 하나가 짝이다(S1 · S2).'), 16, 4)
    L.newline()
    L.put(problems_table(['kafka', 'store']), 24, 5)
    L.section('Kafka — 밀림 · 속도 · 상태')
    L.put(g.timeseries('기록 vs 적재 (줄/초)', 'Kafka 에 쓰인 속도(토픽 offset 증가)와 store 가 ClickHouse 에 저장한 속도. 기록 > 적재 가 계속되면 밀림 증가.',
                       [(f'sum(rate(kafka_topic_partition_current_offset{{{H},topic="oht.logs.v1"}}{R}))', 'Kafka 기록'),
                        (f'sum(rate(oht_pipeline_records_total{{{H}}}{R}))', 'store 적재')], unit='short', decimals=0), 8, 7)
    L.put(g.timeseries('밀림 (건)', 'Kafka 에 쓰였지만 아직 저장되지 않은 레코드 수(kafka-exporter, 샤드 합)와 가장 밀린 파티션 하나의 값.',
                       [(f'sum(kafka_consumergroup_lag_sum{{{H},consumergroup="oht-store-v1",topic="oht.logs.v1"}})', '밀림(샤드 합)'),
                        (f'max(oht_queue_lag_max{{{H}}} == oht_queue_lag_max{{{H}}})', '가장 밀린 파티션')], unit='short', decimals=0), 8, 7)
    L.put(g.timeseries('가장 오래된 미처리 (초)', S['kafka.oldest'].description(),
                       [(f'max(oht_queue_oldest_unprocessed_seconds{{{H}}} == oht_queue_oldest_unprocessed_seconds{{{H}}})', '나이')],
                       unit='s', warn=60, crit=300), 8, 7)
    L.newline()
    L.put(g.timeseries('밀림 해소 예상 시간', S['kafka.draineta'].description(), [(S['kafka.draineta'].q(H), '예상 시간')],
                       unit='s', warn=600, crit=1800), 8, 7)
    L.put(g.table('파티션별 밀림 상위 10', '한 파티션만 밀리면 키(장비) 쏠림 또는 그 파티션 담당 소비자 문제.',
                  [srv_label(f'topk(10, max by (host, partition) (kafka_consumergroup_lag{{{H},consumergroup="oht-store-v1",topic="oht.logs.v1"}}))')],
                  renames={'srv': '서버', 'partition': '파티션', 'Value': '밀림(건)'}, sort_col='밀림(건)'), 8, 7)
    L.put(g.timeseries('commit 지연 (ms)', 'store 가 저장을 마친 묶음마다 Kafka 에 "여기까지 읽었다"(offset)를 기록하는 데 걸린 시간. '
                       '길면 그동안 다음 묶음을 못 가져온다.',
                       [(f'max(kafka_consumer_coordinator_commit_latency_avg{{{H}}})', '평균'),
                        (f'max(kafka_consumer_coordinator_commit_latency_max{{{H}}})', '최대')], unit='ms', fill=0), 8, 7)
    L.newline()
    # 서버마다 Kafka 샤드(host dist-q · dist-q-2)와 그 샤드를 읽는 store(host dist-app · dist-app-2)가 짝이다. srv_label 이 S1 · S2 로 바꾼다.
    L.put(g.timeseries('서버별 Kafka 기록 (줄/초)', '샤드별 토픽 offset 증가 속도. 두 선이 비슷해야 LB 분배가 고른 것이다. 서버 한 대면 선이 하나다.',
                       [(srv_label(f'sum by (host) (rate(kafka_topic_partition_current_offset{{{H},topic="oht.logs.v1"}}{R}))'), '{{srv}}')],
                       unit='short', decimals=0, fill=0), 8, 7)
    L.put(g.timeseries('서버별 밀림 (건)', '샤드별 저장되지 않은 레코드. 한 서버만 밀리면 그 서버의 store 가 느리거나 멈춘 것이다.',
                       [(srv_label(f'max by (host) (kafka_consumergroup_lag_sum{{{H},consumergroup="oht-store-v1",topic="oht.logs.v1"}})'), '{{srv}}')],
                       unit='short', decimals=0, fill=0), 8, 7)
    L.put(g.timeseries('서버별 store 적재 (줄/초)', '서버별 store 의 ClickHouse 적재 속도. 왼쪽 서버별 Kafka 기록과 같은 서버끼리 짝이 맞아야 한다.',
                       [(srv_label(f'sum by (host) (rate(oht_pipeline_records_total{{{H}}}{R}))'), '{{srv}}')], unit='short', decimals=0, fill=0), 8, 7)
    L.newline()
    ST = f'{H},role=~"store|all"'
    workers = f'(sum(oht_pipeline_workers{{{ST}}}) or count(kafka_consumer_poll_idle_ratio_avg{{{ST}}}))'
    L.put(g.stat('소비자 수', S['kafka.noconsumer'].description(), S['kafka.noconsumer'].q(H), crit=0, direction='down',
                 color_mode='value', base='text', no_value='데이터 없음'), 4, 3)
    L.put(g.stat('저장 워커 수(설정)', 'store 들의 Kafka 소비 워커 수 설정 합계. 파티션 수보다 많으면 남는 워커는 논다.',
                 f'sum(oht_pipeline_workers{{{ST}}})', decimals=0, no_value='데이터 없음'), 4, 3)
    L.put(g.stat('재배정 (시간 범위)', '대시보드 시간 범위 동안 store 소비자 재배정(리밸런스) 횟수. 재배정 동안 저장이 멈춘다(강제 종료 시 약 45초).',
                 f'sum(increase(kafka_consumer_coordinator_rebalance_total{{{H}}}[$__range]))', warn=1, decimals=0, no_value='데이터 없음'), 4, 3)
    L.put(g.stat('쓰기 거부·리더 없음', S['kafka.isr'].description(), S['kafka.isr'].q(H), crit=1, no_value='데이터 없음'), 4, 3)
    L.put(g.stat('복제 지연 파티션', S['kafka.underrep'].description(), S['kafka.underrep'].q(H), warn=1, no_value='데이터 없음'), 4, 3)
    L.put(g.stat('보존 삭제(10분)', S['kafka.retention'].description(), S['kafka.retention'].q(H), crit=1, no_value='데이터 없음'), 4, 3)
    L.section('store — 왜 막히나')
    L.put(g.timeseries('INSERT 자리 사용률 · 소비자 점유 (%)', S['store.saturated'].description()
                       + '\n\n**INSERT 자리** = store 가 ClickHouse 에 동시에 보낼 수 있는 INSERT 수(writer 수, 기본 8). 사용률 = 지금 INSERT 중인 writer ÷ writer 수. '
                       '100% 면 writer 가 모두 ClickHouse 응답을 기다리는 중 — ClickHouse 쓰기가 천장이다. '
                       '**소비자 점유** = 워커가 Kafka 에서 가져오기를 기다리지 않고 일하는 시간 비율(해독 · INSERT 대기 · commit 대기). '
                       '점유만 높고 INSERT 자리가 낮으면 store 밖(commit 경로 · Kafka)이 느린 것이다.',
                       [(store_insert_util(ST), 'INSERT 자리 사용률'),
                        (f'(1 - avg(kafka_consumer_poll_idle_ratio_avg{{{ST}}})) * 100', '소비자 점유 평균')],
                       unit='percent', warn=90, crit=97, fill=0), 8, 7)
    L.put(g.timeseries('묶음 처리 단계별 시간 (워커 평균, %)', '워커 하나가 시간을 어디에 쓰는지. 해독 · 저장(INSERT) · 격리 · commit 은 묶음 처리 안, 나머지는 Kafka 에서 가져오기 · 대기다.',
                       [(f'sum by (stage) (rate(oht_pipeline_stage_seconds_sum{{{ST},stage!="batch"}}{R})) / on() group_left() {workers} * 100', '{{stage}}'),
                        (f'clamp_min(100 - sum(rate(oht_pipeline_stage_seconds_sum{{{ST},stage="batch"}}{R})) / {workers} * 100, 0)', '가져오기 · 대기')],
                       unit='percent', stack=True, fill=40), 8, 7)
    L.put(g.timeseries('store CPU (코어)', 'store 프로세스가 쓰는 CPU 를 코어 수로 환산했다(1.0 = 코어 하나). 워커 수 선과 같이 그린다.',
                       [(srv_label(f'max by (host) (process_cpu_usage{{{ST}}} * system_cpu_count{{{ST}}})'), 'CPU {{srv}}'),
                        (workers, '워커 수')], unit='short', decimals=2, fill=0), 8, 7)
    L.newline()
    L.put(g.timeseries('INSERT 시간 — store vs ClickHouse (ms)', '성공한 INSERT 한 번의 평균 시간. store 기준은 직렬화 · 전송 · 응답까지, ClickHouse 기준은 서버 안 처리만이다. '
                       'write = 행 직렬화 · 전송, end = ClickHouse 응답 대기. write 가 길면 보내는 쪽(store · 회선), end 가 길면 ClickHouse 쪽이다.',
                       [(f'sum(rate(oht_store_insert_seconds_sum{{{H},result="ok"}}{R})) / sum(rate(oht_store_insert_seconds_count{{{H},result="ok"}}{R})) * 1000', 'store 기준'),
                        (f'sum(rate(ClickHouseProfileEvents_InsertQueryTimeMicroseconds{{{H}}}{R})) / sum(rate(ClickHouseProfileEvents_InsertQuery{{{H}}}{R})) / 1000', 'ClickHouse 기준'),
                        (f'sum(rate(oht_store_insert_phase_seconds_sum{{{H},phase="write"}}{R})) / sum(rate(oht_store_insert_phase_seconds_count{{{H},phase="write"}}{R})) * 1000', 'write 단계'),
                        (f'sum(rate(oht_store_insert_phase_seconds_sum{{{H},phase="end"}}{R})) / sum(rate(oht_store_insert_phase_seconds_count{{{H},phase="end"}}{R})) * 1000', 'end 단계')],
                       unit='ms', fill=0), 8, 7)
    L.put(g.timeseries('INSERT 소요 p50 · p95 (초)', S['store.insertp95'].description(),
                       [(f'histogram_quantile(0.5, sum by (le) (rate(oht_store_insert_seconds_bucket{{{H}}}{R})))', 'p50'),
                        (f'histogram_quantile(0.95, sum by (le) (rate(oht_store_insert_seconds_bucket{{{H}}}{R})))', 'p95'),
                        (f'sum(rate(oht_store_insert_seconds_count{{{H},result="failed"}}{R}))', '실패(회/초)')], unit='s', warn=5, crit=20), 8, 7)
    L.put(g.timeseries('배치 크기 (행/배치)', '배치당 평균 행 수와 poll 한 번에 가져오는 최대 레코드 수(설정). 배치가 작으면 ClickHouse parts 가 빨리 는다.',
                       [(f'sum(rate(oht_store_batch_rows_sum{{{H}}}{R})) / sum(rate(oht_store_batch_rows_count{{{H}}}{R}))', '평균 행/배치'),
                        (f'max(oht_pipeline_max_poll_records{{{ST}}})', '상한(poll 최대)')], unit='short', decimals=0, fill=0), 8, 7)
    L.section('store — 결과 · 격리 · 검증')
    L.put(g.timeseries('배치 결과 (배치/초)', 'stored 저장 · store_failed INSERT 실패(재처리) · quarantine_failed 격리 실패(처리 차단).',
                       [(f'sum by (result) (rate(oht_pipeline_batches_total{{{H}}}{R}))', '{{result}}')], unit='short'), 8, 7)
    L.put(g.timeseries('격리 (사유별, 레코드/초) · 미해결', '격리 사유별 속도와 아직 재투입하지 않은 격리 레코드 수(상한 추정).',
                       [(f'sum by (reason) (rate(oht_pipeline_quarantined_total{{{H}}}{R}))', '{{reason}}'),
                        (f'max(oht_queue_quarantine_unresolved{{{H}}} == oht_queue_quarantine_unresolved{{{H}}})', '미해결')], unit='short'), 8, 7)
    L.put(g.timeseries('저장 검증 이상 (회/초)', 'mismatch = 쓴 행 수가 보낸 행 수와 다름(확인 필요) · missing = 응답에 행 수 정보 없음(유실 증거 아님).',
                       [(f'sum by (check) (rate(oht_store_insert_written_rows_anomaly_total{{{H}}}{R}))', '{{check}}')], unit='short'), 8, 7)
    return g.dashboard('oht-queue-store', BOARDS['oht-queue-store'][0], BOARDS['oht-queue-store'][1], L, links=NAV, tags=['queue', 'store'])


# ── 05 ClickHouse ────────────────────────────────────────────────────────────────────────────

def clickhouse_board():
    S = __import__('signals').SIGNAL_BY_ID
    L = g.Layout()
    stage_row(L, ['db'], w=4, h=4)
    L.put(g.stat('가동 시간', 'ClickHouse 서버가 마지막으로 시작된 뒤 지난 시간. 실험 중에 작아지면 재시작한 것이다.',
                 f'min(ClickHouseAsyncMetrics_Uptime{{{H}}})', unit='s', decimals=0, no_value='데이터 없음'), 4, 4)
    L.put(g.text('읽는 법', '**parts** 가 오르면 INSERT 가 너무 잦거나 병합이 못 따라간다(지연 1000 · 거부 3000). 병합 풀 작업이 풀 크기에 붙으면 병합이 밀린다. '
                 '조회(SELECT)가 느려지면 쓰기와 CPU · 디스크를 나눠 쓰는 것이다. 값은 ClickHouse 서버 전체(시스템 로그 테이블 포함)라 store 적재 행 수와 정확히 같지 않다.'), 16, 4)
    L.newline()
    L.put(problems_table(['db']), 24, 4)
    L.section('쓰기 · 조회')
    L.put(g.timeseries('삽입 행 (초당)', 'ClickHouse 전체에 들어간 행 수(초당).',
                       [(f'sum(rate(ClickHouseProfileEvents_InsertedRows{{{H}}}{R}))', '행/초')], unit='short', decimals=0), 6, 7)
    L.put(g.timeseries('삽입 바이트 (초당)', 'ClickHouse 전체에 들어간 바이트(압축 전, 초당).',
                       [(f'sum(rate(ClickHouseProfileEvents_InsertedBytes{{{H}}}{R}))', '바이트/초')], unit='Bps'), 6, 7)
    L.put(g.timeseries('INSERT · SELECT 쿼리 (초당) · 실패', 'INSERT · SELECT 쿼리 속도와 실패 · 메모리 한도 초과 속도(초당). 실패가 0보다 크면 store 적재 실패 · 조회 오류와 같은 시각인지 본다.',
                       [(f'sum(rate(ClickHouseProfileEvents_InsertQuery{{{H}}}{R}))', 'INSERT'),
                        (f'sum(rate(ClickHouseProfileEvents_SelectQuery{{{H}}}{R}))', 'SELECT'),
                        (f'sum(rate(ClickHouseProfileEvents_FailedInsertQuery{{{H}}}{R}))', 'INSERT 실패'),
                        (f'sum(rate(ClickHouseProfileEvents_FailedSelectQuery{{{H}}}{R}))', 'SELECT 실패'),
                        (f'sum(rate(ClickHouseProfileEvents_QueryMemoryLimitExceeded{{{H}}}{R}))', '메모리 한도 초과')], unit='short'), 6, 7)
    L.put(g.timeseries('쿼리 평균 시간 (ms)', 'INSERT · SELECT 쿼리 하나의 평균 소요(마이크로초 합 ÷ 횟수).',
                       [(f'sum(rate(ClickHouseProfileEvents_InsertQueryTimeMicroseconds{{{H}}}{R})) / sum(rate(ClickHouseProfileEvents_InsertQuery{{{H}}}{R})) / 1000', 'INSERT'),
                        (f'sum(rate(ClickHouseProfileEvents_SelectQueryTimeMicroseconds{{{H}}}{R})) / sum(rate(ClickHouseProfileEvents_SelectQuery{{{H}}}{R})) / 1000', 'SELECT')],
                       unit='ms', fill=0), 6, 7)
    L.newline()
    L.put(g.timeseries('조회가 읽은 행 (초당)', 'SELECT 가 읽은 행 수(초당). 조회 하나가 많이 읽을수록 쓰기와 디스크 · CPU 를 더 나눠 쓴다.',
                       [(f'sum(rate(ClickHouseProfileEvents_SelectedRows{{{H}}}{R}))', '읽은 행/초')], unit='short', decimals=0), 8, 7)
    L.put(g.timeseries('파일 읽기 · 쓰기 (바이트/초)', 'ClickHouse 가 데이터 파일에서 읽고 쓴 양(쿼리 · 병합 · INSERT 합). OS 캐시에서 읽은 것도 포함한다.',
                       [(f'sum(rate(ClickHouseProfileEvents_ReadBufferFromFileDescriptorReadBytes{{{H}}}{R}))', '읽기'),
                        (f'sum(rate(ClickHouseProfileEvents_WriteBufferFromFileDescriptorWriteBytes{{{H}}}{R}))', '쓰기')], unit='Bps'), 8, 7)
    L.put(g.timeseries('CPU (%)', 'ClickHouse 가 보는 노트북(또는 VM) 전체 CPU 사용률(사용자 + 시스템)과 디스크를 기다린 시간 비율.',
                       [(f'max((ClickHouseAsyncMetrics_OSUserTimeNormalized{{{H}}} + ClickHouseAsyncMetrics_OSSystemTimeNormalized{{{H}}}) * 100)', 'CPU'),
                        (f'max(ClickHouseAsyncMetrics_OSIOWaitTimeNormalized{{{H}}} * 100)', '디스크 대기')],
                       unit='percent', warn=80, crit=95, fill=0), 8, 7)
    L.section('parts · 병합')
    L.put(g.timeseries('파티션당 최대 parts', S['db.parts'].description(),
                       [(f'max(ClickHouseAsyncMetrics_MaxPartCountForPartition{{{H}}})', '최대 parts')], unit='short', warn=300, crit=600), 6, 7)
    L.put(g.timeseries('활성 parts', '전체 활성 parts 수.', [(f'max(ClickHouseMetrics_PartsActive{{{H}}})', '활성 parts')],
                       unit='short', decimals=0), 6, 7)
    L.put(g.timeseries('병합 풀 (작업 / 크기)', '지금 도는 병합 · 변경 작업 수와 병합 풀 크기. 작업이 풀 크기에 붙어 있으면 병합이 줄을 선다.',
                       [(f'max(ClickHouseMetrics_BackgroundMergesAndMutationsPoolTask{{{H}}})', '작업'),
                        (f'max(ClickHouseMetrics_BackgroundMergesAndMutationsPoolSize{{{H}}})', '풀 크기'),
                        (f'max(ClickHouseMetrics_Merge{{{H}}})', '실행 중 병합')], unit='short', decimals=0, fill=0), 6, 7)
    L.put(g.timeseries('병합 행 (초당)', '병합이 다시 쓴 행 수(초당). 삽입 행보다 몇 배 큰 것은 정상이다(같은 행을 여러 번 합친다).',
                       [(f'sum(rate(ClickHouseProfileEvents_MergedRows{{{H}}}{R}))', '병합 행/초')], unit='short', decimals=0), 6, 7)
    L.newline()
    L.put(g.timeseries('INSERT 지연 · 거부 (5분)', '지연은 parts 과다로 일부러 늦춘 INSERT, 거부는 Too many parts.',
                       [(f'sum(increase(ClickHouseProfileEvents_DelayedInserts{{{H}}}[5m]))', '지연'),
                        (f'sum(increase(ClickHouseProfileEvents_RejectedInserts{{{H}}}[5m]))', '거부')], unit='short', decimals=0), 8, 7)
    L.put(g.timeseries('테이블 전체 크기', 'MergeTree 테이블 전체가 디스크에 차지하는 크기(압축 후, 시스템 테이블 제외).',
                       [(f'max(ClickHouseAsyncMetrics_TotalBytesOfMergeTreeTables{{{H}}})', '크기')], unit='bytes'), 8, 7)
    L.put(g.stat('테이블 전체 행 수', 'MergeTree 테이블 전체 행 수(시스템 테이블 제외, 병합 전 중복 포함).',
                 f'max(ClickHouseAsyncMetrics_TotalRowsOfMergeTreeTables{{{H}}})', unit='short', decimals=0, no_value='데이터 없음'), 8, 7)
    L.section('자원')
    L.put(g.timeseries('메모리 사용률 (%)', S['db.memory'].description(),
                       [(S['db.memory'].q(H), '메모리')], unit='percent', warn=70, crit=85), 6, 7)
    L.put(g.timeseries('디스크 여유 (%)', S['db.disk'].description(),
                       [(f'min(ClickHouseAsyncMetrics_FilesystemMainPathAvailableBytes{{{H}}} / ClickHouseAsyncMetrics_FilesystemMainPathTotalBytes{{{H}}}) * 100', '여유')],
                       unit='percent', warn=30, crit=15, direction='down'), 6, 7)
    L.put(g.timeseries('디스크 남은 시간 (지금 속도)', '남은 공간 ÷ 최근 30분 동안 줄어든 속도. 줄고 있을 때만 값이 있다. 병합이 임시 공간을 쓰고 돌려주므로 짧게 출렁인다.',
                       [(f'min(ClickHouseAsyncMetrics_FilesystemMainPathAvailableBytes{{{H}}}) / (-min(deriv(ClickHouseAsyncMetrics_FilesystemMainPathAvailableBytes{{{H}}}[30m])) > 0)', '남은 시간')],
                       unit='s', warn=86400, crit=21600, direction='down'), 6, 7)
    L.put(g.timeseries('연결 · 동시 쿼리', 'HTTP · TCP 연결 수와 동시에 실행 중인 쿼리.',
                       [(f'max(ClickHouseMetrics_HTTPConnection{{{H}}})', 'HTTP 연결'), (f'max(ClickHouseMetrics_TCPConnection{{{H}}})', 'TCP 연결'),
                        (f'max(ClickHouseMetrics_Query{{{H}}})', '실행 중 쿼리')], unit='short', decimals=0, fill=0), 6, 7)
    return g.dashboard('oht-clickhouse', BOARDS['oht-clickhouse'][0], BOARDS['oht-clickhouse'][1], L, links=NAV, tags=['clickhouse'])


# ── 08 핵심 지표 10 ────────────────────────────────────────────────────────────────────────────

def key_board():
    """keymetrics.py 의 10개. 위: 시간 범위 전체의 평균 · 상한(stat), 아래: 추세. 발표 · 실험 비교용."""
    L = g.Layout()
    L.put(g.text('읽는 법', '**시간 범위를 실험 구간으로 맞춘다**(파란 실행 표시 사이를 드래그하거나 위 시간 선택). 각 칸의 두 값은 '
                 '그 구간 전체의 **평균**과 **상한(최대)** 이다(15초 표본). 유실은 구간 **합계**다. '
                 '워밍업을 빼려면 시작을 조금 늦춘다. `bench/obs/key_metrics.py record` 가 같은 식으로 실험마다 기록하고 '
                 '`compare` 로 실험끼리 나란히 놓는다. 모두 워커 바깥(LB · Kafka · ClickHouse · cAdvisor · Fluent Bit)에서 재므로 '
                 'Spring · Rust 를 같은 기준으로 비교한다. 7 · 8 · 9번은 자원 수집이 켜진 PC 에서만 나온다.'), 24, 3)
    better = {'up': '클수록 좋다', 'down': '작을수록 좋다'}
    for group in GROUPS:
        L.section(group)
        for m in [k for k in KEY_METRICS if k.group == group]:
            desc = f'**무엇**: {m.what}\n\n**비교**: {better[m.better]} · 구간 {m.part}'
            if m.note:
                desc += f'\n\n**주의**: {m.note}'
            title = f'{m.n}. {m.title} ({m.unit_text})'
            if m.kind == 'total':
                L.put(g.stat(title, desc + '\n\n**값**: 시간 범위 전체 합계.', m.total(H, '$__range'), unit=m.grafana_unit,
                             crit=1, no_value='데이터 없음'), 8, 5)
            else:
                L.put(g.stat(title, desc + '\n\n**값**: 시간 범위 전체의 평균 · 상한(최대).',
                             [m.over('avg', H, '$__range'), m.over('max', H, '$__range')], unit=m.grafana_unit,
                             legends=['평균', '상한'], name_inside=False, text_mode='value_and_name', no_value='데이터 없음',
                             decimals=m.decimals), 8, 5)
        if group == '맞는가':
            L.put(g.text('최종 판정', '유실 0 은 필요조건이다. **중복 · 줄 단위 일치**는 Prometheus 로 알 수 없으므로 '
                         'QA-915 `verify`(발생 줄 ↔ DB 행 대조) 리포트로 확정한다.'), 16, 5)
    L.section('추세 (위 값이 어디서 나왔는지)')
    for m in [k for k in KEY_METRICS if k.kind == 'gauge']:
        L.put(g.timeseries(f'{m.n}. {m.title} ({m.unit_text})', f'**무엇**: {m.what}', [(m.trend(H), m.title)], unit=m.grafana_unit,
                           decimals=m.decimals, legend_calcs=('mean', 'max')), 8, 7)
    return g.dashboard('oht-key', BOARDS['oht-key'][0], BOARDS['oht-key'][1], L, links=NAV, tags=['key-metrics'])


# ── 06 자원 ───────────────────────────────────────────────────────────────────────────────────

def resources_board():
    # 2026-11-11: 06 정리(사용자 요청). JVM 구역(힙 · GC · 스레드 · 파일 핸들)을 뺐다 — ingest · store 가 Rust 라 값이 api 하나뿐이다.
    # 그 밖에 뺀 것: 자원 압박(PSI) · load1(CPU 사용률과 같은 이야기) · 네트워크 드롭 · 오류(Docker Desktop 에서는 node-exporter 가 자기 NIC 만 봐 늘 0).
    # Linux 호스트는 '/', Docker Desktop(WSL VM)은 '/' 마운트가 없고 데이터 디스크가 /var/lib 로 보인다(2026-10-28 확인).
    DATA_FS = 'mountpoint=~"/|/var/lib|/var/lib/docker"'
    DISKS = 'device!~"loop.*|ram.*|sr.*|zram.*"'
    L = g.Layout()
    JOIN = f'* on (host, id) group_left (container, compose_service, device) oht_container_info{{{H}}}'
    L.put(g.text('읽는 법', '**노트북(VM)** → **컨테이너** → **서버 프로세스** 순. 병목 판정: 대기열이 쌓이는데 그 구간 컨테이너 CPU 가 100%(코어 수만큼)면 하드웨어, '
                 'CPU 가 남는데 쌓이면 설정 상한(유입 상한 · 워커 수)이다. 노트북 · 컨테이너 지표는 키트가 자원 수집(cAdvisor · node-exporter)을 켠 PC 에서만 보인다.'), 24, 2)
    L.section('노트북 (Docker VM)')
    L.put(g.timeseries('VM 메모리 사용률 (%)', 'Docker VM 전체 메모리 사용률(노트북별). QA-915 기동 게이트가 70%.',
                       [(f'(1 - node_memory_MemAvailable_bytes{{{H}}} / node_memory_MemTotal_bytes{{{H}}}) * 100', '{{host}}')],
                       unit='percent', warn=70, crit=85), 8, 7)
    L.put(g.timeseries('VM CPU 사용률 (%)', '전체 코어 대비 사용률(노트북별).',
                       [(f'(1 - avg by (host) (rate(node_cpu_seconds_total{{{H},mode="idle"}}{R}))) * 100', '{{host}}')],
                       unit='percent', warn=80, crit=95, fill=0), 8, 7)
    L.put(g.timeseries('VM 디스크 여유 (%)', '데이터 디스크 여유(Linux 는 /, Docker Desktop 은 /var/lib). 발생기 출력 · 버퍼 · Kafka · ClickHouse 가 같은 VM 디스크를 쓴다.',
                       [(f'min by (host) (node_filesystem_avail_bytes{{{H},{DATA_FS}}} / node_filesystem_size_bytes{{{H},{DATA_FS}}}) * 100', '{{host}}')],
                       unit='percent', warn=20, crit=10, direction='down'), 8, 7)
    L.newline()
    L.put(g.timeseries('디스크 IO 사용률 (%)', '디스크가 요청을 처리하느라 바빴던 시간 비율(장치별 최대). 100% 근처면 디스크가 병목이다.',
                       [(f'max by (host) (rate(node_disk_io_time_seconds_total{{{H},{DISKS}}}{R})) * 100', '{{host}}')],
                       unit='percent', warn=80, crit=95, fill=0), 12, 7)
    L.put(g.timeseries('VM 네트워크 (바이트/초)', '노트북(Docker VM)이 LAN 과 주고받은 실제 바이트(cAdvisor 가 본 VM 전체 eth0). '
                       'G 송신 · S 수신 = 수집(G→LB→S), S 송신 · D 수신 = store→ClickHouse INSERT, D 송신 = 조회 응답 · INSERT 응답.',
                       [(f'sum by (host) (rate(container_network_receive_bytes_total{{{H},id="/",interface="eth0"}}{R}))', '수신 {{host}}'),
                        (f'sum by (host) (rate(container_network_transmit_bytes_total{{{H},id="/",interface="eth0"}}{R}))', '송신 {{host}}')],
                       unit='Bps'), 12, 7)
    L.section('컨테이너')
    L.put(g.table('메모리 상위 10 컨테이너', '작업 메모리(캐시 제외) 상위 10. docker stats 값보다 작다(캐시 포함 여부 차이).',
                  [f'topk(10, max by (host, container, compose_service) (container_memory_working_set_bytes{{{H}}} {JOIN}))'],
                  renames={'host': 'PC', 'container': '컨테이너', 'compose_service': '서비스', 'Value': '메모리'}, sort_col='메모리', units={'메모리': 'bytes'}), 8, 8)
    L.put(g.table('CPU 상위 10 컨테이너 (코어)', '최근 5분 평균 CPU 사용(1.0 = 코어 하나).',
                  [f'topk(10, max by (host, container, compose_service) (rate(container_cpu_usage_seconds_total{{{H}}}[5m]) {JOIN}))'],
                  renames={'host': 'PC', 'container': '컨테이너', 'compose_service': '서비스', 'Value': 'CPU(코어)'}, sort_col='CPU(코어)'), 8, 8)
    L.put(g.table('메모리 / 한도 상위 10 (%)', 'mem_limit 이 있는 컨테이너만. 95% 넘으면 메모리 부족으로 죽기(OOM) 직전.',
                  [f'topk(10, max by (host, container, compose_service) ((container_memory_working_set_bytes{{{H}}} / (container_spec_memory_limit_bytes{{{H}}} > 0)) * 100 {JOIN}))'],
                  renames={'host': 'PC', 'container': '컨테이너', 'compose_service': '서비스', 'Value': '사용/한도(%)'}, sort_col='사용/한도(%)',
                  units={'사용/한도(%)': 'percent'}), 8, 8)
    L.put(g.timeseries('Fluent Bit 대당 메모리', '장비별 Fluent Bit 컨테이너 작업 메모리의 평균 · 최대. 평균 × 목표 대수가 그 노트북에 필요한 메모리 근사다(+ 여유).',
                       [(f'avg(container_memory_working_set_bytes{{{H}}} {JOIN} and on (host, id) oht_container_info{{{H},device!=""}})', '평균'),
                        (f'max(container_memory_working_set_bytes{{{H}}} {JOIN} and on (host, id) oht_container_info{{{H},device!=""}})', '최대')],
                       unit='bytes'), 8, 7)
    L.put(g.timeseries('OOM · CPU 제한 (초당)', 'OOM 발생(컨테이너별)과 CPU 할당 제한에 걸린 시간. OOM 은 1회라도 위험.',
                       [(f'sum by (container) (increase(container_oom_events_total{{{H}}}[5m]) {JOIN}) > 0', 'OOM {{container}}'),
                        (f'topk(5, sum by (container) (rate(container_cpu_cfs_throttled_seconds_total{{{H}}}{R}) {JOIN}))', '제한 {{container}}')],
                       unit='short'), 16, 7)
    L.newline()
    L.put(g.table('컨테이너 재시작 (시간 범위)', '대시보드 시간 범위 동안 시작 시각이 바뀐 컨테이너(같은 컨테이너의 재시작). 다시 만든 컨테이너는 새 컨테이너로 보여 여기 나오지 않는다.',
                  [f'sum by (host, container, compose_service) (changes(container_start_time_seconds{{{H}}}[$__range]) {JOIN}) > 0'],
                  renames={'host': 'PC', 'container': '컨테이너', 'compose_service': '서비스', 'Value': '재시작'}, sort_col='재시작'), 24, 5)
    L.section('서버 프로세스 (ingest · store · api)')
    JV = f'{H},job="oht-backend"'
    L.put(g.timeseries('프로세스 CPU (코어)', '역할별 서버 프로세스가 쓰는 CPU 를 코어 수로 환산했다(1.0 = 코어 하나).',
                       [(srv_label(f'max by (host, role) (process_cpu_usage{{{JV}}} * system_cpu_count{{{JV}}})'), '{{srv}} {{role}}')],
                       unit='short', decimals=2, fill=0), 8, 7)
    L.put(g.timeseries('경고 · 오류 로그 (회/분)', '역할별 서버가 남긴 경고(WARN) · 오류(ERROR) 로그 수(분당).',
                       [(srv_label(f'sum by (host, role, level) (rate(logback_events_total{{{JV},level=~"warn|error"}}{R})) * 60'), '{{srv}} {{role}} {{level}}')],
                       unit='short'), 8, 7)
    L.put(g.table('서버 가동 시간 · 재시작', '역할별 가동 시간과 대시보드 시간 범위 동안의 재시작 횟수.',
                  [srv_label(f'max by (host, role) (process_uptime_seconds{{{JV}}})'),
                   srv_label(f'sum by (host, role) (resets(process_uptime_seconds{{{JV}}}[$__range]))')],
                  renames={'srv': '서버', 'role': '역할', 'Value #A': '가동 시간', 'Value #B': '재시작'}, sort_col='재시작',
                  units={'가동 시간': 's'}), 8, 7)
    return g.dashboard('oht-resources', BOARDS['oht-resources'][0], BOARDS['oht-resources'][1], L, links=NAV, tags=['resources'])


# ── 07 관측 경로 ──────────────────────────────────────────────────────────────────────────────

def obs_path_board():
    L = g.Layout()
    L.put(g.text('읽는 법', '그래프가 비거나 늦을 때 먼저 본다. **관측 범위** = 작업별 기대 대상 대비 수집 정상. **죽은 대상** = up=0 인 대상. '
                 '**전송 지연** = 각 노트북 에이전트가 관측 서버까지 못 보낸 시간. 비용(대상당 계열 수)은 2,000대 확대 전 확인용.'), 24, 3)
    L.newline()
    L.put(coverage_table(), 12, 8)
    L.put(g.table('죽은 대상 (up = 0)', '긁기에 실패하는 대상. 서비스가 안 떠 있거나, 네트워크에 못 닿거나, 경로가 틀렸다.',
                  [f'up{{{H}}} == 0'], renames={'host': '노트북', 'job': '작업', 'instance': '대상', 'Value': 'up'},
                  hide=('Time', '__name__')), 12, 8)
    L.section('에이전트 → 관측 서버 전송')
    L.put(g.timeseries('관측 최신성 (노트북별, 초)', '각 노트북에서 마지막 표본이 들어온 지 몇 초. 60초 넘으면 그 노트북 그래프가 늦다.',
                       [(f'time() - max by (host) (timestamp(up{{{H}}}))', '{{host}}')], unit='s', warn=60, crit=300), 8, 7)
    L.put(g.timeseries('전송 대기 · 실패', '에이전트 WAL 에서 아직 못 보낸 표본 수와 보내다 실패한 속도(401 은 재시도 없이 버림).',
                       [(f'sum by (host) (prometheus_remote_storage_samples_pending{{{H},job="agent"}})', '대기 {{host}}'),
                        (f'sum by (host) (rate(prometheus_remote_storage_samples_failed_total{{{H},job="agent"}}{R}))', '실패 {{host}}')],
                       unit='short'), 8, 7)
    L.put(g.timeseries('전송 지연 (초)', '에이전트가 가진 가장 최근 표본과 관측 서버에 보낸 가장 최근 표본의 시각 차.',
                       [(f'max by (host) (prometheus_remote_storage_queue_highest_timestamp_seconds{{{H},job="agent"}} - prometheus_remote_storage_queue_highest_sent_timestamp_seconds{{{H},job="agent"}})', '{{host}}')],
                       unit='s', warn=30, crit=120), 8, 7)
    L.section('비용')
    L.put(g.table('작업별 계열 수 · 대상 수', 'relabel 뒤 남은 계열 수(대상 합)와 대상 수. 1,000대 환산 = Fluent Bit 계열 ÷ 대상 수 × 1,000.',
                  [f'sum by (job) (scrape_samples_post_metric_relabeling{{{H}}})', f'count by (job) (up{{{H}}})'],
                  renames={'job': '작업', 'Value #A': '계열 수', 'Value #B': '대상 수'}, sort_col='계열 수'), 12, 8)
    L.put(g.timeseries('긁기 소요 (작업별 최대, 초)', '한 번 긁는 데 걸리는 시간. 수집 주기(15초)에 가까우면 대상을 나눠야 한다.',
                       [(f'max by (job) (scrape_duration_seconds{{{H}}})', '{{job}}')], unit='s', warn=5, crit=10), 12, 8)
    return g.dashboard('oht-obs-path', BOARDS['oht-obs-path'][0], BOARDS['oht-obs-path'][1], L, links=NAV, tags=['observability'])


# ── 호버 설명 ──────────────────────────────────────────────────────────────────────
# 패널 정보 아이콘에 뜨는 설명. 검토를 마친 장은 test_dashgen 이 빠짐없이 있는지 검사한다(REVIEWED_BOARDS).
TILE_GUIDE = '초록 정상 · 노랑 주의 · 빨강 위험 · 회색 수집 대상 없음. 왜 그런지는 아래 "지금 문제" 표에서 보고, 누르면 상세 장으로 간다.'
COMMON_GUIDE = {
    '지금 문제': '비어 있으면 문제 없음. 위험이 위로 온다. 기준 칸이 판정 조건이고, 복구되면 판정 창이 지난 뒤 사라진다.',
    '관측 범위': '기대 대상과 수집 정상이 같으면 정상. 다르면 그 작업의 그래프가 비어 있을 수 있어 구간 신호등도 노랑·빨강이 된다.',
    '시험 구간 누적': '유실 확정 줄은 0이어야 한다. 시간 범위를 실험 구간에 맞춰 보고, 재시작이 있었으면 그 앞은 빠진다.',
}
READING = {
    'oht-agent': {
        '발생기': TILE_GUIDE, 'Fluent Bit': TILE_GUIDE,
        'Fluent Bit 수집 중 / 기대': '두 값이 같으면 정상. 수집 중이 작으면 해당 컨테이너 그래프가 비어 있다. 장비 수가 아니라 컨테이너 수다.',
        '발생 · 읽음 · 전송 (줄/초)': '세 선이 겹치면 정상. 읽음이 발생보다 낮으면 파일 읽기가 밀리고, 전송이 읽음보다 낮으면 보내는 쪽에 쌓인다. 생성이 끝난 뒤 전송이 이어지면 밀린 양을 따라잡는 중이다.',
        '재시도 · 포기 · 폐기 (회/초)': '재시도는 서버가 못 받을 때의 정상 동작이라 유실이 아니다. 포기 · 폐기 · 출력 오류가 0보다 크면 유실을 의심한다.',
        '디스크 버퍼 사용률 (%)': '장비별 상한 1G 기준이라 묶음 모드에서는 장비 수만큼 나뉘어 낮게 나온다. 80%에 닿으면 폐기가 시작되지만, 낮다고 밀림이 없는 건 아니다. 밀림은 위 발생 · 읽음 · 전송 차이로 본다.',
        '문제 장비 수': '입력 정지 · 폐기는 1대라도 문제다. 재시도 중은 최근 5분에 한 번이라도 재시도한 수라 몰림이 끝나도 5분간 남는다.',
        '전송 지연 p50 · p95 (초)': '작을수록 좋다. 측정 상한이 30초라 30에 붙어 있으면 "30초 이상"이라는 뜻이고, 실제 값은 더 클 수 있다.',
        '재시도 많은 장비 (10분)': '같은 장비가 계속 위에 있으면 그 장비 경로나 버퍼를 본다. 전체가 비슷하면 서버나 회선 문제다.',
        '버퍼 사용 높은 장비': '한두 대만 높으면 그 장비 문제, 전체가 높으면 서버나 회선 문제다.',
        '파일 열기 · 회전 (10분)': '시간 단위 파일이 바뀌는 정시 근처에 오른다. 발생 중인데 오래 0이면 그 장비의 새 파일을 못 찾는 중이다.',
    },
    'oht-entry': {
        # 서버별(S1 · S2)
        'LB → 서버별 요청 (요청/초)': '2대면 두 선이 겹쳐야 정상. 한쪽이 계속 낮으면 그 서버가 빠졌거나(아래 배정 상태) 느린 것이다.',
        '서버별 분배 비율 (%)': '50 : 50 근처면 정상. 한쪽이 계속 60% 를 넘으면 다른 서버가 빠졌거나 느려 덜 가는 것이다.',
        '서버별 ingest 처리 p95 (초)': '두 선이 겹치면 정상. 한 서버만 높으면 그 서버의 유입 상한 · CPU 를 본다.',
        '서버별 거절 · 오류 응답 (요청/초)': '0 이어야 한다. 한 서버의 503 만 오르면 그 서버의 유입 상한이 먼저 찬 것, 502 · 504 는 그 서버에 못 닿은 것이다.',
        '서버별 수신 회선 (bit/초)': '두 선이 비슷해야 정상. 회선 한도(유선 100 Mbit)에 붙어 평평하면 그 회선이 병목이다.',
        '서버별 ingest 수락 (줄/초)': '두 선이 겹쳐야 정상(LB 분배 비율과 같은 비율).',
        '서버별 유입 상한 사용률 (%)': '70% 주의 · 90% 위험. 요청 수가 먼저 차면 처리가 늦은 것, 바이트가 먼저 차면 묶음이 큰 것이다. 두 서버가 비슷해야 한다.',
        '서버별 ingest CPU (%)': 'CPU 는 그 PC 코어 전체 대비라 100% 가 코어 전부다. 두 서버가 비슷해야 하고 한쪽만 높으면 그 PC 의 다른 부하나 분배 쏠림이다.',
        # 서버 상태 검사(OPS-821)
        '상태 검사': '켜짐이면 정상. 꺼짐이면 죽은 서버를 LB 가 요청 실패로만 알아차린다.',
        '뺀 서버 수': '0 이면 정상. 1 이상이면 아래 "서버별 배정 상태"에서 어느 서버인지 본다.',
        'fail-open pool': '0 이어야 한다. 1 이면 한 pool 의 서버가 전부 검사에 실패한 것이라 검사 경로부터 본다.',
        '마지막 검사 후 (초)': '수십 초 안이면 정상(수집 주기 15 초). 계속 늘면 검사 루프가 멈췄다.',
        '서버별 배정 상태 (1 받음 · 0 뺌)': '모든 선이 1 이면 정상. 0 으로 떨어진 구간 = 그 서버를 뺀 시간.',
        '상태 검사 실패 (회/초)': '0 이어야 정상. 1 근처로 계속이면 그 서버가 죽었거나 닿지 않는다. 가끔 튀는 값은 순간 시간 초과다.',
        '상태 검사 응답 시간 (초)': '수 ms 가 정상. 부하 중 수백 ms 로 오르면 그 서버의 새 연결 수락이 느린 것이다.',
        'nginx reload 횟수 (회/분)': '평소에는 0 이고 서버가 빠지거나 돌아올 때만 생긴다. 계속 생기면 서버가 들락날락하는 것이다.',
        'LB': TILE_GUIDE, 'ingest': TILE_GUIDE, 'API': TILE_GUIDE,
        '앞단 대기 평균': '1초를 넘으면 G~LB 구간이 느린 것이다. 이 값만 높고 ingest 처리 평균이 낮으면 서버가 아니라 회선이나 보내는 PC를 본다.',
        'ingest 처리 평균': '1초를 넘으면 서버 쪽이 느린 것이다. 아래 서버별 유입 상한 · CPU 를 이어서 본다.',
        '열린 연결': '보내는 Fluent Bit 출력 수와 비슷하면 정상이다. 계속 늘면 요청이 끝나지 않고 쌓이는 중이다.',
        '수신 회선': '회선 한도와 비교한다. 팀 공유기 유선은 100 Mbit이다. 한도보다 한참 낮은데 앞단 대기가 크면 보내는 PC나 무선 품질을 의심한다.',
        '앞단 포기 비율 (5분)': '0% 가 정상. 1% 를 넘으면 주의. Fluent Bit 이 다시 보내므로 유실은 아니지만, 서버가 이미 처리한 묶음이면 중복이 된다.',
        '버려진 응답 413·415 (10분)': '0이 정상. 413(본문 8 MiB 초과) · 415(형식 · 압축 불일치)는 묶음이 재시도 없이 버려진다. 400 은 대부분 408 뒤 조각이라 여기서 뺐다 — 진짜 폐기는 02 「폐기 레코드」로 확정',
        '수집 요청 상태코드 (요청/초)': '대부분 200 이면 정상. 503 은 ingest 가 바쁘거나 Kafka 발행에 실패해 돌려보낸 것, 502·504 는 서버에 못 닿은 것, 408·499 는 G~LB 에서 끊긴 것이고 모두 재시도된다. 413·415 만 버려진다',
        '요청 1건 소요 시간 — 어디서 걸렸나 (평균, 초)': '어느 색이 두꺼운지 본다. 앞단 대기가 두꺼우면 회선이나 보내는 PC, ingest 처리가 두꺼우면 서버 쪽이다.',
        '동시 연결 수': '보내는 Fluent Bit 출력 수와 비슷하면 정상(출력마다 연결을 열어 두고 다시 쓴다). 처리 중이 계속 늘면 요청이 끝나지 않고 쌓이는 중이다. 유휴가 많고 처리 중이 적으면 여유가 있다',
        '새 연결 · 버린 연결 (개/초)': '새 연결은 요청 수보다 훨씬 작아야 정상(연결 재사용). 요청 수에 가깝게 오르면 연결이 자꾸 끊기는 중이다(408·499 · reload 와 같이 본다). 버린 연결은 0 이어야 하고, 0 보다 크면 연결 한도를 넘었다',
        '오류 응답 — 버려짐 · 재시도됨 (요청/초)': '413·415(버려짐)는 0 이어야 한다. 503 이 가장 흔한 오류다 — 아래 「수집 요청 결과」에서 rejected_busy(바쁨)인지 kafka_unavailable(Kafka 발행 실패)인지 본다. 502·504 는 서버 장애 · 과부하, 408·499 는 G~LB 회선 · 보내는 PC 문제. 400 이 408 과 같이 움직이면 조각이라 무시해도 된다. unparsed 가 오르면 LB 지표 자체가 틀린 것이다',
        '수집 요청 결과 (요청/초)': 'accepted 가 대부분이면 정상. rejected_busy 는 유입 상한에 걸린 것이고 재시도된다. kafka_unavailable 은 Kafka 발행 실패라 0 이어야 한다.',
        '바쁨 거절 사유 (회/초)': '0이 정상. 바이트 상한이 많으면 묶음이 크거나 바이트 상한이 작은 것, 요청 수 상한이 많으면 처리가 늦은 것(CPU · Kafka 발행)이다.',
        'ingest 수락 응답 p50 · p95 (200만)': '1초를 넘으면 서버별 CPU 와 Kafka(04) 를 본다. LB 의 ingest 처리보다 훨씬 작으면 ingest 가 받기 전에 기다린 것이다.',
        'Fluent Bit 묶음 1개에 든 줄 수': '실시간이면 낮고 일정하다. 갑자기 몇 배로 커지면 밀린 로그를 따라잡는 중이다(Fluent Bit 이 쌓인 만큼 크게 묶는다).',
        '레코드 VALID · INVALID (줄/초)': 'INVALID 는 0에 가까워야 한다. 늘면 원문 형식이 바뀐 것이다(저장은 된다).',
        '재전송 중복 추정 (%)': '0 에 가까워야 한다. 실험이 끝난 뒤 시간 범위를 실험 구간에 맞춰 본다(도중에는 집계 시점 차이로 출렁인다). 1% 를 넘으면 408 · 499 · 504 가 많았던 구간을 본다.',
        '재전송 중복 추정 (줄)': '0 에 가까워야 한다. 위 비율과 같이 본다.',
        '조회 요청 (경로별, 요청/초)': '조회 부하가 있었는지 먼저 본다. 비어 있으면 아래 p95 · 오류도 비어 있는 게 정상이다.',
        '조회 응답 p95 (경로별)': '1초 미만이 목표다. 어떤 경로만 느린지 본다(검색은 기간 · 조건에 따라 길다).',
        '조회 오류 · 거절 (요청/초)': '5xx 와 거절은 0 이어야 한다. 4xx 는 요청 문제일 수 있다.',
    },
    'oht-queue-store': {
        '서버별 Kafka 기록 (줄/초)': '두 선이 비슷해야 LB 분배가 고른 것이다. 한 서버만 0 이면 그 서버의 ingest 가 발행을 못 하는 중이다(03 「수집 요청 결과」의 kafka_unavailable).',
        '서버별 밀림 (건)': '둘 다 0 근처면 정상. 한 서버만 오르면 그 서버의 store 가 느리거나 멈춘 것이다.',
        '서버별 store 적재 (줄/초)': '왼쪽 서버별 Kafka 기록과 같은 서버끼리 같아야 한다. 한 서버만 낮으면 그 서버 store 의 INSERT · commit 을 본다.',
        'Kafka': TILE_GUIDE, 'store': TILE_GUIDE,
        '기록 vs 적재 (줄/초)': '두 선이 겹치면 정상. 적재가 기록보다 낮게 평평하면 저장이 천장에 닿은 것이다. 생성이 끝난 뒤 적재가 기록보다 높으면 밀린 것을 따라잡는 중이다.',
        '밀림 (건)': '0 근처가 정상. 계속 오르면 저장이 유입을 못 따라간다. 가장 밀린 파티션이 전체의 일부면 고르게 밀린 것이다.',
        '밀림 해소 예상 시간': '줄어드는 중일 때만 값이 나온다. 10분 넘으면 주의, 30분 넘으면 위험. 값이 없는데 밀림이 크면 아직 늘고 있는 것이다.',
        '가장 오래된 미처리 (초)': '수 초가 정상. 오르는 동안은 저장이 밀리는 중이다. 노트북 시계가 어긋나면 그만큼 틀린다.',
        '파티션별 밀림 상위 10': '상위가 고르면 전체 처리량 문제, 한두 개만 크면 장비 쏠림이나 그 파티션 담당 워커 문제다.',
        'commit 지연 (ms)': '수 ms 가 정상. 수백 ms 로 오르면 Kafka 쪽이 느린 것이고, 그만큼 저장 주기가 길어진다.',
        '소비자 수': '저장 워커 수와 같아야 한다. 0이면 아무도 저장하지 않는다.',
        '저장 워커 수(설정)': '1이면 워커 하나가 모든 파티션을 순서대로 처리한다. 적재가 천장에 붙고 워커가 바쁘면 이 값을 올리는 것이 첫 후보다.',
        '재배정 (시간 범위)': '0이 정상. 실험 중 오르면 store 재시작 · 멈춤이 있었는지 본다.',
        '쓰기 거부·리더 없음': '0이 정상. 1 이상이면 그 파티션으로 가는 발행이 실패한다.',
        '복제 지연 파티션': '복제 1 구성에서는 항상 0이다.',
        '보존 삭제(10분)': '0이어야 한다. 0보다 크면 저장 전에 지워진 것이라 유실이다.',
        'INSERT 자리 사용률 · 소비자 점유 (%)': '밀림이 쌓이는데 INSERT 자리가 90% 넘으면 DB 에 넣는 손이 모자란 것이다(writer 수 · 배치 크기를 올릴 후보, ClickHouse 코어도 같이). INSERT 자리는 낮은데 소비자 점유만 높으면 store 밖이다 — 단계별 시간에서 commit 이 두꺼우면 Kafka 경로(네트워크), 가져오기 · 대기가 두꺼우면 Kafka fetch. 둘 다 낮은데 밀리면 유입 쪽(ingest · 재시도)을 본다.',
        '묶음 처리 단계별 시간 (워커 평균, %)': '가장 두꺼운 색이 병목이다. store(INSERT)가 두꺼우면 DB 쪽, 해독이 두꺼우면 CPU, commit 이 두꺼우면 store→Kafka 왕복(네트워크 · 브로커), 가져오기 · 대기가 두꺼운데 밀리면 Kafka fetch 쪽이다.',
        'store CPU (코어)': 'CPU 가 워커 수 선에 붙어 있으면 워커가 CPU 를 다 쓰고 있다. 한참 아래면 CPU 가 아니라 기다림(DB 응답 등)이 병목이다.',
        'INSERT 시간 — store vs ClickHouse (ms)': '두 선 차이가 직렬화 · 전송 시간이다. ClickHouse 기준까지 오르면 DB 쪽(05 parts · 병합)을 본다.',
        '배치 결과 (배치/초)': 'stored 만 있으면 정상. store_failed 는 재처리되지만 반복되면 밀림이 커진다. quarantine_failed 는 처리 차단이다.',
        'INSERT 소요 p50 · p95 (초)': '1초 미만이 정상. 5초를 넘으면 주의, 20초면 위험(timeout 30초 근처). 빠른데 밀리면 INSERT 횟수(워커 수)가 모자란 것이다.',
        '배치 크기 (행/배치)': '밀릴 때 평균이 상한선에 붙으면 한 번에 더 가져올 수 없는 상태다. 상한을 올리거나 워커를 늘린다. 평소에 작으면 정상(유입이 적은 것).',
        '격리 (사유별, 레코드/초) · 미해결': '0이 정상. 사유별로 원문 형식 문제를 본다. 미해결은 재투입 전까지 저장소에 없다.',
        '저장 검증 이상 (회/초)': 'mismatch 는 확인이 필요하고, missing 은 검증을 못 한 것뿐이다.',
    },
    'oht-clickhouse': {
        'DB': TILE_GUIDE,
        '가동 시간': '실험 시간보다 길어야 한다. 실험 중에 작아지면 그때 재시작했고, 그동안 store INSERT 가 실패 · 재시도했다.',
        '삽입 행 (초당)': '04 의 store 적재 속도와 비슷하게 움직여야 한다. 시스템 로그 테이블이 더해져 조금 더 크다.',
        '삽입 바이트 (초당)': '행 수와 같은 모양이어야 한다. 행은 그대로인데 바이트만 크게 오르면 행 하나가 커진 것이다.',
        'INSERT · SELECT 쿼리 (초당) · 실패': '실패 · 메모리 한도 초과는 0이어야 한다. INSERT 횟수가 너무 많으면(초당 수백) parts 가 빨리 는다.',
        '쿼리 평균 시간 (ms)': 'INSERT 는 수~수십 ms 가 정상. 쓰기가 몰릴 때 SELECT 만 크게 느려지면 읽기와 쓰기가 자원을 나눠 쓰는 것이다.',
        '조회가 읽은 행 (초당)': '조회 하나가 수억 행을 읽으면 쓰기와 경합한다. 쿼리 평균 시간과 같이 오르는지 본다.',
        '파일 읽기 · 쓰기 (바이트/초)': '쓰기는 INSERT 와 병합이 만든다. 읽기가 크게 오르면 무거운 조회나 병합이 돌고 있다.',
        'CPU (%)': '80% 넘게 붙어 있으면 CPU 가 병목이다. 디스크 대기가 수십 % 면 디스크가 느린 것이다(같은 PC 의 다른 서비스 몫도 포함).',
        '파티션당 최대 parts': '수십이 정상. 300 넘으면 주의, 600 이면 위험(1000 에서 INSERT 지연이 시작된다).',
        '활성 parts': '천천히 오르내리면 정상. 계속 오르기만 하면 병합이 INSERT 를 못 따라간다.',
        '병합 풀 (작업 / 크기)': '작업이 풀 크기 아래면 여유가 있다. 풀 크기에 붙은 채로 parts 가 오르면 병합이 밀리는 중이다.',
        '병합 행 (초당)': '삽입 행보다 몇 배 큰 것이 정상이다. 0에 가깝게 떨어진 채로 parts 가 오르면 병합이 멈춘 것이다.',
        'INSERT 지연 · 거부 (5분)': '둘 다 0이어야 한다. 지연이 생기면 parts 과다, 거부가 생기면 store 배치가 실패한다.',
        '테이블 전체 크기': '실험 동안 일정하게 늘어야 한다. 늘어나는 속도 × 보존 기간이 필요한 디스크다.',
        '테이블 전체 행 수': '병합 전 중복을 포함하므로 저장된 고유 줄 수보다 클 수 있다. 정확한 대조는 QA-915 verify 로 한다.',
        '메모리 사용률 (%)': '컨테이너 메모리 한도가 있으면 그 한도 기준, 없으면 노트북 전체 기준이다. 85% 넘으면 쿼리 · 병합이 실패할 수 있다.',
        '디스크 여유 (%)': '30% 아래면 주의, 15% 아래면 위험(병합에 임시 공간이 필요하다).',
        '디스크 남은 시간 (지금 속도)': '하루(24시간) 아래면 주의, 6시간 아래면 위험. 값이 없으면 디스크가 줄지 않는 것이다.',
        '연결 · 동시 쿼리': '연결이 store · api 수만큼이면 정상. 동시 쿼리가 계속 많으면 조회가 몰린 것이다.',
    },
    'oht-resources': {
        'VM 메모리 사용률 (%)': '70% 넘으면 주의(발생기 기동 게이트), 85% 넘으면 위험. 비어 있으면 그 PC 에서 자원 수집이 꺼진 것이다.',
        'VM CPU 사용률 (%)': '80% 넘게 붙어 있으면 CPU 가 병목이다. "JVM 이 본 값" 은 자원 수집이 없어도 backend 가 있는 PC 에서 보인다.',
        'VM 디스크 여유 (%)': '20% 아래면 주의, 10% 아래면 위험. Kafka · ClickHouse · 발생기 출력이 같은 디스크를 쓴다.',
        '디스크 IO 사용률 (%)': '80% 넘게 붙어 있으면 디스크가 병목이다. 저장 · 병합이 느려지고 Kafka 쓰기도 늦어진다.',
        'VM 네트워크 (바이트/초)': '회선 한도(유선 1 Gbit = 약 125 MB/초, 공유기 100 Mbit 이면 약 12 MB/초)에 붙어 평평하면 회선이 병목이다. 비어 있으면 그 PC 의 자원 수집(cAdvisor)이 꺼졌거나 에이전트가 11-05 이전 설정이다.',
        '메모리 상위 10 컨테이너': '어느 컨테이너가 메모리를 많이 쓰는지 본다. 한도 대비는 오른쪽 표에서 본다.',
        'CPU 상위 10 컨테이너 (코어)': '1.0 이 코어 하나다. 한 컨테이너가 코어 수만큼 쓰면 그 컨테이너가 병목이다.',
        '메모리 / 한도 상위 10 (%)': '90% 넘으면 OOM 이 가깝다. ingest · store 가 위에 있으면 힙 · 한도를 같이 올린다.',
        'Fluent Bit 대당 메모리': '평균 × 대수 + 여유가 그 PC 에 필요한 메모리다. 최대가 평균보다 훨씬 크면 일부 장비만 버퍼가 쌓인 것이다.',
        'OOM · CPU 제한 (초당)': 'OOM 은 0이어야 한다. CPU 제한이 크면 그 컨테이너의 CPU 한도가 작은 것이다.',
        '컨테이너 재시작 (시간 범위)': '비어 있어야 한다. 실험 중 재시작이 있으면 그 시각의 다른 그래프(밀림 · 오류)를 같이 본다.',
        '프로세스 CPU (코어)': '컨테이너 CPU 한도나 워커 수 근처에 붙어 있으면 CPU 가 모자라다.',
        '경고 · 오류 로그 (회/분)': 'error 는 0이어야 한다. warn 이 몰리면 그 시각의 거절 · 재시도를 본다. 내용은 컨테이너 로그에서 본다.',
        '서버 가동 시간 · 재시작': '재시작은 0이어야 한다. 가동 시간이 실험 시간보다 짧으면 실험 중에 다시 떴다.',
    },
}
# 신호 설명(무엇 · 정상 · 주의·위험 · 먼저 볼 곳)을 쓰는 패널의 첫 줄을 맞추려고 이미 "무엇"이 있으면 다시 붙이지 않는다.


def panel_name(p):
    return p.get('title') or (p['targets'][0].get('legendFormat', '') if p.get('targets') else '')


def add_reading(board):
    guides = {**COMMON_GUIDE, **READING.get(board['uid'], {})}
    for p in board['panels']:
        read = guides.get(panel_name(p))
        if read is None or p.get('type') in ('row', 'text'):
            continue
        desc = p.get('description', '')
        if '**무엇**' not in desc:
            desc = f'**무엇**: {desc}'
        p['description'] = f'{desc}\n\n**읽는 법**: {read}'
    return board


def all_boards():
    boards = {
        '01-overview.json': overview(),
        '02-agent.json': agent_board(),
        '03-entry.json': entry_board(),
        '04-queue-store.json': queue_store_board(),
        '05-clickhouse.json': clickhouse_board(),
        '06-resources.json': resources_board(),
        '07-obs-path.json': obs_path_board(),
        '08-key.json': key_board(),
    }
    return {name: add_reading(d) for name, d in boards.items()}
