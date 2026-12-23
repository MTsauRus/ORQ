"""QA-916 · 실험 비교 핵심 지표 10개 — 08 대시보드와 bench/obs/key_metrics.py(실험별 평균 · 상한 기록)가 이 파일 하나를 읽는다.

원칙: 수신 · 저장 워커 **바깥**에서 재는 지표만 쓴다(LB 사이드카 · kafka-exporter · ClickHouse · cAdvisor · Fluent Bit).
그래서 구현이 달라도(Spring · Rust) 같은 식으로 비교된다. oht_ingest_* · oht_store_* · oht_queue_* 는 Spring 만 내므로 넣지 않는다.

지표 하나 = "지금 값" PromQL 하나(라벨 없는 숫자 하나, {H} 자리에 host 조건).
- kind='gauge': 실험 구간의 평균 · 상한(최대)을 남긴다. 구간 값 = avg_over_time / max_over_time((식)[구간:STEP]).
- kind='total': 구간 합계 하나를 남긴다(유실처럼 "몇 건"이 의미 있는 것). 식 안의 [$__range] 를 구간 길이로 바꾼다.
- better: 비교표에서 어느 쪽이 좋은지(up = 클수록 좋음, down = 작을수록 좋음).
"""
from __future__ import annotations

from dataclasses import dataclass

from signals import hsub

STEP = '15s'                       # 실험 간 비교에 사용하는 고정 평가 간격 (bench/obs/key_metrics.py와 동일)
APP_SERVICES = 'ingest.*|store.*|backend.*'   # 수신 · 저장 컨테이너(compose 서비스). Spring · Rust 모두 같은 서비스 이름을 쓴다
JOIN = '* on (host, id) group_left (compose_service) oht_container_info{H,compose_service=~"' + APP_SERVICES + '"}'

STORED = 'sum(rate(ClickHouseProfileEvents_InsertedRows{H}[1m]))'
APP_CPU = f'sum(rate(container_cpu_usage_seconds_total{{H}}[1m]) {JOIN})'


@dataclass(frozen=True)
class KeyMetric:
    n: int
    id: str
    group: str                # 발표 묶음: 빠른가 · 버티는가 · 싼가 · 맞는가
    part: str                 # 파이프라인 구간
    title: str
    unit_text: str            # 표에 쓰는 단위
    grafana_unit: str
    expr: str
    better: str               # up · down
    what: str
    note: str = ''
    kind: str = 'gauge'       # gauge · total
    decimals: int = 0

    def q(self, host: str) -> str:
        return hsub(self.expr, host)

    def trend(self, host: str) -> str:
        """추세 그래프용. 대시보드 규칙대로 rate 창을 $__rate_interval 로 바꾼다(수집 주기 15초면 1m 과 같다)."""
        return self.q(host).replace('[1m]', '[$__rate_interval]')

    def over(self, fn: str, host: str, rng: str) -> str:
        """구간 집계(avg · max)를 instant 질의 하나로. rng 는 '$__range' 또는 '3600s'."""
        return f'{fn}_over_time(({self.q(host)})[{rng}:{STEP}])'

    def total(self, host: str, rng: str) -> str:
        return self.q(host).replace('$__range', rng)


GROUPS = ('빠른가', '버티는가', '싼가', '맞는가')

KEY_METRICS: list[KeyMetric] = [
    KeyMetric(1, 'stored', '빠른가', '저장(DB)', '저장 처리량', '행/초', 'short', STORED, 'up',
              'ClickHouse 에 실제로 들어간 행/초. 실험의 대표 숫자.',
              'ClickHouse 시스템 로그 테이블 INSERT 도 포함돼 실제보다 약간 크다(유휴 때 0 이 아님). 발표 최종값은 count() ÷ 실행 시간으로 확인한다.'),
    KeyMetric(2, 'kafka_in', '빠른가', '수신(Kafka)', '수신 처리량', '건/초', 'short',
              'sum(rate(kafka_topic_partition_current_offset{H,topic="oht.logs.v1"}[1m]))', 'up',
              'Kafka 에 기록된 건/초(ingest 가 받아 발행한 양). 1번과 따로 봐야 병목이 ingest 인지 store 인지 갈린다.',
              '재전송 중복을 포함한 물리 건수다.'),
    KeyMetric(3, 'ingest_p95', '빠른가', '수신(LB)', '수집 응답 p95', '초', 's',
              'histogram_quantile(0.95, sum by (le) (rate(oht_lb_http_request_seconds_bucket{H,route="ingest"}[1m])))', 'down',
              'LB 에서 잰 수집 요청 처리 시간의 95백분위. 에이전트가 실제로 기다리는 시간.', decimals=3),
    KeyMetric(4, 'reject_pct', '버티는가', '수신(LB)', '수집 거절 · 오류율', '%', 'percent',
              '(sum(rate(oht_lb_http_requests_total{H,route="ingest",status=~"429|5.."}[1m])) or vector(0))'
              ' / clamp_min(sum(rate(oht_lb_http_requests_total{H,route="ingest"}[1m])), 1e-9) * 100', 'down',
              '수집 요청 중 429 · 5xx(503 바쁨 거절 포함) 비율. 처리량을 거절로 얻은 게 아닌지 본다.',
              '거절된 묶음은 Fluent Bit 이 재시도하므로 곧 유실은 아니다(유실은 10번).', decimals=2),
    KeyMetric(5, 'agent_retry_pct', '버티는가', '수집(Fluent Bit)', '재시도 중인 장비 비율', '%', 'percent',
              '(count(increase(fluentbit_output_retries_total{H}[1m]) > 0) or vector(0))'
              ' / clamp_min(count(fluentbit_output_retries_total{H}), 1) * 100', 'down',
              '최근 1분 안에 재시도한 장비(출력) 비율. 서버가 못 받은 부담이 장비 쪽에 얼마나 남는지.', decimals=1),
    KeyMetric(6, 'kafka_lag', '버티는가', '큐(Kafka)', 'Kafka 밀림 (lag)', '건', 'short',
              'sum(kafka_consumergroup_lag_sum{H,consumergroup="oht-store-v1",topic="oht.logs.v1"})', 'down',
              'store 소비자 그룹이 아직 처리하지 않은 건수. 0 근처에 머물러야 store 가 수신 속도를 따라간다.',
              'Spring · Rust store 모두 그룹 oht-store-v1 을 쓴다.'),
    KeyMetric(7, 'app_cpu', '싼가', '자원(cAdvisor)', '앱 CPU (ingest + store)', '코어', 'short', APP_CPU, 'down',
              'ingest · store 컨테이너 CPU 합(1.0 = 코어 하나).',
              '자원 수집(cAdvisor · container-info)이 켜진 PC 에서만 나온다. 꺼져 있으면 7 · 8 · 9번이 비어 있다.', decimals=2),
    KeyMetric(8, 'app_mem', '싼가', '자원(cAdvisor)', '앱 메모리 (ingest + store)', 'MiB', 'bytes',
              f'sum(container_memory_working_set_bytes{{H}} {JOIN})', 'down',
              'ingest · store 컨테이너 작업 메모리 합(캐시 제외). JVM 힙 예약까지 포함한 실제 점유.'),
    KeyMetric(9, 'rows_per_core', '싼가', '종합', '코어당 처리량', '행/초/코어', 'short',
              f'{STORED} / clamp_min({APP_CPU}, 0.01)', 'up',
              '1번 ÷ 7번. 하드웨어 차이를 걷어낸 효율. 구현 비교에서 가장 잘 보이는 숫자.',
              '7번과 같이 자원 수집이 필요하다.'),
    KeyMetric(10, 'lost', '맞는가', '수집(Fluent Bit)', '유실 확정 (레코드)', '건', 'short',
              'sum(increase(fluentbit_output_dropped_records_total{H}[$__range]))', 'down',
              '실험 구간에 Fluent Bit 이 버린 레코드 합계(재시도 포기 포함). 0 이어야 1~9번을 인정한다.',
              '중복 · 줄 단위 일치는 Prometheus 로 알 수 없다. 최종 판정은 QA-915 verify.', kind='total'),
]

BY_ID = {m.id: m for m in KEY_METRICS}
