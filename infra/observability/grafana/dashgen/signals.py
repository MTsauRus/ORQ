"""OPS-806 · 위험 신호와 구간 정의 — 대시보드 · 문서 표 · (2단계) 경보 규칙이 모두 이 파일 하나를 읽는다.

신호(Signal) 하나 = "지금 값" PromQL 하나 + 주의/위험 기준 + 사람이 읽을 설명 네 줄.
- 값은 라벨 없는 숫자 하나로 집계한다(sum · max · count). 장비가 많은 신호는 "문제 대상 수"를 값으로 쓴다.
- 상태 = 0 정상 · 1 주의 · 2 위험. 방향 up 은 클수록 나쁨, down 은 작을수록 나쁨.
- 판정은 고정 창(유실 계열 10분, 그 밖 2~5분). 그래서 복구되면 창이 지난 뒤 초록으로 돌아온다. 이력은 대시보드 시간 범위로 따로 본다.
- {H} 자리에 host 선택 조건이 들어간다(대시보드: host=~"$host", 규칙 검사: host=~".*").
- 임계값 근거가 설계 상한이 아니라 추정이면 initial=True 로 표시하고 문서 · 패널에 "초기값"이라고 쓴다.
"""
from __future__ import annotations

from dataclasses import dataclass, field

H_DASH = 'host=~"$host"'
H_ANY = 'host=~".*"'


def hsub(expr: str, host: str = H_DASH) -> str:
    """선택자 안의 host 자리표시자를 바꾼다. 쓰는 모양: metric{H} · metric{H,job="x"} · metric{{H},job="x"}(f-string 이스케이프)."""
    expr = expr.replace('{{H},', '{H,')
    expr = expr.replace('{H}', '{' + host + '}')
    return expr.replace('{H,', '{' + host + ',')


@dataclass(frozen=True)
class Signal:
    id: str
    stage: str
    title: str
    expr: str                 # 지금 값(라벨 없음). {H} 치환
    unit: str                 # Grafana unit id
    warn: float | None
    crit: float | None
    direction: str = 'up'     # up: 클수록 나쁨, down: 작을수록 나쁨
    strict: bool = False      # True 면 '>'(또는 '<'), False 면 '>='(또는 '<=')
    kind: str = '위험'         # 유실 확정 · 검증 이상 · 처리 차단 · 포화 · 지연 · 오류 · 정지 · 관측
    basis: str = ''
    initial: bool = False
    what: str = ''
    normal: str = ''
    risk: str = ''
    action: str = ''

    def q(self, host: str = H_DASH) -> str:
        return hsub(self.expr, host)

    def _cmp(self, threshold: float) -> str:
        if self.direction == 'up':
            op = '>' if self.strict else '>='
        else:
            op = '<' if self.strict else '<='
        return f'{op} bool {_num(threshold)}'

    def state(self, host: str = H_DASH) -> str:
        """0 정상 · 1 주의 · 2 위험. 값이 없으면(대상 없음 · NaN) 빈 결과."""
        v = f'({self.q(host)})'
        if self.warn is not None and self.crit is not None:
            return f'clamp_max(({v} {self._cmp(self.warn)}) + ({v} {self._cmp(self.crit)}), 2)'
        if self.crit is not None:
            return f'(({v} {self._cmp(self.crit)}) * 2)'
        return f'({v} {self._cmp(self.warn)})'

    def rule_text(self) -> str:
        sym = {('up', False): '≥', ('up', True): '>', ('down', False): '≤', ('down', True): '<'}[(self.direction, self.strict)]
        parts = []
        if self.warn is not None:
            parts.append(f'주의 {sym}{_num(self.warn)}')
        if self.crit is not None:
            parts.append(f'위험 {sym}{_num(self.crit)}')
        return ' / '.join(parts) + (' (초기값)' if self.initial else '')

    def description(self) -> str:
        lines = [f'**무엇**: {self.what}', f'**정상**: {self.normal}', f'**주의·위험**: {self.rule_text()} — {self.risk}',
                 f'**먼저 볼 곳**: {self.action}']
        if self.basis:
            lines.append(f'**근거**: {self.basis}')
        return '\n\n'.join(lines)


def _num(x: float) -> str:
    return str(int(x)) if float(x).is_integer() else repr(float(x))


@dataclass(frozen=True)
class Stage:
    id: str
    title: str
    coverage: str             # 기대 대상 up 선택자({H} 포함). 대상이 0이면 이 구간은 "미배치"
    board: str                # 눌렀을 때 가는 대시보드 uid
    signals: list = field(default_factory=list)

    def cov(self, host: str = H_DASH) -> str:
        return hsub(self.coverage, host)

    def coverage_state(self, host: str = H_DASH) -> str:
        """0 전부 수집 · 1 일부 실패 · 2 전부 실패."""
        c = self.cov(host)
        return f'((count({c}) - sum({c}) > bool 0) + (sum({c}) == bool 0))'

    def status(self, host: str = H_DASH) -> str:
        """구간 신호등: 신호 상태와 관측 범위 상태 중 최악. 대상이 하나도 없으면 빈 결과(미배치)."""
        parts = [f'label_replace({s.state(host)}, "sig", "{s.id}", "", "")' for s in self.signals]
        parts.append(f'label_replace({self.coverage_state(host)}, "sig", "coverage", "", "")')
        inner = ' or '.join(parts)
        # 대상이 없으면 -1(미배치). 빈 결과로 두면 Grafana 가 칸 색을 기본값(초록)으로 칠한다(2026-10-28 화면 확인).
        return f'(max({inner}) and on() (count({self.cov(host)}) > 0)) or on() vector(-1)'


# ── 자주 쓰는 조각 ──────────────────────────────────────────────────────────────────────────
LAG = ('(sum(kafka_consumergroup_lag_sum{{H},consumergroup="oht-store-v1",topic="oht.logs.v1"})'
       ' or max(oht_queue_lag{H} == oht_queue_lag{H}))')
# SRV-218: store INSERT 자리 사용률(%). boards.store_insert_util 과 같은 식(신호는 고정 1m 창).
STORE_INSERT_UTIL = ('((max(oht_store_writers_busy{H,role=~"store|all"}) / max(oht_store_insert_capacity{H,role=~"store|all"}) * 100)'
                     ' or (sum(rate(oht_store_insert_seconds_sum{H,role=~"store|all"}[1m]))'
                     ' / (sum(oht_pipeline_workers{H,role=~"store|all"}) or count(kafka_consumer_poll_idle_ratio_avg{H,role=~"store|all"})) * 100))')
# 2026-11-11: 조회 = api 서버의 /api/v1/* 전부(프론트 장비 목록 · 요약 · 실시간 스냅샷 포함). 수집 POST /api/v1/logs 와
# 오래 열린 스트림(SSE)은 뺀다. 예전에는 /api/v1/logs/* 만 세어 화면 사용이 거의 안 잡혔다.
API_URI = 'uri=~"/api/v1/.+",uri!="/api/v1/logs",uri!~"/api/v1/(logs|live)/stream"'
API_RATE = ('(sum(rate(http_server_requests_seconds_count{{H},' + API_URI + '{S}}[5m]))'
            ' + (sum(rate(http_server_requests_seconds_count{{H},uri="/api/v1/logs",method="GET"{S}}[5m])) or vector(0)))')


def api_rate(status: str = '') -> str:
    s = f',status=~"{status}"' if status else ''
    return API_RATE.replace('{S}', s)


def zero_if_absent(expr: str) -> str:
    return f'({expr}) or vector(0)'


SIGNALS: list[Signal] = [
    # ── 발생기 ──
    # 2026-11-11: 실험이 끝나 실행기를 내리면 oht_sim_up 이 0 이 되어 늘 위험이 떴다. 이제 "마지막 실행 상태가
    # running 이었는데 응답이 끊긴" 발생기만 센다(실행 중 죽음). 발생기 2대 중 1대만 죽어도 잡히게 host 별로 센다.
    Signal('gen.down', 'gen', '실행 중 응답 끊김(대수)',
           zero_if_absent('count((max by (host) (oht_sim_up{H}) == 0)'
                          ' and on(host) (max by (host) (last_over_time(oht_sim_running{H}[10m])) == 1))'),
           'none', None, 1, kind='정지',
           basis='실험이 끝나 실행기를 내린 것은 정상이다. 마지막 상태가 실행 중이었는데 응답이 끊긴 경우만 본다(10분 창).',
           what='마지막 실행 상태가 running 인데 실행기(QA-911 runner)가 응답하지 않는 발생 노트북 수.', normal='0',
           risk='실행 도중 발생기가 죽었다. 발생량을 알 수 없고 발생 대비 읽기 비율도 계산되지 않는다.',
           action='발생 노트북의 simulator 컨테이너와 runner-exporter 로그.'),
    # ── Fluent Bit ──
    Signal('agent.lost', 'agent', 'Fluent Bit 재시도 포기(대수)',
           zero_if_absent('count(increase(fluentbit_output_retries_failed_total{H}[10m]) > 0)'), 'none', None, 1,
           kind='유실 확정', basis='Retry_Limit no_limits 라 원래 0이어야 한다. 0 초과면 그 묶음은 보내지 못하고 버렸다.',
           what='최근 10분 안에 재시도를 포기한 Fluent Bit 수.', normal='0',
           risk='1대라도 유실이다(시험 결과 무효 후보).', action='02 수집의 장비별 표 → 해당 장비 컨테이너 로그·버퍼 경로.'),
    Signal('agent.dropped', 'agent', 'Fluent Bit 폐기(대수)',
           zero_if_absent('count(increase(fluentbit_output_dropped_records_total{H}[10m]) > 0)'), 'none', None, 1,
           kind='유실 확정', basis='400·413·415 응답 묶음은 재시도 없이 버린다(agent/fluent-bit/fluent-bit.conf). 버퍼 한도 초과 폐기도 여기.',
           what='최근 10분 안에 레코드를 버린 Fluent Bit 수.', normal='0',
           risk='1대라도 유실이다.', action='03의 ingest 4xx 거절·LB 4xx와 같은 시각인지 → 원문 형식·크기 문제.'),
    # 2026-11-11: 순간값 1대로 바로 위험이 떠 과장됐다. 2분 내내 멈춘 입력의 비율로 바꾸고 1대면 주의, 5% 넘으면 위험.
    Signal('agent.paused', 'agent', 'Fluent Bit 입력 정지 지속(2분) 비율',
           '(' + zero_if_absent('count(max by (host, device) (min_over_time(fluentbit_input_ingestion_paused{H}[2m])) == 1)') +
           ') / clamp_min(count(max by (host, device) (fluentbit_input_ingestion_paused{H})), 1) * 100', 'percent', 0, 5,
           strict=True, kind='정지', initial=True,
           basis='버퍼 청크 상한에 순간 닿아 잠깐 멈추는 것은 흔하고 곧 풀린다. 2분 내내 멈춘 것만 센다.',
           what='최근 2분 내내 파일 읽기를 멈춘 Fluent Bit 입력의 비율.', normal='0%',
           risk='읽기가 멈추면 장비 쪽 파일에 줄이 쌓인다. 오래가면 회전·삭제로 유실된다.',
           action='02의 버퍼 사용·재시도. 서버가 못 받아 버퍼가 찬 것인지 확인.'),
    # 2026-11-11: agent.mempressure(Mem_Buf_Limit 초과 → 디스크로 넘김) 신호를 뺐다. 유실이 아니고 이름이 컨테이너 OOM 으로
    # 읽혔다. 그 뒤 위험(디스크 버퍼 차오름 · 입력 정지 · 폐기)은 agent.buffer · agent.paused · agent.dropped 가 잡는다.
    # 2026-11-11: >0% → ≥20%. 출력 수천 개 중 1개가 한 번 재시도해도 주의가 5분 남았다.
    Signal('agent.retrying', 'agent', 'Fluent Bit 재시도 중 비율',
           '(' + zero_if_absent('count(increase(fluentbit_output_retries_total{H}[5m]) > 0)') +
           ') / clamp_min(count(fluentbit_output_retries_total{H}), 1) * 100', 'percent', 20, None,
           kind='오류', initial=True,
           basis='일시 재시도는 정상 동작이고 유실이 아니다. 5분 창이라 짧은 몰림도 5분간 남으므로, 출력의 20% 이상일 때만 주의까지 띄운다.',
           what='최근 5분 안에 한 번이라도 재시도한 출력(장비)의 비율.', normal='0%',
           risk='최근에 서버(LB·ingest)가 응답을 못 준 적이 있다. 지금도 그런지는 아래 "재시도 지속"으로 본다.',
           action='03의 LB 상태코드, ingest 바쁨 거절.'),
    Signal('agent.retrysustained', 'agent', 'Fluent Bit 재시도 지속(3분)',
           'min_over_time(((' + zero_if_absent('count(increase(fluentbit_output_retries_total{H}[1m]) > 0)') +
           ') / clamp_min(count(fluentbit_output_retries_total{H}), 1) * 100)[3m:30s])', 'percent', None, 10, strict=True,
           kind='오류', initial=True,
           basis='장비의 10% 이상이 3분 내내 재시도하면 일시적 몰림이 아니라 경로 · 서버 문제로 본다.',
           what='최근 3분 내내 매분 재시도한 출력(장비)의 비율 중 가장 낮은 값.', normal='0%',
           risk='보내는 쪽에 로그가 쌓이는 중. 재시도 대기(지수 백오프) 때문에 복구 뒤에도 늦게 따라잡는다.',
           action='03의 요청 1건 소요 시간(앞단 · ingest)과 상태코드.'),
    Signal('agent.buffer', 'agent', 'Fluent Bit 디스크 버퍼 사용(최대)',
           'max(100 - fluentbit_output_chunk_available_capacity_percent{H})', 'percent', 50, 80,
           kind='포화', basis='storage.total_limit_size 1G 를 넘으면 오래된 묶음부터 폐기한다(agent/README.md).',
           what='장비별 디스크 버퍼(최대 1G) 사용률 중 최대값. 전송이 한 번도 없으면 값이 없다.', normal='0~수%',
           risk='80% 넘으면 곧 폐기가 시작된다.', action='02의 장비별 표 → 그 장비가 보내는 서버 경로.'),
    # 2026-11-11: 시작 직후 5분 창에 생성만 있고 읽기가 덜 따라와 위험이 떴다(QA-916 실험 기록). 발생이 5분 내내 이어진
    # 발생 노트북만 계산한다. 또 host 별로 나눠 최솟값을 본다 — 발생기 2대 중 1대의 Fluent Bit 지표가 안 들어오면
    # 합계 비율이 절반으로 떨어져 위험이 뜨던 것을 없앤다(그 경우는 관측 범위가 잡는다).
    Signal('agent.readratio', 'agent', '발생 대비 읽기 비율(최저 노트북)',
           'min((sum by (host) (rate(fluentbit_input_records_total{H,name=~"tail.*"}[5m]))'
           ' / sum by (host) (rate(oht_sim_lines_total{H}[5m])) * 100)'
           ' and on(host) (max by (host) (min_over_time(oht_sim_running{H}[5m])) == 1))',
           'percent', 95, 80, direction='down', kind='지연', initial=True,
           basis='발생이 5분 내내 이어진 노트북만 계산한다(시작 직후 5분은 창이 덜 차 낮게 나온다). 100% 넘으면 밀린 파일을 따라잡는 중(정상).',
           what='발생 노트북별로, 발생기가 만든 줄 대비 같은 노트북 Fluent Bit 가 읽은 줄의 비율(최근 5분) 중 가장 낮은 값.', normal='약 100%',
           risk='낮으면 파일 감시(stat 폴링)가 못 따라가는 중. 장비가 많을 때 CPU 포화 신호.',
           action='06의 발생 노트북 CPU·Fluent Bit 컨테이너 CPU.'),
    # ── LB ──
    # 2026-11-11: 건수 → 비율. 대수가 많으면 몇 건은 흔해 위험이 과장됐다. 서버 한 대가 죽으면 약 50% 라 위험으로 잡힌다.
    Signal('lb.unreachable', 'lb', 'LB 502·504 비율(2분)',
           '(' + zero_if_absent('sum(increase(oht_lb_http_requests_total{H,route="ingest",status=~"502|504"}[2m]))') + ') / clamp_min('
           + 'sum(increase(oht_lb_http_requests_total{H,route="ingest"}[2m])), 1) * 100', 'percent', 1, 5,
           kind='오류', initial=True, basis='502·504 = LB 가 ingest 에 못 닿음(ingest 지표에는 안 잡힌다). 에이전트가 재시도해 유실은 아니라 비율로 본다.',
           what='최근 2분 LB 수집 요청 중 502·504 로 끝난 비율.', normal='0%',
           risk='ingest 가 죽었거나 과부하로 응답을 못 준다. 에이전트는 재시도하므로 아직 유실은 아니다.',
           action='03의 서버별 거절 · 오류 응답 · 서버별 배정 상태.'),
    # 2026-11-11: 400 을 뺐다. 400 은 대부분 408 뒤 조각(ingest 에 안 감)이라 위험이 과장됐다(11-11 12시간: LB 400 1,639 · Fluent Bit 폐기 0).
    # 진짜 형식 오류 400 이면 Fluent Bit 이 그 묶음을 버리므로 agent.dropped(02)가 위험으로 잡는다.
    Signal('lb.4xx', 'lb', 'LB 수집 413·415 응답(10분)',
           zero_if_absent('sum(increase(oht_lb_http_requests_total{H,route="ingest",status=~"413|415"}[10m]))'), 'none', None, 1,
           kind='오류', basis='413(본문 8 MiB 초과) · 415(지원 안 하는 인코딩)는 에이전트가 재시도 없이 버린다. LB 자체 413 은 ingest 지표에 안 남아 여기서만 보인다. '
                             '400 은 408 뒤 조각이 대부분이라 뺐고, 진짜 400 폐기는 02 「Fluent Bit 폐기」가 잡는다. '
                             '발생기 켜기의 연결 확인(빈 요청)은 route=probe 로 빠져 세지 않는다.',
           what='최근 10분 수집 경로(POST /api/v1/logs)에서 버려지는 413 · 415 응답 수.', normal='0',
           risk='그 묶음이 버려진다(유실).', action='413 이면 본문 크기(Fluent Bit 묶음 크기), 415 면 인코딩(Content-Encoding) 설정.'),
    # 2026-11-11: 1건 → 비율 1%. 요청 수천 건 중 1건만 끊겨도 주의가 5분 남았다.
    Signal('lb.clientabort', 'lb', 'LB 앞단 포기 408·499 비율(5분)',
           '(' + zero_if_absent('sum(increase(oht_lb_http_requests_total{H,route="ingest",status=~"408|499"}[5m]))') + ') / clamp_min('
           + 'sum(increase(oht_lb_http_requests_total{H,route="ingest"}[5m])), 1) * 100', 'percent', 1, None,
           kind='지연', initial=True, basis='408 = 본문이 제시간에 안 옴, 499 = 보내는 쪽이 응답을 기다리다 끊음. Fluent Bit 이 재시도하므로 유실은 아니다.',
           what='최근 5분 수집 요청 중 G~LB 구간에서 끊긴 비율.', normal='0%',
           risk='앞단이 막혀 같은 묶음이 다시 온다. 서버가 이미 처리했다면 재전송 중복이 된다.',
           action='03의 요청 1건 소요 시간, 동시 연결 수, 서버별 수신 회선.'),
    Signal('lb.clientwait', 'lb', 'LB 앞단 대기 평균(G→LB)',
           'sum(rate(oht_lb_http_client_seconds_sum{H,route="ingest"}[5m])) / sum(rate(oht_lb_http_client_seconds_count{H,route="ingest"}[5m]))',
           's', 1, 5, kind='지연', initial=True, basis='본문은 LB 가 다 받은 뒤 ingest 로 넘기므로(proxy_request_buffering on) 이 시간은 ingest 와 무관하다.',
           what='수집 요청 1건에서 LB 가 본문을 받고 응답을 돌려주는 데 쓴 평균 시간(전체 − LB→ingest).', normal='수십 ms 이하',
           risk='회선이나 보내는 PC가 느리다. ingest 를 늘려도 나아지지 않는다.',
           action='03의 회선 사용량, 06의 발생 노트북 CPU · 네트워크.'),
    Signal('lb.p95', 'lb', 'LB 수집 응답 p95',
           'histogram_quantile(0.95, sum by (le) (rate(oht_lb_http_request_seconds_bucket{H,route="ingest"}[5m])))', 's', 1, 5,
           kind='지연', initial=True, basis='ingest 발행 상한 publish-timeout 20s 보다 충분히 아래에서 경고한다.',
           what='LB 에서 잰 수집 요청 처리 시간의 95백분위(nginx request_time).', normal='수 ms~수십 ms',
           risk='느려지면 에이전트 요청이 쌓이고 재시도가 늘어난다.', action='03의 ingest p95·Kafka producer 대기.'),
    # ── ingest ──
    Signal('ingest.satreq', 'ingest', 'ingest 유입 상한(요청) 사용률',
           'max(oht_ingest_inflight_requests{H} / oht_ingest_inflight_limit_requests{H}) * 100', 'percent', 70, 90,
           kind='포화', basis='SRV-201 동시 요청 상한(oht.ingest.max-concurrent-requests, 넘으면 503 INGEST_BUSY). 인스턴스별 최대값.',
           what='처리 중 요청 수 ÷ 설정 상한(가장 바쁜 ingest).', normal='수십 % 이하',
           risk='90% 넘으면 곧 503 바쁨 거절이 난다.', action='03의 바쁨 거절·06의 ingest CPU.'),
    Signal('ingest.satbytes', 'ingest', 'ingest 유입 상한(바이트) 사용률',
           'max(oht_ingest_inflight_bytes{H} / oht_ingest_inflight_limit_bytes{H}) * 100', 'percent', 70, 90,
           kind='포화', basis='SRV-201 처리 중 바이트 상한(oht.ingest.max-in-flight-bytes).',
           what='처리 중 해제 후 본문 바이트 ÷ 설정 상한(가장 바쁜 ingest).', normal='수십 % 이하',
           risk='90% 넘으면 곧 503 바쁨 거절이 난다. 힙 압박 신호이기도 하다.', action='03의 GC 멈춤 비율 · 힙 사용률.'),
    Signal('ingest.busy', 'ingest', 'ingest 바쁨 거절 비율',
           'sum(rate(oht_ingest_requests_total{H,result="rejected_busy"}[5m])) / clamp_min(sum(rate(oht_ingest_requests_total{H}[5m])), 1e-9) * 100',
           'percent', 0, None, strict=True, kind='포화', initial=True,
           basis='503 은 에이전트가 재시도하므로 바로 유실은 아니다. 5분 창이라 짧은 몰림도 5분간 남으므로 주의까지만 띄운다.',
           what='최근 5분 수집 요청 중 503 INGEST_BUSY 비율.', normal='0%',
           risk='최근에 ingest 가 요청을 돌려보낸 적이 있다. 지금도 그런지는 아래 "바쁨 거절 지속"으로 본다.',
           action='03의 바쁨 거절 사유 · 유입 상한 사용률.'),
    Signal('ingest.busysustained', 'ingest', 'ingest 바쁨 거절 지속(3분)',
           'min_over_time((sum(rate(oht_ingest_requests_total{H,result="rejected_busy"}[1m])) / clamp_min(sum(rate(oht_ingest_requests_total{H}[1m])), 1e-9) * 100)[3m:30s])',
           'percent', None, 5, strict=True, kind='포화', initial=True,
           basis='요청의 5% 넘게 3분 내내 거절되면 일시적 몰림이 아니라 처리량 한계로 본다.',
           what='최근 3분 동안 매분 구한 503 비율 중 가장 낮은 값.', normal='0%',
           risk='ingest 가 처리량 한계. 재시도가 다시 부하가 되고 보내는 쪽에 로그가 쌓인다.',
           action='03의 GC 멈춤 비율 · 바쁨 거절 사유.'),
    # 2026-11-11: 위험 → 주의. 키트 발생기 켜기의 연결 확인이 일부러 400 을 받아 매번 10분 위험이 떴다.
    # 진짜로 버려진 묶음은 02 agent.dropped(Fluent Bit 폐기)가 위험으로 잡는다.
    Signal('ingest.rej4xx', 'ingest', 'ingest 4xx 거절(요청, 10분)',
           zero_if_absent('sum(increase(oht_ingest_requests_total{H,result=~"rejected_4.."}[10m]))'), 'none', 1, None,
           kind='오류', basis='실제 라벨 rejected_400 · rejected_413 · rejected_415. 값은 요청 수이며 레코드 수가 아니다. '
                             '빈 요청(empty_body)은 버려지는 레코드가 없어 세지 않는다. 유실 확정은 02 「Fluent Bit 폐기」로 본다.',
           what='최근 10분 ingest 가 4xx 로 거절한 요청 수.', normal='0',
           risk='에이전트가 그 묶음을 버릴 수 있다(02 Fluent Bit 폐기가 0 이면 유실 아님 — 발생기 켜기의 연결 확인 400 등).', action='03의 수집 요청 결과.'),
    # 2026-11-11: 1건 → 비율. 늘 위험이 떴다. 503 으로 돌려보내 Fluent Bit 이 재시도하므로 유실은 아니다.
    Signal('ingest.kafka', 'ingest', 'ingest Kafka 발행 실패 비율(5분)',
           '(' + zero_if_absent('sum(increase(oht_ingest_requests_total{H,result="kafka_unavailable"}[5m]))') + ') / clamp_min('
           + 'sum(increase(oht_ingest_requests_total{H}[5m])), 1) * 100', 'percent', 1, 10,
           kind='오류', initial=True, basis='Kafka 발행이 제한 시간 안에 안 끝나면 503 으로 돌려보내고 Fluent Bit 이 다시 보낸다. 비율이 높으면 그만큼 밀린다.',
           what='최근 5분 수집 요청 중 Kafka 에 발행하지 못해 503 으로 돌려보낸 비율.', normal='0%',
           risk='Kafka 장애 · 과부하. 에이전트는 재시도하지만 재시도만큼 처리량이 줄고 밀린다.', action='04의 Kafka 상태 · 서버별 Kafka 기록.'),
    Signal('ingest.invalid', 'ingest', 'INVALID 레코드 비율',
           'sum(rate(oht_ingest_records_total{H,parse_status="INVALID"}[5m])) / clamp_min(sum(rate(oht_ingest_records_total{H}[5m])), 1e-9) * 100',
           'percent', 0, 1, strict=True, kind='오류', initial=True,
           what='수락한 레코드 중 원문 형식이 잘못된 비율(최근 5분). 분모 = 수락 레코드.', normal='0%',
           risk='발생기·원문 형식 문제. 저장은 되지만 검색 품질이 떨어진다.', action='04의 격리 사유.'),
    Signal('ingest.p95', 'ingest', 'ingest 수집 응답 p95',
           'histogram_quantile(0.95, sum by (le) (rate(http_server_requests_seconds_bucket{H,uri="/api/v1/logs",method="POST",status="200"}[5m])))',
           's', 1, 5, kind='지연', initial=True, basis='200 은 Kafka ACK 뒤에만 나간다. publish-timeout 20s. 바로 돌려보낸 503 이 섞이면 낮게 나와 200 만 본다.',
           what='ingest 가 수락(200)한 요청 하나를 처리하는 시간의 95백분위(Kafka ACK 포함).', normal='수십 ms 이하',
           risk='GC 멈춤, Kafka 발행 대기, 해석 CPU 포화.', action='03의 GC 멈춤 비율 · 발행 대기 · 지연.'),
    Signal('ingest.restart', 'ingest', 'ingest 재시작(10분)',
           zero_if_absent('sum(resets(process_uptime_seconds{H,job="oht-backend",role=~"ingest|all"}[10m]))'), 'none', 1, None, kind='정지',
           basis='JVM 가동 시간이 줄면 재시작이다(OOM · 강제 종료 · 재배포).',
           what='최근 10분 ingest 역할 backend 가 다시 시작한 횟수.', normal='0',
           risk='재시작 동안 이 역할의 처리가 멈춘다. 반복되면 메모리 부족(OOM)을 의심한다.',
           action='06 의 힙 · 컨테이너 메모리 / 한도 · 컨테이너 로그.'),
    Signal('ingest.errlog', 'ingest', 'ingest 오류 로그(10분)',
           zero_if_absent('sum(increase(logback_events_total{H,job="oht-backend",level="error",role=~"ingest|all"}[10m]))'), 'none', 1, None,
           kind='오류', basis='backend 가 ERROR 로그를 남겼다. 내용은 대시보드에 없고 컨테이너 로그에 있다.',
           what='최근 10분 ingest 역할 backend 의 ERROR 로그 수.', normal='0',
           risk='지표로 잡히지 않은 실패일 수 있다.', action='해당 컨테이너 로그(docker compose logs).'),
    # ── Kafka ──
    Signal('kafka.oldest', 'kafka', '가장 오래된 미처리 나이',
           'max(oht_queue_oldest_unprocessed_seconds{H} == oht_queue_oldest_unprocessed_seconds{H})', 's', 60, 300,
           kind='지연', initial=True,
           basis='정상은 poll 1초 + 배치 수 초. 주의선은 store 재배정(약 45초, ARCHITECTURE §10)보다 위, 위험선은 30분 복구 예산(§9)의 1/6.'
                 ' store 시각 − producer 타임스탬프라 노트북 시계가 어긋나면 그만큼 틀린다.',
           what='아직 저장하지 않은 레코드 중 가장 오래된 것의 나이.', normal='수 초',
           risk='저장이 유입을 못 따라가는 중. 길어지면 Kafka 보존 기간에 닿는다.', action='04의 store 적재 실패·INSERT 시간.'),
    # 2026-11-11: 50건/초 → 1,000건/초. 유입이 많으면 50건/초는 출렁임 수준이라 주의가 자주 떴다.
    Signal('kafka.laggrowth', 'kafka', 'Kafka 밀림 증가 속도',
           'max(deriv(oht_queue_lag{H}[10m]))', 'none', 1000, None, kind='지연', initial=True,
           basis='10분 기울기(건/초). 잠깐의 출렁임은 정상이라 주의만 둔다. 1,000건/초 = 1분에 6만 건씩 쌓이는 속도.',
           what='밀린 레코드 수가 1초에 몇 건씩 늘어나는지(최근 10분 추세).', normal='0 근처',
           risk='계속 양수면 저장 처리량 < 유입.', action='04의 기록 vs 적재 속도.'),
    Signal('kafka.draineta', 'kafka', '밀림 해소 예상 시간',
           '((' + LAG + ') / (-max(deriv(oht_queue_lag{H}[5m])) > 0)) and on() (' + LAG + ' > 1000000)', 's', 600, 1800,
           kind='지연', initial=True,
           basis='밀림 ÷ 최근 5분 동안 줄어든 속도. 줄어들고 있고 밀림이 100만 건을 넘을 때만 값이 있다(밀림이 작으면 속도가 0 에 가까워 값이 튄다). 늘고 있으면 밀림 증가 속도 신호가 맡는다.',
           what='지금 속도로 밀린 레코드를 다 저장하는 데 걸릴 시간.', normal='0 또는 수십 초',
           risk='실험이 끝난 뒤에도 그만큼 저장이 늦는다. 길어지면 Kafka 보존 기간 예산을 쓴다.',
           action='04의 INSERT 자리 사용률 · 배치 크기.'),
    Signal('kafka.isr', 'kafka', 'Kafka 쓰기 거부·리더 없음 파티션',
           'max(oht_queue_partitions_under_min_isr{H}) + max(oht_queue_partitions_offline{H})', 'none', None, 1,
           kind='오류', what='min ISR 미달(쓰기 거부) + 리더 없는 파티션 수.', normal='0',
           risk='그 파티션으로 가는 발행이 실패한다.', action='Kafka 브로커 컨테이너 상태.'),
    Signal('kafka.underrep', 'kafka', 'Kafka 복제 지연 파티션',
           'max(oht_queue_partitions_under_replicated{H})', 'none', 1, None, kind='오류',
           what='ISR 이 복제 수보다 적은 파티션 수(복제 1 구성에서는 항상 0).', normal='0',
           risk='브로커 하나가 뒤처지는 중.', action='Kafka 브로커 디스크·네트워크.'),
    Signal('kafka.noconsumer', 'kafka', 'store 소비자 수',
           '(max(kafka_consumergroup_members{H,consumergroup="oht-store-v1"}) or max(oht_queue_consumers{H}))', 'none', None, 0,
           direction='down', kind='정지', what='store 소비 그룹(oht-store-v1)에 붙은 소비자 수.', normal='store 인스턴스 × concurrency',
           risk='0이면 아무도 저장하지 않는다.', action='store 컨테이너 상태·로그.'),
    Signal('kafka.retention', 'kafka', 'Kafka 보존 삭제(10분)',
           zero_if_absent('max(increase(oht_queue_retention_lost_total{H}[10m]))'), 'none', None, 1, kind='유실 확정',
           basis='저장 전에 보존 기간이 지나 지워진 레코드. store 가 여러 개면 같은 값을 반복 관측하므로 max.',
           what='최근 10분 저장되기 전에 Kafka 보존으로 지워진 레코드 수.', normal='0',
           risk='유실이다.', action='보존 기간 설정·밀림 원인.'),
    # ── store ──
    Signal('store.saturated', 'store', 'store INSERT 자리 포화(3분)',
           'min_over_time((' + STORE_INSERT_UTIL + ')[3m:30s]) and on() (' + LAG + ' > 1000)', 'percent', 90, 97, kind='포화', initial=True,
           basis='INSERT 자리(사용 중 writer ÷ writer 수)가 3분 내내 90% 이상 차 있고 밀림이 1,000건을 넘는다. '
                 'SRV-218에서 바꿈: 이전 정의(poll 대기 비율의 반대 = 소비자 점유)는 commit 왕복 대기까지 바쁨으로 세어 네트워크가 막혀도 100% 가 됐다.',
           what='DB 에 넣는 자리(동시 INSERT)가 차 있는 비율(3분 최소).', normal='밀림이 없거나 수십 % 이하',
           risk='INSERT 가 쉬지 않고 돌아도 유입을 못 따라간다. 밀림과 저장 지연이 계속 커진다.',
           action='04의 INSERT 시간 store vs ClickHouse · 배치 크기 · 05 parts · D 코어. writer(동시 INSERT) 수를 올릴 후보.'),
    Signal('store.failed', 'store', '적재 실패 배치(5분)',
           zero_if_absent('sum(increase(oht_pipeline_batches_total{H,result="store_failed"}[5m]))'), 'none', 1, 5,
           kind='오류', initial=True, basis='실패한 배치는 commit 하지 않아 다시 처리된다(바로 유실 아님).',
           what='최근 5분 ClickHouse INSERT 가 실패한 배치 수.', normal='0',
           risk='반복되면 밀림이 커진다.', action='05의 ClickHouse 실패 INSERT·04의 INSERT 시간.'),
    Signal('store.blocked', 'store', '처리 차단(격리 실패, 10분)',
           zero_if_absent('sum(increase(oht_pipeline_batches_total{H,result="quarantine_failed"}[10m]))'), 'none', None, 1,
           kind='처리 차단', basis='격리 토픽 발행이 실패하면 commit 을 막고 다시 시도한다(즉시 유실 아님).',
           what='최근 10분 결함 레코드를 격리 토픽에 보내지 못한 배치 수.', normal='0',
           risk='그 파티션의 저장이 멈춘다.', action='격리 토픽·Kafka 상태.'),
    Signal('store.quarantined', 'store', '격리 발생(10분)',
           zero_if_absent('sum(increase(oht_pipeline_quarantined_total{H}[10m]))'), 'none', 1, None, kind='오류',
           what='최근 10분 결함으로 격리된 레코드 수.', normal='0',
           risk='데이터 결함(봉투 손상 등). 저장되지 않고 격리 토픽에 남는다.', action='04의 격리 사유별 그래프.'),
    Signal('store.unresolved', 'store', '미해결 격리',
           'max(oht_queue_quarantine_unresolved{H} == oht_queue_quarantine_unresolved{H})', 'none', 1, None, kind='오류',
           what='격리됐지만 아직 재투입하지 않은 레코드 수(상한 추정).', normal='0',
           risk='재투입 전까지 저장소에 없다. 격리 토픽 보존 30일.', action='재투입 실행기(quarantine-replay).'),
    Signal('store.verify', 'store', '저장 검증 이상 — 행 수 불일치(10분)',
           zero_if_absent('sum(increase(oht_store_insert_written_rows_anomaly_total{H,check="mismatch"}[10m]))'), 'none', None, 1,
           kind='검증 이상', basis='INSERT 성공 응답의 written_rows 가 보낸 행 수와 다르다(SRV-212). 유실 확정은 identity 대조로.',
           what='최근 10분 ClickHouse 가 쓴 행 수가 보낸 행 수와 다른 INSERT 수.', normal='0',
           risk='저장 이상 가능성. QA-915 verify 로 확인한다.', action='store 로그의 queryId·ClickHouse query_log.'),
    Signal('store.verifymissing', 'store', '저장 검증 이상 — 행 수 정보 없음(10분)',
           zero_if_absent('sum(increase(oht_store_insert_written_rows_anomaly_total{H,check="missing"}[10m]))'), 'none', 1, None,
           kind='검증 이상', basis='응답에 통계 헤더가 없어 확인을 못 했다. 유실 증거는 아니다.',
           what='최근 10분 written_rows 를 받지 못한 INSERT 수.', normal='0',
           risk='검증을 못 한 것뿐이다.', action='ClickHouse 버전·응답 헤더 설정.'),
    Signal('store.insertp95', 'store', 'INSERT 소요 p95',
           'histogram_quantile(0.95, sum by (le) (rate(oht_store_insert_seconds_bucket{H}[5m])))', 's', 5, 20,
           kind='지연', initial=True, basis='insert-timeout 30s(caller deadline)보다 아래에서 경고.',
           what='배치 하나를 ClickHouse 에 INSERT 하는 시간(직렬화·전송·응답 포함)의 95백분위.', normal='1초 미만',
           risk='느리면 소비가 밀린다. 20초 넘으면 timeout 이 시작된다.', action='05의 parts·병합·메모리.'),
    Signal('store.restart', 'store', 'store 재시작(10분)',
           zero_if_absent('sum(resets(process_uptime_seconds{H,job="oht-backend",role=~"store|all"}[10m]))'), 'none', 1, None, kind='정지',
           basis='JVM 가동 시간이 줄면 재시작이다(OOM · 강제 종료 · 재배포).',
           what='최근 10분 store 역할 backend 가 다시 시작한 횟수.', normal='0',
           risk='재시작 동안 이 역할의 처리가 멈춘다. 반복되면 메모리 부족(OOM)을 의심한다.',
           action='06 의 힙 · 컨테이너 메모리 / 한도 · 컨테이너 로그.'),
    Signal('store.errlog', 'store', 'store 오류 로그(10분)',
           zero_if_absent('sum(increase(logback_events_total{H,job="oht-backend",level="error",role=~"store|all"}[10m]))'), 'none', 1, None,
           kind='오류', basis='backend 가 ERROR 로그를 남겼다. 내용은 대시보드에 없고 컨테이너 로그에 있다.',
           what='최근 10분 store 역할 backend 의 ERROR 로그 수.', normal='0',
           risk='지표로 잡히지 않은 실패일 수 있다.', action='해당 컨테이너 로그(docker compose logs).'),
    # ── ClickHouse ──
    Signal('db.parts', 'db', '파티션당 최대 parts', 'max(ClickHouseAsyncMetrics_MaxPartCountForPartition{H})', 'none', 300, 600,
           kind='포화', initial=True,
           basis='parts_to_delay_insert 1000 · parts_to_throw_insert 3000(26.3.55.2 에서 확인. dist 구성은 26.10.3.7). 지연이 시작되기 전에 경고.',
           what='한 파티션의 활성 parts 수 중 최대값.', normal='수십',
           risk='작은 INSERT 가 너무 잦거나 병합이 못 따라간다. 1000 넘으면 INSERT 가 지연된다.',
           action='04의 배치 크기·05의 병합 수.'),
    Signal('db.delayed', 'db', 'INSERT 지연(5분)',
           zero_if_absent('sum(increase(ClickHouseProfileEvents_DelayedInserts{H}[5m]))'), 'none', 1, None, kind='포화',
           what='최근 5분 parts 과다로 일부러 늦춘 INSERT 수.', normal='0',
           risk='저장이 느려진다.', action='파티션당 parts.'),
    Signal('db.rejected', 'db', 'INSERT 거부(5분)',
           zero_if_absent('sum(increase(ClickHouseProfileEvents_RejectedInserts{H}[5m]))'), 'none', None, 1, kind='오류',
           what='최근 5분 parts 과다로 거부한 INSERT 수(Too many parts).', normal='0',
           risk='store 배치가 실패한다.', action='파티션당 parts·배치 크기.'),
    Signal('db.failedinsert', 'db', '실패 INSERT(5분)',
           zero_if_absent('sum(increase(ClickHouseProfileEvents_FailedInsertQuery{H}[5m]))'), 'none', None, 1, kind='오류',
           what='최근 5분 실패한 INSERT 쿼리 수.', normal='0',
           risk='store 적재 실패로 이어진다.', action='ClickHouse 로그(stderr)·04 적재 실패.'),
    Signal('db.restart', 'db', 'ClickHouse 재시작(10분)',
           zero_if_absent('sum(resets(ClickHouseAsyncMetrics_Uptime{H}[10m]))'), 'none', 1, None, kind='정지',
           basis='가동 시간이 줄면 재시작이다. 재시작 동안 store INSERT 는 실패하고 재시도한다(바로 유실은 아님).',
           what='최근 10분 ClickHouse 서버가 다시 시작한 횟수.', normal='0',
           risk='그동안 저장이 멈추고 밀림이 쌓인다. 반복되면 메모리 · 디스크 문제를 의심한다.',
           action='05 의 메모리 · 디스크, ClickHouse 컨테이너 로그.'),
    Signal('db.disk', 'db', 'ClickHouse 디스크 여유',
           'min(ClickHouseAsyncMetrics_FilesystemMainPathAvailableBytes{H} / ClickHouseAsyncMetrics_FilesystemMainPathTotalBytes{H}) * 100',
           'percent', 30, 15, direction='down', kind='포화', basis='병합에 임시 공간이 필요하다.',
           what='데이터 경로의 남은 디스크 비율.', normal='30% 이상',
           risk='15% 아래면 병합 실패·INSERT 실패가 난다.', action='보존 기간·발생기 출력 정리.'),
    Signal('db.memory', 'db', 'ClickHouse 메모리 사용률',
           'max(ClickHouseMetrics_MemoryTracking{H} / ((ClickHouseAsyncMetrics_CGroupMemoryTotal{H} > 0) or ClickHouseAsyncMetrics_OSMemoryTotal{H})) * 100',
           'percent', 70, 85,
           kind='포화', initial=True, what='ClickHouse 가 추적하는 메모리 ÷ 컨테이너 메모리 한도(없으면 보이는 전체 메모리).', normal='수십 % 이하',
           risk='메모리 한도 초과로 쿼리·병합이 실패한다.', action='05의 SELECT 부하·병합.'),
    # ── API ──
    # 2026-11-11: 503 을 오류에서 뺐다. api 의 503 은 동시 실행 상한에 걸린 의도적 거절(실시간 스냅샷 · 검색, Retry-After)이고
    # 거의 다 /api/v1/live/snapshot 의 거절이라 늘 위험이었다. 거절은 03 「조회 오류 · 거절」에서 따로 본다.
    # 조회가 드물 때 한두 건으로 비율이 튀지 않게 5분에 3건 이상일 때만 판정한다.
    Signal('api.errors', 'api', '조회 API 오류 비율(503 거절 제외)',
           f'({api_rate("500|502|504")} / clamp_min({api_rate()}, 1e-9) * 100) and on() ({api_rate("500|502|504")} * 300 >= 3)',
           'percent', 1, 5,
           kind='오류', initial=True, what='조회 요청(수집 POST · 실시간 스트림 제외) 중 500 · 502 · 504 비율(최근 5분). 503(동시 실행 상한 거절)은 뺀다.', normal='0%',
           risk='조회 장애.', action='03의 조회 오류 · 거절 · 05의 SELECT 실패.'),
    Signal('api.p95', 'api', '조회 API 응답 p95',
           'histogram_quantile(0.95, sum by (le) (rate(http_server_requests_seconds_bucket{H,' + API_URI + '}[5m])'
           ' or rate(http_server_requests_seconds_bucket{H,uri="/api/v1/logs",method="GET"}[5m])))',
           's', 1, 5, kind='지연', initial=True, basis='조회 max_execution_time 10s.',
           what='조회 요청 처리 시간의 95백분위(POST 검색 포함, 수집 POST · SSE 제외).', normal='1초 미만',
           risk='조회가 ClickHouse 를 압박하거나 쓰기와 경합.', action='05의 SELECT 시간·메모리.'),
    Signal('api.restart', 'api', 'api 재시작(10분)',
           zero_if_absent('sum(resets(process_uptime_seconds{H,job="oht-backend",role=~"api|all"}[10m]))'), 'none', 1, None, kind='정지',
           basis='JVM 가동 시간이 줄면 재시작이다(OOM · 강제 종료 · 재배포).',
           what='최근 10분 api 역할 backend 가 다시 시작한 횟수.', normal='0',
           risk='재시작 동안 이 역할의 처리가 멈춘다. 반복되면 메모리 부족(OOM)을 의심한다.',
           action='06 의 힙 · 컨테이너 메모리 / 한도 · 컨테이너 로그.'),
    Signal('api.errlog', 'api', 'api 오류 로그(10분)',
           zero_if_absent('sum(increase(logback_events_total{H,job="oht-backend",level="error",role=~"api|all"}[10m]))'), 'none', 1, None,
           kind='오류', basis='backend 가 ERROR 로그를 남겼다. 내용은 대시보드에 없고 컨테이너 로그에 있다.',
           what='최근 10분 api 역할 backend 의 ERROR 로그 수.', normal='0',
           risk='지표로 잡히지 않은 실패일 수 있다.', action='해당 컨테이너 로그(docker compose logs).'),
]

STAGES: list[Stage] = [
    Stage('gen', '발생기', 'up{{H},job="runner"}', 'oht-agent'),
    Stage('agent', 'Fluent Bit', 'up{{H},job="fluentbit"}', 'oht-agent'),
    Stage('lb', 'LB', 'up{{H},job="lb"}', 'oht-entry'),
    Stage('ingest', 'ingest', 'up{{H},job="oht-backend",role=~"ingest|all"}', 'oht-entry'),
    Stage('kafka', 'Kafka', '(up{{H},job="kafka"} or up{{H},job="oht-backend",role=~"store|all"})', 'oht-queue-store'),
    Stage('store', 'store', 'up{{H},job="oht-backend",role=~"store|all"}', 'oht-queue-store'),
    Stage('db', 'DB', 'up{{H},job="clickhouse"}', 'oht-clickhouse'),
    Stage('api', 'API', 'up{{H},job="oht-backend",role=~"api|all"}', 'oht-entry'),
]
for _st in STAGES:
    _st.signals.extend(s for s in SIGNALS if s.stage == _st.id)
STAGE_BY_ID = {s.id: s for s in STAGES}
SIGNAL_BY_ID = {s.id: s for s in SIGNALS}

# 대시보드 · 규칙에 나오는 지표 이름(오타 검사용). 이 목록 밖의 이름이 쿼리에 나오면 테스트가 실패한다.
KNOWN_METRICS = {
    'up', 'scrape_duration_seconds', 'scrape_samples_post_metric_relabeling', 'scrape_series_added',
    'oht_sim_up', 'oht_sim_running', 'oht_sim_run_info', 'oht_sim_vehicles', 'oht_sim_lines_total', 'oht_sim_bytes_total',
    'fluentbit_input_records_total', 'fluentbit_input_bytes_total', 'fluentbit_input_files_opened_total',
    'fluentbit_input_files_rotated_total', 'fluentbit_input_storage_overlimit', 'fluentbit_input_ingestion_paused',
    'fluentbit_output_proc_records_total', 'fluentbit_output_proc_bytes_total', 'fluentbit_output_retries_total',
    'fluentbit_output_retries_failed_total', 'fluentbit_output_retried_records_total', 'fluentbit_output_dropped_records_total',
    'fluentbit_output_errors_total', 'fluentbit_output_latency_seconds_bucket', 'fluentbit_output_chunk_available_capacity_percent',
    'fluentbit_output_upstream_busy_connections', 'fluentbit_storage_fs_chunks', 'fluentbit_storage_fs_chunks_down',
    'fluentbit_logger_logs_total', 'fluentbit_process_start_time_seconds',
    'oht_lb_http_requests_total', 'oht_lb_http_request_seconds_bucket', 'oht_lb_http_request_seconds_sum', 'oht_lb_http_request_seconds_count',
    'oht_lb_http_client_seconds_bucket', 'oht_lb_http_client_seconds_sum', 'oht_lb_http_client_seconds_count',
    'oht_lb_http_upstream_seconds_bucket', 'oht_lb_http_upstream_seconds_sum', 'oht_lb_http_upstream_seconds_count',
    'oht_lb_http_request_bytes_sum', 'oht_lb_http_response_bytes_sum',
    'nginx_connections_active', 'nginx_connections_reading', 'nginx_connections_writing', 'nginx_connections_waiting',
    'nginx_connections_accepted', 'nginx_connections_handled', 'nginx_up',
    # OPS-821 · LB 능동 상태 검사 · reload 비용(infra/lb/docker-entrypoint.d/35-oht-healthcheck.sh → lb-metrics :9464)
    'oht_lb_hc_enabled', 'oht_lb_hc_config', 'oht_lb_hc_last_run_timestamp_seconds', 'oht_lb_hc_loop_seconds',
    'oht_lb_hc_up', 'oht_lb_hc_state', 'oht_lb_hc_probe_seconds', 'oht_lb_hc_probes_total', 'oht_lb_hc_transitions_total',
    'oht_lb_hc_failopen', 'oht_lb_reload_total', 'oht_lb_reload_seconds_bucket', 'oht_lb_reload_seconds_sum',
    'oht_lb_reload_seconds_count', 'oht_lb_reload_last_seconds', 'oht_lb_reload_last_timestamp_seconds',
    'oht_lb_reload_last_drain_seconds', 'oht_lb_reload_signal_seconds_total', 'oht_lb_reload_master_cpu_seconds_total',
    'oht_lb_nginx_workers', 'oht_lb_nginx_draining_worker_seconds_total', 'oht_lb_nginx_rss_bytes',
    'oht_ingest_requests_total', 'oht_ingest_records_total', 'oht_ingest_inflight_requests', 'oht_ingest_inflight_bytes',
    'oht_ingest_inflight_limit_requests', 'oht_ingest_inflight_limit_bytes', 'oht_ingest_body_bytes_sum', 'oht_ingest_body_bytes_count',
    'oht_ingest_inflated_bytes_sum', 'oht_ingest_inflated_bytes_count', 'oht_ingest_busy_total',
    'oht_query_inflight', 'oht_query_inflight_limit', 'oht_query_rejected_total',
    'oht_sse_connections', 'oht_sse_connections_limit', 'oht_sse_rejected_total',
    'http_server_requests_seconds_bucket', 'http_server_requests_seconds_count', 'http_server_requests_seconds_sum',
    'http_server_requests_active_seconds_gcount',
    'tomcat_threads_busy_threads', 'tomcat_threads_current_threads', 'tomcat_threads_config_max_threads',
    'tomcat_connections_current_connections', 'tomcat_connections_keepalive_current_connections',
    'kafka_producer_record_send_total', 'kafka_producer_record_error_total', 'kafka_producer_record_retry_total',
    'kafka_producer_request_latency_avg', 'kafka_producer_buffer_available_bytes', 'kafka_producer_buffer_total_bytes',
    'kafka_producer_buffer_exhausted_total', 'kafka_producer_record_queue_time_avg', 'kafka_producer_record_queue_time_max',
    'kafka_producer_batch_size_avg',
    'kafka_consumer_coordinator_rebalance_total', 'kafka_consumer_coordinator_commit_latency_avg',
    'kafka_consumer_fetch_manager_records_lag_max', 'kafka_consumer_poll_idle_ratio_avg',
    'kafka_consumer_coordinator_assigned_partitions', 'kafka_consumer_coordinator_commit_latency_max',
    'oht_pipeline_stage_seconds_sum', 'oht_pipeline_stage_seconds_count', 'oht_pipeline_workers', 'oht_pipeline_max_poll_records',
    'system_cpu_count',
    'oht_queue_lag', 'oht_queue_lag_max', 'oht_queue_partitions_under_min_isr', 'oht_queue_partitions_under_replicated',
    'oht_queue_partitions_offline', 'oht_queue_consumers', 'oht_queue_oldest_unprocessed_seconds', 'oht_queue_retention_lost_total',
    'oht_queue_quarantine_unresolved',
    'kafka_brokers', 'kafka_consumergroup_lag', 'kafka_consumergroup_lag_sum', 'kafka_consumergroup_members',
    'kafka_topic_partition_current_offset', 'kafka_topic_partition_in_sync_replica', 'kafka_topic_partition_under_replicated_partition',
    'oht_pipeline_batches_total', 'oht_pipeline_records_total', 'oht_pipeline_quarantined_total',
    'oht_store_insert_seconds_bucket', 'oht_store_insert_seconds_count', 'oht_store_insert_seconds_sum',
    'oht_store_batch_rows_sum', 'oht_store_batch_rows_count', 'oht_store_insert_written_rows_anomaly_total',
    'oht_store_insert_phase_seconds_bucket', 'oht_store_insert_phase_seconds_count', 'oht_store_insert_phase_seconds_sum',
    'oht_store_writers_busy', 'oht_store_insert_capacity',
    'ClickHouseProfileEvents_InsertedRows', 'ClickHouseProfileEvents_InsertedBytes', 'ClickHouseProfileEvents_InsertQuery',
    'ClickHouseProfileEvents_SelectQuery', 'ClickHouseProfileEvents_FailedInsertQuery', 'ClickHouseProfileEvents_FailedSelectQuery',
    'ClickHouseProfileEvents_DelayedInserts', 'ClickHouseProfileEvents_RejectedInserts', 'ClickHouseProfileEvents_MergedRows',
    'ClickHouseProfileEvents_Merge', 'ClickHouseProfileEvents_InsertQueryTimeMicroseconds',
    'ClickHouseProfileEvents_SelectQueryTimeMicroseconds',
    'ClickHouseMetrics_Query', 'ClickHouseMetrics_Merge', 'ClickHouseMetrics_PartsActive', 'ClickHouseMetrics_HTTPConnection',
    'ClickHouseMetrics_TCPConnection', 'ClickHouseMetrics_MemoryTracking', 'ClickHouseMetrics_BackgroundMergesAndMutationsPoolTask',
    'ClickHouseAsyncMetrics_MaxPartCountForPartition', 'ClickHouseAsyncMetrics_TotalPartsOfMergeTreeTables',
    'ClickHouseAsyncMetrics_OSMemoryTotal', 'ClickHouseAsyncMetrics_FilesystemMainPathAvailableBytes',
    'ClickHouseAsyncMetrics_FilesystemMainPathTotalBytes',
    'container_cpu_usage_seconds_total', 'container_cpu_cfs_throttled_seconds_total', 'container_memory_working_set_bytes',
    'container_spec_memory_limit_bytes', 'container_oom_events_total', 'container_network_receive_bytes_total',
    'container_network_transmit_bytes_total', 'oht_container_info',
    'node_memory_MemTotal_bytes', 'node_memory_MemAvailable_bytes', 'node_cpu_seconds_total', 'node_load1',
    'node_filesystem_avail_bytes', 'node_filesystem_size_bytes', 'node_network_receive_bytes_total',
    'node_network_transmit_bytes_total', 'node_network_receive_drop_total', 'node_network_transmit_drop_total',
    'jvm_memory_used_bytes', 'jvm_memory_max_bytes', 'jvm_memory_usage_after_gc', 'jvm_gc_pause_seconds_sum',
    'jvm_gc_pause_seconds_count', 'jvm_gc_pause_seconds_max',
    'jvm_threads_live_threads', 'process_cpu_usage', 'system_cpu_usage', 'process_files_open_files', 'process_files_max_files',
    'process_uptime_seconds', 'logback_events_total',
    'node_disk_io_time_seconds_total', 'node_pressure_memory_waiting_seconds_total', 'node_pressure_cpu_waiting_seconds_total',
    'node_network_receive_errs_total', 'node_network_transmit_errs_total', 'container_start_time_seconds',
    'ClickHouseAsyncMetrics_Uptime', 'ClickHouseAsyncMetrics_CGroupMemoryTotal', 'ClickHouseAsyncMetrics_OSUserTimeNormalized',
    'ClickHouseAsyncMetrics_OSSystemTimeNormalized', 'ClickHouseAsyncMetrics_OSIOWaitTimeNormalized',
    'ClickHouseAsyncMetrics_TotalBytesOfMergeTreeTables', 'ClickHouseAsyncMetrics_TotalRowsOfMergeTreeTables',
    'ClickHouseMetrics_BackgroundMergesAndMutationsPoolSize', 'ClickHouseProfileEvents_SelectedRows',
    'ClickHouseProfileEvents_ReadBufferFromFileDescriptorReadBytes', 'ClickHouseProfileEvents_WriteBufferFromFileDescriptorWriteBytes',
    'ClickHouseProfileEvents_QueryMemoryLimitExceeded',
    'prometheus_remote_storage_samples_pending', 'prometheus_remote_storage_samples_failed_total',
    'prometheus_remote_storage_samples_total', 'prometheus_remote_storage_queue_highest_timestamp_seconds',
    'prometheus_remote_storage_queue_highest_sent_timestamp_seconds',
}
