const MONITOR_METRICS = {
  "queries": {
    "rx": "sum by (host) (rate(container_network_receive_bytes_total{id=\"/\",interface=\"eth0\"}[1m]))",
    "tx": "sum by (host) (rate(container_network_transmit_bytes_total{id=\"/\",interface=\"eth0\"}[1m]))",
    "idle": "avg by (host) (rate(node_cpu_seconds_total{mode=\"idle\"}[1m]))",
    "mem": "max by (host) (node_memory_MemTotal_bytes{})",
    "avail": "max by (host) (node_memory_MemAvailable_bytes{})",
    "vehicles": "max by (host) (oht_sim_vehicles{})",
    "running": "max by (host) (oht_sim_running{})",
    "req": "max by (host) (oht_ingest_inflight_requests{})",
    "reqMax": "max by (host) (oht_ingest_inflight_limit_requests{})",
    "body": "max by (host) (oht_ingest_inflight_bytes{})",
    "bodyMax": "max by (host) (oht_ingest_inflight_limit_bytes{})",
    "busy": "max by (host) (oht_store_writers_busy{})",
    "slots": "max by (host) (oht_store_insert_capacity{})",
    "age": "max by (host) (oht_queue_oldest_unprocessed_seconds{})",
    "conn": "max by (host) (nginx_connections_active{})",
    "dbMem": "max by (host) (ClickHouseMetrics_MemoryTracking{})",
    "parts": "max by (host) (ClickHouseMetrics_PartsActive{})",
    "dbTotal": "max by (host) (ClickHouseProfileEvents_InsertedRows{})",
    "gen": "sum by (host) (rate(oht_sim_lines_total{}[1m]))",
    "genBytes": "sum by (host) (rate(oht_sim_bytes_total{}[1m]))",
    "ing": "sum by (host) (rate(oht_ingest_records_total{}[1m]))",
    "wire": "sum by (host) (rate(oht_ingest_body_bytes_sum{}[1m]))",
    "stored": "sum by (host) (rate(oht_pipeline_records_total{}[1m]))",
    "insertBytes": "sum by (host) (rate(ClickHouseProfileEvents_InsertedBytes{}[1m]))",
    "dbRate": "sum by (host) (rate(ClickHouseProfileEvents_InsertedRows{}[1m]))",
    "retry": "sum by (host) (rate(fluentbit_output_retries_total{}[1m]))",
    "sent": "sum by (host) (rate(fluentbit_output_proc_records_total{}[1m]))",
    "failed": "sum by (host) (rate(ClickHouseProfileEvents_FailedInsertQuery{}[1m]))",
    "delay": "sum by (host) (rate(ClickHouseProfileEvents_DelayedInserts{}[1m]))",
    "sendBytes": "sum by (host) (rate(fluentbit_output_proc_bytes_total{job=\"fluentbit\"}[1m]))",
    "reject": "sum by (host) (rate(oht_ingest_requests_total{result=\"rejected_busy\"}[1m]))",
    "lbBytes": "sum by (host) (rate(oht_lb_http_request_bytes_sum{route=\"ingest\"}[1m]))",
    "peers": "sum by (host, peer) (rate(oht_lb_http_request_bytes_sum{route=\"ingest\"}[1m]))",
    "http": "sum by (host, status) (rate(oht_lb_http_requests_total{route=\"ingest\"}[1m]))",
    "lb503": "sum by (host) (increase(oht_lb_http_requests_total{route=\"ingest\",status=\"503\"}[1m]))",
    "lag": "sum by (host) (kafka_consumergroup_lag_sum{topic=\"oht.logs.v1\",consumergroup=\"oht-store-v1\"})",
    "partLag": "sum by (host, partition) (kafka_consumergroup_lag{topic=\"oht.logs.v1\",consumergroup=\"oht-store-v1\"})",
    "kIn": "sum by (host) (rate(kafka_topic_partition_current_offset{topic=\"oht.logs.v1\"}[1m]))",
    "kOut": "sum by (host) (rate(kafka_consumergroup_current_offset_sum{topic=\"oht.logs.v1\",consumergroup=\"oht-store-v1\"}[1m]))",
    "insSec": "sum by (host) (rate(oht_store_insert_seconds_sum{result=\"ok\"}[1m]))",
    "insCount": "sum by (host) (rate(oht_store_insert_seconds_count{result=\"ok\"}[1m]))",
    "qry": "sum by (host) (oht_query_inflight{role=\"api\"})",
    "bufferFree": "min by (host) (fluentbit_output_chunk_available_capacity_percent{})",
    "chunks": "sum by (host) (fluentbit_storage_fs_chunks{})",
    "readLogs": "sum by (host) (rate(fluentbit_input_records_total{}[1m]))",
    "drops": "sum by (host) (rate(fluentbit_output_dropped_records_total{}[1m]))",
    "clientTime": "sum by (host) (rate(oht_lb_http_client_seconds_sum{route=\"ingest\"}[1m]))",
    "clientCount": "sum by (host) (rate(oht_lb_http_client_seconds_count{route=\"ingest\"}[1m]))",
    "upTime": "sum by (host, peer) (rate(oht_lb_http_upstream_seconds_sum{route=\"ingest\"}[1m]))",
    "upCount": "sum by (host, peer) (rate(oht_lb_http_upstream_seconds_count{route=\"ingest\"}[1m]))",
    "readRoute": "sum by (host) (rate(oht_lb_http_request_seconds_count{route=\"query\"}[1m]))",
    "partMax": "max by (host) (ClickHouseAsyncMetrics_MaxPartCountForPartition{})",
    "mergeJobs": "max by (host) (ClickHouseMetrics_BackgroundMergesAndMutationsPoolTask{})",
    "mergeMax": "max by (host) (ClickHouseMetrics_BackgroundMergesAndMutationsPoolSize{})",
    "mergeRows": "sum by (host) (rate(ClickHouseProfileEvents_MergedRows{}[1m]))",
    "refused": "sum by (host) (rate(ClickHouseProfileEvents_RejectedInserts{}[1m]))"
  },
  "signals": {
    "gen.down": [
      "실행 중 응답 끊김(대수)",
      "위험 ≥1",
      "마지막 실행 상태가 running 인데 실행기(QA-911 runner)가 응답하지 않는 발생 노트북 수.",
      "none"
    ],
    "agent.lost": [
      "Fluent Bit 재시도 포기(대수)",
      "위험 ≥1",
      "최근 10분 안에 재시도를 포기한 Fluent Bit 수.",
      "none"
    ],
    "agent.dropped": [
      "Fluent Bit 폐기(대수)",
      "위험 ≥1",
      "최근 10분 안에 레코드를 버린 Fluent Bit 수.",
      "none"
    ],
    "agent.paused": [
      "Fluent Bit 입력 정지 지속(2분) 비율",
      "주의 >0 / 위험 >5 (초기값)",
      "최근 2분 내내 파일 읽기를 멈춘 Fluent Bit 입력의 비율.",
      "percent"
    ],
    "agent.retrying": [
      "Fluent Bit 재시도 중 비율",
      "주의 ≥20 (초기값)",
      "최근 5분 안에 한 번이라도 재시도한 출력(장비)의 비율.",
      "percent"
    ],
    "agent.retrysustained": [
      "Fluent Bit 재시도 지속(3분)",
      "위험 >10 (초기값)",
      "최근 3분 내내 매분 재시도한 출력(장비)의 비율 중 가장 낮은 값.",
      "percent"
    ],
    "agent.buffer": [
      "Fluent Bit 디스크 버퍼 사용(최대)",
      "주의 ≥50 / 위험 ≥80",
      "장비별 디스크 버퍼(최대 1G) 사용률 중 최대값. 전송이 한 번도 없으면 값이 없다.",
      "percent"
    ],
    "agent.readratio": [
      "발생 대비 읽기 비율(최저 노트북)",
      "주의 ≤95 / 위험 ≤80 (초기값)",
      "발생 노트북별로, 발생기가 만든 줄 대비 같은 노트북 Fluent Bit 가 읽은 줄의 비율(최근 5분) 중 가장 낮은 값.",
      "percent"
    ],
    "lb.unreachable": [
      "LB 502·504 비율(2분)",
      "주의 ≥1 / 위험 ≥5 (초기값)",
      "최근 2분 LB 수집 요청 중 502·504 로 끝난 비율.",
      "percent"
    ],
    "lb.4xx": [
      "LB 수집 413·415 응답(10분)",
      "위험 ≥1",
      "최근 10분 수집 경로(POST /api/v1/logs)에서 버려지는 413 · 415 응답 수.",
      "none"
    ],
    "lb.clientabort": [
      "LB 앞단 포기 408·499 비율(5분)",
      "주의 ≥1 (초기값)",
      "최근 5분 수집 요청 중 G~LB 구간에서 끊긴 비율.",
      "percent"
    ],
    "lb.clientwait": [
      "LB 앞단 대기 평균(G→LB)",
      "주의 ≥1 / 위험 ≥5 (초기값)",
      "수집 요청 1건에서 LB 가 본문을 받고 응답을 돌려주는 데 쓴 평균 시간(전체 − LB→ingest).",
      "s"
    ],
    "lb.p95": [
      "LB 수집 응답 p95",
      "주의 ≥1 / 위험 ≥5 (초기값)",
      "LB 에서 잰 수집 요청 처리 시간의 95백분위(nginx request_time).",
      "s"
    ],
    "ingest.satreq": [
      "ingest 유입 상한(요청) 사용률",
      "주의 ≥70 / 위험 ≥90",
      "처리 중 요청 수 ÷ 설정 상한(가장 바쁜 ingest).",
      "percent"
    ],
    "ingest.satbytes": [
      "ingest 유입 상한(바이트) 사용률",
      "주의 ≥70 / 위험 ≥90",
      "처리 중 해제 후 본문 바이트 ÷ 설정 상한(가장 바쁜 ingest).",
      "percent"
    ],
    "ingest.busy": [
      "ingest 바쁨 거절 비율",
      "주의 >0 (초기값)",
      "최근 5분 수집 요청 중 503 INGEST_BUSY 비율.",
      "percent"
    ],
    "ingest.busysustained": [
      "ingest 바쁨 거절 지속(3분)",
      "위험 >5 (초기값)",
      "최근 3분 동안 매분 구한 503 비율 중 가장 낮은 값.",
      "percent"
    ],
    "ingest.rej4xx": [
      "ingest 4xx 거절(요청, 10분)",
      "주의 ≥1",
      "최근 10분 ingest 가 4xx 로 거절한 요청 수.",
      "none"
    ],
    "ingest.kafka": [
      "ingest Kafka 발행 실패 비율(5분)",
      "주의 ≥1 / 위험 ≥10 (초기값)",
      "최근 5분 수집 요청 중 Kafka 에 발행하지 못해 503 으로 돌려보낸 비율.",
      "percent"
    ],
    "ingest.invalid": [
      "INVALID 레코드 비율",
      "주의 >0 / 위험 >1 (초기값)",
      "수락한 레코드 중 원문 형식이 잘못된 비율(최근 5분). 분모 = 수락 레코드.",
      "percent"
    ],
    "ingest.p95": [
      "ingest 수집 응답 p95",
      "주의 ≥1 / 위험 ≥5 (초기값)",
      "ingest 가 수락(200)한 요청 하나를 처리하는 시간의 95백분위(Kafka ACK 포함).",
      "s"
    ],
    "ingest.restart": [
      "ingest 재시작(10분)",
      "주의 ≥1",
      "최근 10분 ingest 역할 backend 가 다시 시작한 횟수.",
      "none"
    ],
    "ingest.errlog": [
      "ingest 오류 로그(10분)",
      "주의 ≥1",
      "최근 10분 ingest 역할 backend 의 ERROR 로그 수.",
      "none"
    ],
    "kafka.oldest": [
      "가장 오래된 미처리 나이",
      "주의 ≥60 / 위험 ≥300 (초기값)",
      "아직 저장하지 않은 레코드 중 가장 오래된 것의 나이.",
      "s"
    ],
    "kafka.laggrowth": [
      "Kafka 밀림 증가 속도",
      "주의 ≥1000 (초기값)",
      "밀린 레코드 수가 1초에 몇 건씩 늘어나는지(최근 10분 추세).",
      "none"
    ],
    "kafka.draineta": [
      "밀림 해소 예상 시간",
      "주의 ≥600 / 위험 ≥1800 (초기값)",
      "지금 속도로 밀린 레코드를 다 저장하는 데 걸릴 시간.",
      "s"
    ],
    "kafka.isr": [
      "Kafka 쓰기 거부·리더 없음 파티션",
      "위험 ≥1",
      "min ISR 미달(쓰기 거부) + 리더 없는 파티션 수.",
      "none"
    ],
    "kafka.underrep": [
      "Kafka 복제 지연 파티션",
      "주의 ≥1",
      "ISR 이 복제 수보다 적은 파티션 수(복제 1 구성에서는 항상 0).",
      "none"
    ],
    "kafka.noconsumer": [
      "store 소비자 수",
      "위험 ≤0",
      "store 소비 그룹(oht-store-v1)에 붙은 소비자 수.",
      "none"
    ],
    "kafka.retention": [
      "Kafka 보존 삭제(10분)",
      "위험 ≥1",
      "최근 10분 저장되기 전에 Kafka 보존으로 지워진 레코드 수.",
      "none"
    ],
    "store.saturated": [
      "store INSERT 자리 포화(3분)",
      "주의 ≥90 / 위험 ≥97 (초기값)",
      "DB 에 넣는 자리(동시 INSERT)가 차 있는 비율(3분 최소).",
      "percent"
    ],
    "store.failed": [
      "적재 실패 배치(5분)",
      "주의 ≥1 / 위험 ≥5 (초기값)",
      "최근 5분 ClickHouse INSERT 가 실패한 배치 수.",
      "none"
    ],
    "store.blocked": [
      "처리 차단(격리 실패, 10분)",
      "위험 ≥1",
      "최근 10분 결함 레코드를 격리 토픽에 보내지 못한 배치 수.",
      "none"
    ],
    "store.quarantined": [
      "격리 발생(10분)",
      "주의 ≥1",
      "최근 10분 결함으로 격리된 레코드 수.",
      "none"
    ],
    "store.unresolved": [
      "미해결 격리",
      "주의 ≥1",
      "격리됐지만 아직 재투입하지 않은 레코드 수(상한 추정).",
      "none"
    ],
    "store.verify": [
      "저장 검증 이상 — 행 수 불일치(10분)",
      "위험 ≥1",
      "최근 10분 ClickHouse 가 쓴 행 수가 보낸 행 수와 다른 INSERT 수.",
      "none"
    ],
    "store.verifymissing": [
      "저장 검증 이상 — 행 수 정보 없음(10분)",
      "주의 ≥1",
      "최근 10분 written_rows 를 받지 못한 INSERT 수.",
      "none"
    ],
    "store.insertp95": [
      "INSERT 소요 p95",
      "주의 ≥5 / 위험 ≥20 (초기값)",
      "배치 하나를 ClickHouse 에 INSERT 하는 시간(직렬화·전송·응답 포함)의 95백분위.",
      "s"
    ],
    "store.restart": [
      "store 재시작(10분)",
      "주의 ≥1",
      "최근 10분 store 역할 backend 가 다시 시작한 횟수.",
      "none"
    ],
    "store.errlog": [
      "store 오류 로그(10분)",
      "주의 ≥1",
      "최근 10분 store 역할 backend 의 ERROR 로그 수.",
      "none"
    ],
    "db.parts": [
      "파티션당 최대 parts",
      "주의 ≥300 / 위험 ≥600 (초기값)",
      "한 파티션의 활성 parts 수 중 최대값.",
      "none"
    ],
    "db.delayed": [
      "INSERT 지연(5분)",
      "주의 ≥1",
      "최근 5분 parts 과다로 일부러 늦춘 INSERT 수.",
      "none"
    ],
    "db.rejected": [
      "INSERT 거부(5분)",
      "위험 ≥1",
      "최근 5분 parts 과다로 거부한 INSERT 수(Too many parts).",
      "none"
    ],
    "db.failedinsert": [
      "실패 INSERT(5분)",
      "위험 ≥1",
      "최근 5분 실패한 INSERT 쿼리 수.",
      "none"
    ],
    "db.restart": [
      "ClickHouse 재시작(10분)",
      "주의 ≥1",
      "최근 10분 ClickHouse 서버가 다시 시작한 횟수.",
      "none"
    ],
    "db.disk": [
      "ClickHouse 디스크 여유",
      "주의 ≤30 / 위험 ≤15",
      "데이터 경로의 남은 디스크 비율.",
      "percent"
    ],
    "db.memory": [
      "ClickHouse 메모리 사용률",
      "주의 ≥70 / 위험 ≥85 (초기값)",
      "ClickHouse 가 추적하는 메모리 ÷ 컨테이너 메모리 한도(없으면 보이는 전체 메모리).",
      "percent"
    ],
    "api.errors": [
      "조회 API 오류 비율(503 거절 제외)",
      "주의 ≥1 / 위험 ≥5 (초기값)",
      "조회 요청(수집 POST · 실시간 스트림 제외) 중 500 · 502 · 504 비율(최근 5분). 503(동시 실행 상한 거절)은 뺀다.",
      "percent"
    ],
    "api.p95": [
      "조회 API 응답 p95",
      "주의 ≥1 / 위험 ≥5 (초기값)",
      "조회 요청 처리 시간의 95백분위(POST 검색 포함, 수집 POST · SSE 제외).",
      "s"
    ],
    "api.restart": [
      "api 재시작(10분)",
      "주의 ≥1",
      "최근 10분 api 역할 backend 가 다시 시작한 횟수.",
      "none"
    ],
    "api.errlog": [
      "api 오류 로그(10분)",
      "주의 ≥1",
      "최근 10분 api 역할 backend 의 ERROR 로그 수.",
      "none"
    ]
  },
  "livechecks": {
    "gen-1|gen.coverage": [
      "((count(up{host=\"gen-1\",job=\"runner\"}) - sum(up{host=\"gen-1\",job=\"runner\"}) > bool 0) + (sum(up{host=\"gen-1\",job=\"runner\"}) == bool 0))",
      1,
      2,
      "up",
      false
    ],
    "gen-1|gen.down": [
      "(count((max by (host) (oht_sim_up{host=\"gen-1\"}) == 0) and on(host) (max by (host) (last_over_time(oht_sim_running{host=\"gen-1\"}[10m])) == 1))) or vector(0)",
      null,
      1,
      "up",
      false
    ],
    "gen-1|agent.coverage": [
      "((count(up{host=\"gen-1\",job=\"fluentbit\"}) - sum(up{host=\"gen-1\",job=\"fluentbit\"}) > bool 0) + (sum(up{host=\"gen-1\",job=\"fluentbit\"}) == bool 0))",
      1,
      2,
      "up",
      false
    ],
    "gen-1|agent.lost": [
      "(count(increase(fluentbit_output_retries_failed_total{host=\"gen-1\"}[10m]) > 0)) or vector(0)",
      null,
      1,
      "up",
      false
    ],
    "gen-1|agent.dropped": [
      "(count(increase(fluentbit_output_dropped_records_total{host=\"gen-1\"}[10m]) > 0)) or vector(0)",
      null,
      1,
      "up",
      false
    ],
    "gen-1|agent.paused": [
      "((count(max by (host, device) (min_over_time(fluentbit_input_ingestion_paused{host=\"gen-1\"}[2m])) == 1)) or vector(0)) / clamp_min(count(max by (host, device) (fluentbit_input_ingestion_paused{host=\"gen-1\"})), 1) * 100",
      0,
      5,
      "up",
      true
    ],
    "gen-1|agent.retrying": [
      "((count(increase(fluentbit_output_retries_total{host=\"gen-1\"}[5m]) > 0)) or vector(0)) / clamp_min(count(fluentbit_output_retries_total{host=\"gen-1\"}), 1) * 100",
      20,
      null,
      "up",
      false
    ],
    "gen-1|agent.retrysustained": [
      "min_over_time((((count(increase(fluentbit_output_retries_total{host=\"gen-1\"}[1m]) > 0)) or vector(0)) / clamp_min(count(fluentbit_output_retries_total{host=\"gen-1\"}), 1) * 100)[3m:30s])",
      null,
      10,
      "up",
      true
    ],
    "gen-1|agent.buffer": [
      "max(100 - fluentbit_output_chunk_available_capacity_percent{host=\"gen-1\"})",
      50,
      80,
      "up",
      false
    ],
    "gen-1|agent.readratio": [
      "min((sum by (host) (rate(fluentbit_input_records_total{host=\"gen-1\",name=~\"tail.*\"}[5m])) / sum by (host) (rate(oht_sim_lines_total{host=\"gen-1\"}[5m])) * 100) and on(host) (max by (host) (min_over_time(oht_sim_running{host=\"gen-1\"}[5m])) == 1))",
      95,
      80,
      "down",
      false
    ],
    "GEN999|gen.coverage": [
      "((count(up{host=\"GEN999\",job=\"runner\"}) - sum(up{host=\"GEN999\",job=\"runner\"}) > bool 0) + (sum(up{host=\"GEN999\",job=\"runner\"}) == bool 0))",
      1,
      2,
      "up",
      false
    ],
    "GEN999|gen.down": [
      "(count((max by (host) (oht_sim_up{host=\"GEN999\"}) == 0) and on(host) (max by (host) (last_over_time(oht_sim_running{host=\"GEN999\"}[10m])) == 1))) or vector(0)",
      null,
      1,
      "up",
      false
    ],
    "GEN999|agent.coverage": [
      "((count(up{host=\"GEN999\",job=\"fluentbit\"}) - sum(up{host=\"GEN999\",job=\"fluentbit\"}) > bool 0) + (sum(up{host=\"GEN999\",job=\"fluentbit\"}) == bool 0))",
      1,
      2,
      "up",
      false
    ],
    "GEN999|agent.lost": [
      "(count(increase(fluentbit_output_retries_failed_total{host=\"GEN999\"}[10m]) > 0)) or vector(0)",
      null,
      1,
      "up",
      false
    ],
    "GEN999|agent.dropped": [
      "(count(increase(fluentbit_output_dropped_records_total{host=\"GEN999\"}[10m]) > 0)) or vector(0)",
      null,
      1,
      "up",
      false
    ],
    "GEN999|agent.paused": [
      "((count(max by (host, device) (min_over_time(fluentbit_input_ingestion_paused{host=\"GEN999\"}[2m])) == 1)) or vector(0)) / clamp_min(count(max by (host, device) (fluentbit_input_ingestion_paused{host=\"GEN999\"})), 1) * 100",
      0,
      5,
      "up",
      true
    ],
    "GEN999|agent.retrying": [
      "((count(increase(fluentbit_output_retries_total{host=\"GEN999\"}[5m]) > 0)) or vector(0)) / clamp_min(count(fluentbit_output_retries_total{host=\"GEN999\"}), 1) * 100",
      20,
      null,
      "up",
      false
    ],
    "GEN999|agent.retrysustained": [
      "min_over_time((((count(increase(fluentbit_output_retries_total{host=\"GEN999\"}[1m]) > 0)) or vector(0)) / clamp_min(count(fluentbit_output_retries_total{host=\"GEN999\"}), 1) * 100)[3m:30s])",
      null,
      10,
      "up",
      true
    ],
    "GEN999|agent.buffer": [
      "max(100 - fluentbit_output_chunk_available_capacity_percent{host=\"GEN999\"})",
      50,
      80,
      "up",
      false
    ],
    "GEN999|agent.readratio": [
      "min((sum by (host) (rate(fluentbit_input_records_total{host=\"GEN999\",name=~\"tail.*\"}[5m])) / sum by (host) (rate(oht_sim_lines_total{host=\"GEN999\"}[5m])) * 100) and on(host) (max by (host) (min_over_time(oht_sim_running{host=\"GEN999\"}[5m])) == 1))",
      95,
      80,
      "down",
      false
    ],
    "lb-1|lb.coverage": [
      "((count(up{host=\"lb-1\",job=\"lb\"}) - sum(up{host=\"lb-1\",job=\"lb\"}) > bool 0) + (sum(up{host=\"lb-1\",job=\"lb\"}) == bool 0))",
      1,
      2,
      "up",
      false
    ],
    "lb-1|lb.unreachable": [
      "((sum(increase(oht_lb_http_requests_total{host=\"lb-1\",route=\"ingest\",status=~\"502|504\"}[2m]))) or vector(0)) / clamp_min(sum(increase(oht_lb_http_requests_total{host=\"lb-1\",route=\"ingest\"}[2m])), 1) * 100",
      1,
      5,
      "up",
      false
    ],
    "lb-1|lb.4xx": [
      "(sum(increase(oht_lb_http_requests_total{host=\"lb-1\",route=\"ingest\",status=~\"413|415\"}[10m]))) or vector(0)",
      null,
      1,
      "up",
      false
    ],
    "lb-1|lb.clientabort": [
      "((sum(increase(oht_lb_http_requests_total{host=\"lb-1\",route=\"ingest\",status=~\"408|499\"}[5m]))) or vector(0)) / clamp_min(sum(increase(oht_lb_http_requests_total{host=\"lb-1\",route=\"ingest\"}[5m])), 1) * 100",
      1,
      null,
      "up",
      false
    ],
    "lb-1|lb.clientwait": [
      "sum(rate(oht_lb_http_client_seconds_sum{host=\"lb-1\",route=\"ingest\"}[5m])) / sum(rate(oht_lb_http_client_seconds_count{host=\"lb-1\",route=\"ingest\"}[5m]))",
      1,
      5,
      "up",
      false
    ],
    "lb-1|lb.p95": [
      "histogram_quantile(0.95, sum by (le) (rate(oht_lb_http_request_seconds_bucket{host=\"lb-1\",route=\"ingest\"}[5m])))",
      1,
      5,
      "up",
      false
    ],
    "dist-app|ingest.coverage": [
      "((count(up{host=\"dist-app\",job=\"oht-backend\",role=~\"ingest|all\"}) - sum(up{host=\"dist-app\",job=\"oht-backend\",role=~\"ingest|all\"}) > bool 0) + (sum(up{host=\"dist-app\",job=\"oht-backend\",role=~\"ingest|all\"}) == bool 0))",
      1,
      2,
      "up",
      false
    ],
    "dist-app|ingest.satreq": [
      "max(oht_ingest_inflight_requests{host=\"dist-app\"} / oht_ingest_inflight_limit_requests{host=\"dist-app\"}) * 100",
      70,
      90,
      "up",
      false
    ],
    "dist-app|ingest.satbytes": [
      "max(oht_ingest_inflight_bytes{host=\"dist-app\"} / oht_ingest_inflight_limit_bytes{host=\"dist-app\"}) * 100",
      70,
      90,
      "up",
      false
    ],
    "dist-app|ingest.busy": [
      "sum(rate(oht_ingest_requests_total{host=\"dist-app\",result=\"rejected_busy\"}[5m])) / clamp_min(sum(rate(oht_ingest_requests_total{host=\"dist-app\"}[5m])), 1e-9) * 100",
      0,
      null,
      "up",
      true
    ],
    "dist-app|ingest.busysustained": [
      "min_over_time((sum(rate(oht_ingest_requests_total{host=\"dist-app\",result=\"rejected_busy\"}[1m])) / clamp_min(sum(rate(oht_ingest_requests_total{host=\"dist-app\"}[1m])), 1e-9) * 100)[3m:30s])",
      null,
      5,
      "up",
      true
    ],
    "dist-app|ingest.rej4xx": [
      "(sum(increase(oht_ingest_requests_total{host=\"dist-app\",result=~\"rejected_4..\"}[10m]))) or vector(0)",
      1,
      null,
      "up",
      false
    ],
    "dist-app|ingest.kafka": [
      "((sum(increase(oht_ingest_requests_total{host=\"dist-app\",result=\"kafka_unavailable\"}[5m]))) or vector(0)) / clamp_min(sum(increase(oht_ingest_requests_total{host=\"dist-app\"}[5m])), 1) * 100",
      1,
      10,
      "up",
      false
    ],
    "dist-app|ingest.invalid": [
      "sum(rate(oht_ingest_records_total{host=\"dist-app\",parse_status=\"INVALID\"}[5m])) / clamp_min(sum(rate(oht_ingest_records_total{host=\"dist-app\"}[5m])), 1e-9) * 100",
      0,
      1,
      "up",
      true
    ],
    "dist-app|ingest.p95": [
      "histogram_quantile(0.95, sum by (le) (rate(http_server_requests_seconds_bucket{host=\"dist-app\",uri=\"/api/v1/logs\",method=\"POST\",status=\"200\"}[5m])))",
      1,
      5,
      "up",
      false
    ],
    "dist-app|ingest.restart": [
      "(sum(resets(process_uptime_seconds{host=\"dist-app\",job=\"oht-backend\",role=~\"ingest|all\"}[10m]))) or vector(0)",
      1,
      null,
      "up",
      false
    ],
    "dist-app|ingest.errlog": [
      "(sum(increase(logback_events_total{host=\"dist-app\",job=\"oht-backend\",level=\"error\",role=~\"ingest|all\"}[10m]))) or vector(0)",
      1,
      null,
      "up",
      false
    ],
    "dist-app|kafka.coverage": [
      "((count((up{host=\"dist-app\",job=\"kafka\"} or up{host=\"dist-app\",job=\"oht-backend\",role=~\"store|all\"})) - sum((up{host=\"dist-app\",job=\"kafka\"} or up{host=\"dist-app\",job=\"oht-backend\",role=~\"store|all\"})) > bool 0) + (sum((up{host=\"dist-app\",job=\"kafka\"} or up{host=\"dist-app\",job=\"oht-backend\",role=~\"store|all\"})) == bool 0))",
      1,
      2,
      "up",
      false
    ],
    "dist-app|kafka.oldest": [
      "max(oht_queue_oldest_unprocessed_seconds{host=\"dist-app\"} == oht_queue_oldest_unprocessed_seconds{host=\"dist-app\"})",
      60,
      300,
      "up",
      false
    ],
    "dist-app|kafka.laggrowth": [
      "max(deriv(oht_queue_lag{host=\"dist-app\"}[10m]))",
      1000,
      null,
      "up",
      false
    ],
    "dist-app|kafka.draineta": [
      "(((sum(kafka_consumergroup_lag_sum{host=\"dist-app\",consumergroup=\"oht-store-v1\",topic=\"oht.logs.v1\"}) or max(oht_queue_lag{host=\"dist-app\"} == oht_queue_lag{host=\"dist-app\"}))) / (-max(deriv(oht_queue_lag{host=\"dist-app\"}[5m])) > 0)) and on() ((sum(kafka_consumergroup_lag_sum{host=\"dist-app\",consumergroup=\"oht-store-v1\",topic=\"oht.logs.v1\"}) or max(oht_queue_lag{host=\"dist-app\"} == oht_queue_lag{host=\"dist-app\"})) > 1000000)",
      600,
      1800,
      "up",
      false
    ],
    "dist-app|kafka.isr": [
      "max(oht_queue_partitions_under_min_isr{host=\"dist-app\"}) + max(oht_queue_partitions_offline{host=\"dist-app\"})",
      null,
      1,
      "up",
      false
    ],
    "dist-app|kafka.underrep": [
      "max(oht_queue_partitions_under_replicated{host=\"dist-app\"})",
      1,
      null,
      "up",
      false
    ],
    "dist-app|kafka.noconsumer": [
      "(max(kafka_consumergroup_members{host=\"dist-app\",consumergroup=\"oht-store-v1\"}) or max(oht_queue_consumers{host=\"dist-app\"}))",
      null,
      0,
      "down",
      false
    ],
    "dist-app|kafka.retention": [
      "(max(increase(oht_queue_retention_lost_total{host=\"dist-app\"}[10m]))) or vector(0)",
      null,
      1,
      "up",
      false
    ],
    "dist-app|store.coverage": [
      "((count(up{host=\"dist-app\",job=\"oht-backend\",role=~\"store|all\"}) - sum(up{host=\"dist-app\",job=\"oht-backend\",role=~\"store|all\"}) > bool 0) + (sum(up{host=\"dist-app\",job=\"oht-backend\",role=~\"store|all\"}) == bool 0))",
      1,
      2,
      "up",
      false
    ],
    "dist-app|store.saturated": [
      "min_over_time((((max(oht_store_writers_busy{host=\"dist-app\",role=~\"store|all\"}) / max(oht_store_insert_capacity{host=\"dist-app\",role=~\"store|all\"}) * 100) or (sum(rate(oht_store_insert_seconds_sum{host=\"dist-app\",role=~\"store|all\"}[1m])) / (sum(oht_pipeline_workers{host=\"dist-app\",role=~\"store|all\"}) or count(kafka_consumer_poll_idle_ratio_avg{host=\"dist-app\",role=~\"store|all\"})) * 100)))[3m:30s]) and on() ((sum(kafka_consumergroup_lag_sum{host=\"dist-app\",consumergroup=\"oht-store-v1\",topic=\"oht.logs.v1\"}) or max(oht_queue_lag{host=\"dist-app\"} == oht_queue_lag{host=\"dist-app\"})) > 1000)",
      90,
      97,
      "up",
      false
    ],
    "dist-app|store.failed": [
      "(sum(increase(oht_pipeline_batches_total{host=\"dist-app\",result=\"store_failed\"}[5m]))) or vector(0)",
      1,
      5,
      "up",
      false
    ],
    "dist-app|store.blocked": [
      "(sum(increase(oht_pipeline_batches_total{host=\"dist-app\",result=\"quarantine_failed\"}[10m]))) or vector(0)",
      null,
      1,
      "up",
      false
    ],
    "dist-app|store.quarantined": [
      "(sum(increase(oht_pipeline_quarantined_total{host=\"dist-app\"}[10m]))) or vector(0)",
      1,
      null,
      "up",
      false
    ],
    "dist-app|store.unresolved": [
      "max(oht_queue_quarantine_unresolved{host=\"dist-app\"} == oht_queue_quarantine_unresolved{host=\"dist-app\"})",
      1,
      null,
      "up",
      false
    ],
    "dist-app|store.verify": [
      "(sum(increase(oht_store_insert_written_rows_anomaly_total{host=\"dist-app\",check=\"mismatch\"}[10m]))) or vector(0)",
      null,
      1,
      "up",
      false
    ],
    "dist-app|store.verifymissing": [
      "(sum(increase(oht_store_insert_written_rows_anomaly_total{host=\"dist-app\",check=\"missing\"}[10m]))) or vector(0)",
      1,
      null,
      "up",
      false
    ],
    "dist-app|store.insertp95": [
      "histogram_quantile(0.95, sum by (le) (rate(oht_store_insert_seconds_bucket{host=\"dist-app\"}[5m])))",
      5,
      20,
      "up",
      false
    ],
    "dist-app|store.restart": [
      "(sum(resets(process_uptime_seconds{host=\"dist-app\",job=\"oht-backend\",role=~\"store|all\"}[10m]))) or vector(0)",
      1,
      null,
      "up",
      false
    ],
    "dist-app|store.errlog": [
      "(sum(increase(logback_events_total{host=\"dist-app\",job=\"oht-backend\",level=\"error\",role=~\"store|all\"}[10m]))) or vector(0)",
      1,
      null,
      "up",
      false
    ],
    "dist-app|api.coverage": [
      "((count(up{host=\"dist-app\",job=\"oht-backend\",role=~\"api|all\"}) - sum(up{host=\"dist-app\",job=\"oht-backend\",role=~\"api|all\"}) > bool 0) + (sum(up{host=\"dist-app\",job=\"oht-backend\",role=~\"api|all\"}) == bool 0))",
      1,
      2,
      "up",
      false
    ],
    "dist-app|api.errors": [
      "((sum(rate(http_server_requests_seconds_count{host=\"dist-app\",uri=~\"/api/v1/.+\",uri!=\"/api/v1/logs\",uri!~\"/api/v1/(logs|live)/stream\",status=~\"500|502|504\"}[5m])) + (sum(rate(http_server_requests_seconds_count{host=\"dist-app\",uri=\"/api/v1/logs\",method=\"GET\",status=~\"500|502|504\"}[5m])) or vector(0))) / clamp_min((sum(rate(http_server_requests_seconds_count{host=\"dist-app\",uri=~\"/api/v1/.+\",uri!=\"/api/v1/logs\",uri!~\"/api/v1/(logs|live)/stream\"}[5m])) + (sum(rate(http_server_requests_seconds_count{host=\"dist-app\",uri=\"/api/v1/logs\",method=\"GET\"}[5m])) or vector(0))), 1e-9) * 100) and on() ((sum(rate(http_server_requests_seconds_count{host=\"dist-app\",uri=~\"/api/v1/.+\",uri!=\"/api/v1/logs\",uri!~\"/api/v1/(logs|live)/stream\",status=~\"500|502|504\"}[5m])) + (sum(rate(http_server_requests_seconds_count{host=\"dist-app\",uri=\"/api/v1/logs\",method=\"GET\",status=~\"500|502|504\"}[5m])) or vector(0))) * 300 >= 3)",
      1,
      5,
      "up",
      false
    ],
    "dist-app|api.p95": [
      "histogram_quantile(0.95, sum by (le) (rate(http_server_requests_seconds_bucket{host=\"dist-app\",uri=~\"/api/v1/.+\",uri!=\"/api/v1/logs\",uri!~\"/api/v1/(logs|live)/stream\"}[5m]) or rate(http_server_requests_seconds_bucket{host=\"dist-app\",uri=\"/api/v1/logs\",method=\"GET\"}[5m])))",
      1,
      5,
      "up",
      false
    ],
    "dist-app|api.restart": [
      "(sum(resets(process_uptime_seconds{host=\"dist-app\",job=\"oht-backend\",role=~\"api|all\"}[10m]))) or vector(0)",
      1,
      null,
      "up",
      false
    ],
    "dist-app|api.errlog": [
      "(sum(increase(logback_events_total{host=\"dist-app\",job=\"oht-backend\",level=\"error\",role=~\"api|all\"}[10m]))) or vector(0)",
      1,
      null,
      "up",
      false
    ],
    "dist-app-2|ingest.coverage": [
      "((count(up{host=\"dist-app-2\",job=\"oht-backend\",role=~\"ingest|all\"}) - sum(up{host=\"dist-app-2\",job=\"oht-backend\",role=~\"ingest|all\"}) > bool 0) + (sum(up{host=\"dist-app-2\",job=\"oht-backend\",role=~\"ingest|all\"}) == bool 0))",
      1,
      2,
      "up",
      false
    ],
    "dist-app-2|ingest.satreq": [
      "max(oht_ingest_inflight_requests{host=\"dist-app-2\"} / oht_ingest_inflight_limit_requests{host=\"dist-app-2\"}) * 100",
      70,
      90,
      "up",
      false
    ],
    "dist-app-2|ingest.satbytes": [
      "max(oht_ingest_inflight_bytes{host=\"dist-app-2\"} / oht_ingest_inflight_limit_bytes{host=\"dist-app-2\"}) * 100",
      70,
      90,
      "up",
      false
    ],
    "dist-app-2|ingest.busy": [
      "sum(rate(oht_ingest_requests_total{host=\"dist-app-2\",result=\"rejected_busy\"}[5m])) / clamp_min(sum(rate(oht_ingest_requests_total{host=\"dist-app-2\"}[5m])), 1e-9) * 100",
      0,
      null,
      "up",
      true
    ],
    "dist-app-2|ingest.busysustained": [
      "min_over_time((sum(rate(oht_ingest_requests_total{host=\"dist-app-2\",result=\"rejected_busy\"}[1m])) / clamp_min(sum(rate(oht_ingest_requests_total{host=\"dist-app-2\"}[1m])), 1e-9) * 100)[3m:30s])",
      null,
      5,
      "up",
      true
    ],
    "dist-app-2|ingest.rej4xx": [
      "(sum(increase(oht_ingest_requests_total{host=\"dist-app-2\",result=~\"rejected_4..\"}[10m]))) or vector(0)",
      1,
      null,
      "up",
      false
    ],
    "dist-app-2|ingest.kafka": [
      "((sum(increase(oht_ingest_requests_total{host=\"dist-app-2\",result=\"kafka_unavailable\"}[5m]))) or vector(0)) / clamp_min(sum(increase(oht_ingest_requests_total{host=\"dist-app-2\"}[5m])), 1) * 100",
      1,
      10,
      "up",
      false
    ],
    "dist-app-2|ingest.invalid": [
      "sum(rate(oht_ingest_records_total{host=\"dist-app-2\",parse_status=\"INVALID\"}[5m])) / clamp_min(sum(rate(oht_ingest_records_total{host=\"dist-app-2\"}[5m])), 1e-9) * 100",
      0,
      1,
      "up",
      true
    ],
    "dist-app-2|ingest.p95": [
      "histogram_quantile(0.95, sum by (le) (rate(http_server_requests_seconds_bucket{host=\"dist-app-2\",uri=\"/api/v1/logs\",method=\"POST\",status=\"200\"}[5m])))",
      1,
      5,
      "up",
      false
    ],
    "dist-app-2|ingest.restart": [
      "(sum(resets(process_uptime_seconds{host=\"dist-app-2\",job=\"oht-backend\",role=~\"ingest|all\"}[10m]))) or vector(0)",
      1,
      null,
      "up",
      false
    ],
    "dist-app-2|ingest.errlog": [
      "(sum(increase(logback_events_total{host=\"dist-app-2\",job=\"oht-backend\",level=\"error\",role=~\"ingest|all\"}[10m]))) or vector(0)",
      1,
      null,
      "up",
      false
    ],
    "dist-app-2|kafka.coverage": [
      "((count((up{host=\"dist-app-2\",job=\"kafka\"} or up{host=\"dist-app-2\",job=\"oht-backend\",role=~\"store|all\"})) - sum((up{host=\"dist-app-2\",job=\"kafka\"} or up{host=\"dist-app-2\",job=\"oht-backend\",role=~\"store|all\"})) > bool 0) + (sum((up{host=\"dist-app-2\",job=\"kafka\"} or up{host=\"dist-app-2\",job=\"oht-backend\",role=~\"store|all\"})) == bool 0))",
      1,
      2,
      "up",
      false
    ],
    "dist-app-2|kafka.oldest": [
      "max(oht_queue_oldest_unprocessed_seconds{host=\"dist-app-2\"} == oht_queue_oldest_unprocessed_seconds{host=\"dist-app-2\"})",
      60,
      300,
      "up",
      false
    ],
    "dist-app-2|kafka.laggrowth": [
      "max(deriv(oht_queue_lag{host=\"dist-app-2\"}[10m]))",
      1000,
      null,
      "up",
      false
    ],
    "dist-app-2|kafka.draineta": [
      "(((sum(kafka_consumergroup_lag_sum{host=\"dist-app-2\",consumergroup=\"oht-store-v1\",topic=\"oht.logs.v1\"}) or max(oht_queue_lag{host=\"dist-app-2\"} == oht_queue_lag{host=\"dist-app-2\"}))) / (-max(deriv(oht_queue_lag{host=\"dist-app-2\"}[5m])) > 0)) and on() ((sum(kafka_consumergroup_lag_sum{host=\"dist-app-2\",consumergroup=\"oht-store-v1\",topic=\"oht.logs.v1\"}) or max(oht_queue_lag{host=\"dist-app-2\"} == oht_queue_lag{host=\"dist-app-2\"})) > 1000000)",
      600,
      1800,
      "up",
      false
    ],
    "dist-app-2|kafka.isr": [
      "max(oht_queue_partitions_under_min_isr{host=\"dist-app-2\"}) + max(oht_queue_partitions_offline{host=\"dist-app-2\"})",
      null,
      1,
      "up",
      false
    ],
    "dist-app-2|kafka.underrep": [
      "max(oht_queue_partitions_under_replicated{host=\"dist-app-2\"})",
      1,
      null,
      "up",
      false
    ],
    "dist-app-2|kafka.noconsumer": [
      "(max(kafka_consumergroup_members{host=\"dist-app-2\",consumergroup=\"oht-store-v1\"}) or max(oht_queue_consumers{host=\"dist-app-2\"}))",
      null,
      0,
      "down",
      false
    ],
    "dist-app-2|kafka.retention": [
      "(max(increase(oht_queue_retention_lost_total{host=\"dist-app-2\"}[10m]))) or vector(0)",
      null,
      1,
      "up",
      false
    ],
    "dist-app-2|store.coverage": [
      "((count(up{host=\"dist-app-2\",job=\"oht-backend\",role=~\"store|all\"}) - sum(up{host=\"dist-app-2\",job=\"oht-backend\",role=~\"store|all\"}) > bool 0) + (sum(up{host=\"dist-app-2\",job=\"oht-backend\",role=~\"store|all\"}) == bool 0))",
      1,
      2,
      "up",
      false
    ],
    "dist-app-2|store.saturated": [
      "min_over_time((((max(oht_store_writers_busy{host=\"dist-app-2\",role=~\"store|all\"}) / max(oht_store_insert_capacity{host=\"dist-app-2\",role=~\"store|all\"}) * 100) or (sum(rate(oht_store_insert_seconds_sum{host=\"dist-app-2\",role=~\"store|all\"}[1m])) / (sum(oht_pipeline_workers{host=\"dist-app-2\",role=~\"store|all\"}) or count(kafka_consumer_poll_idle_ratio_avg{host=\"dist-app-2\",role=~\"store|all\"})) * 100)))[3m:30s]) and on() ((sum(kafka_consumergroup_lag_sum{host=\"dist-app-2\",consumergroup=\"oht-store-v1\",topic=\"oht.logs.v1\"}) or max(oht_queue_lag{host=\"dist-app-2\"} == oht_queue_lag{host=\"dist-app-2\"})) > 1000)",
      90,
      97,
      "up",
      false
    ],
    "dist-app-2|store.failed": [
      "(sum(increase(oht_pipeline_batches_total{host=\"dist-app-2\",result=\"store_failed\"}[5m]))) or vector(0)",
      1,
      5,
      "up",
      false
    ],
    "dist-app-2|store.blocked": [
      "(sum(increase(oht_pipeline_batches_total{host=\"dist-app-2\",result=\"quarantine_failed\"}[10m]))) or vector(0)",
      null,
      1,
      "up",
      false
    ],
    "dist-app-2|store.quarantined": [
      "(sum(increase(oht_pipeline_quarantined_total{host=\"dist-app-2\"}[10m]))) or vector(0)",
      1,
      null,
      "up",
      false
    ],
    "dist-app-2|store.unresolved": [
      "max(oht_queue_quarantine_unresolved{host=\"dist-app-2\"} == oht_queue_quarantine_unresolved{host=\"dist-app-2\"})",
      1,
      null,
      "up",
      false
    ],
    "dist-app-2|store.verify": [
      "(sum(increase(oht_store_insert_written_rows_anomaly_total{host=\"dist-app-2\",check=\"mismatch\"}[10m]))) or vector(0)",
      null,
      1,
      "up",
      false
    ],
    "dist-app-2|store.verifymissing": [
      "(sum(increase(oht_store_insert_written_rows_anomaly_total{host=\"dist-app-2\",check=\"missing\"}[10m]))) or vector(0)",
      1,
      null,
      "up",
      false
    ],
    "dist-app-2|store.insertp95": [
      "histogram_quantile(0.95, sum by (le) (rate(oht_store_insert_seconds_bucket{host=\"dist-app-2\"}[5m])))",
      5,
      20,
      "up",
      false
    ],
    "dist-app-2|store.restart": [
      "(sum(resets(process_uptime_seconds{host=\"dist-app-2\",job=\"oht-backend\",role=~\"store|all\"}[10m]))) or vector(0)",
      1,
      null,
      "up",
      false
    ],
    "dist-app-2|store.errlog": [
      "(sum(increase(logback_events_total{host=\"dist-app-2\",job=\"oht-backend\",level=\"error\",role=~\"store|all\"}[10m]))) or vector(0)",
      1,
      null,
      "up",
      false
    ],
    "dist-q|kafka.coverage": [
      "((count((up{host=\"dist-q\",job=\"kafka\"} or up{host=\"dist-q\",job=\"oht-backend\",role=~\"store|all\"})) - sum((up{host=\"dist-q\",job=\"kafka\"} or up{host=\"dist-q\",job=\"oht-backend\",role=~\"store|all\"})) > bool 0) + (sum((up{host=\"dist-q\",job=\"kafka\"} or up{host=\"dist-q\",job=\"oht-backend\",role=~\"store|all\"})) == bool 0))",
      1,
      2,
      "up",
      false
    ],
    "dist-q|kafka.oldest": [
      "max(oht_queue_oldest_unprocessed_seconds{host=\"dist-q\"} == oht_queue_oldest_unprocessed_seconds{host=\"dist-q\"})",
      60,
      300,
      "up",
      false
    ],
    "dist-q|kafka.laggrowth": [
      "max(deriv(oht_queue_lag{host=\"dist-q\"}[10m]))",
      1000,
      null,
      "up",
      false
    ],
    "dist-q|kafka.draineta": [
      "(((sum(kafka_consumergroup_lag_sum{host=\"dist-q\",consumergroup=\"oht-store-v1\",topic=\"oht.logs.v1\"}) or max(oht_queue_lag{host=\"dist-q\"} == oht_queue_lag{host=\"dist-q\"}))) / (-max(deriv(oht_queue_lag{host=\"dist-q\"}[5m])) > 0)) and on() ((sum(kafka_consumergroup_lag_sum{host=\"dist-q\",consumergroup=\"oht-store-v1\",topic=\"oht.logs.v1\"}) or max(oht_queue_lag{host=\"dist-q\"} == oht_queue_lag{host=\"dist-q\"})) > 1000000)",
      600,
      1800,
      "up",
      false
    ],
    "dist-q|kafka.isr": [
      "max(oht_queue_partitions_under_min_isr{host=\"dist-q\"}) + max(oht_queue_partitions_offline{host=\"dist-q\"})",
      null,
      1,
      "up",
      false
    ],
    "dist-q|kafka.underrep": [
      "max(oht_queue_partitions_under_replicated{host=\"dist-q\"})",
      1,
      null,
      "up",
      false
    ],
    "dist-q|kafka.noconsumer": [
      "(max(kafka_consumergroup_members{host=\"dist-q\",consumergroup=\"oht-store-v1\"}) or max(oht_queue_consumers{host=\"dist-q\"}))",
      null,
      0,
      "down",
      false
    ],
    "dist-q|kafka.retention": [
      "(max(increase(oht_queue_retention_lost_total{host=\"dist-q\"}[10m]))) or vector(0)",
      null,
      1,
      "up",
      false
    ],
    "dist-q-2|kafka.coverage": [
      "((count((up{host=\"dist-q-2\",job=\"kafka\"} or up{host=\"dist-q-2\",job=\"oht-backend\",role=~\"store|all\"})) - sum((up{host=\"dist-q-2\",job=\"kafka\"} or up{host=\"dist-q-2\",job=\"oht-backend\",role=~\"store|all\"})) > bool 0) + (sum((up{host=\"dist-q-2\",job=\"kafka\"} or up{host=\"dist-q-2\",job=\"oht-backend\",role=~\"store|all\"})) == bool 0))",
      1,
      2,
      "up",
      false
    ],
    "dist-q-2|kafka.oldest": [
      "max(oht_queue_oldest_unprocessed_seconds{host=\"dist-q-2\"} == oht_queue_oldest_unprocessed_seconds{host=\"dist-q-2\"})",
      60,
      300,
      "up",
      false
    ],
    "dist-q-2|kafka.laggrowth": [
      "max(deriv(oht_queue_lag{host=\"dist-q-2\"}[10m]))",
      1000,
      null,
      "up",
      false
    ],
    "dist-q-2|kafka.draineta": [
      "(((sum(kafka_consumergroup_lag_sum{host=\"dist-q-2\",consumergroup=\"oht-store-v1\",topic=\"oht.logs.v1\"}) or max(oht_queue_lag{host=\"dist-q-2\"} == oht_queue_lag{host=\"dist-q-2\"}))) / (-max(deriv(oht_queue_lag{host=\"dist-q-2\"}[5m])) > 0)) and on() ((sum(kafka_consumergroup_lag_sum{host=\"dist-q-2\",consumergroup=\"oht-store-v1\",topic=\"oht.logs.v1\"}) or max(oht_queue_lag{host=\"dist-q-2\"} == oht_queue_lag{host=\"dist-q-2\"})) > 1000000)",
      600,
      1800,
      "up",
      false
    ],
    "dist-q-2|kafka.isr": [
      "max(oht_queue_partitions_under_min_isr{host=\"dist-q-2\"}) + max(oht_queue_partitions_offline{host=\"dist-q-2\"})",
      null,
      1,
      "up",
      false
    ],
    "dist-q-2|kafka.underrep": [
      "max(oht_queue_partitions_under_replicated{host=\"dist-q-2\"})",
      1,
      null,
      "up",
      false
    ],
    "dist-q-2|kafka.noconsumer": [
      "(max(kafka_consumergroup_members{host=\"dist-q-2\",consumergroup=\"oht-store-v1\"}) or max(oht_queue_consumers{host=\"dist-q-2\"}))",
      null,
      0,
      "down",
      false
    ],
    "dist-q-2|kafka.retention": [
      "(max(increase(oht_queue_retention_lost_total{host=\"dist-q-2\"}[10m]))) or vector(0)",
      null,
      1,
      "up",
      false
    ],
    "dist-d|db.coverage": [
      "((count(up{host=\"dist-d\",job=\"clickhouse\"}) - sum(up{host=\"dist-d\",job=\"clickhouse\"}) > bool 0) + (sum(up{host=\"dist-d\",job=\"clickhouse\"}) == bool 0))",
      1,
      2,
      "up",
      false
    ],
    "dist-d|db.parts": [
      "max(ClickHouseAsyncMetrics_MaxPartCountForPartition{host=\"dist-d\"})",
      300,
      600,
      "up",
      false
    ],
    "dist-d|db.delayed": [
      "(sum(increase(ClickHouseProfileEvents_DelayedInserts{host=\"dist-d\"}[5m]))) or vector(0)",
      1,
      null,
      "up",
      false
    ],
    "dist-d|db.rejected": [
      "(sum(increase(ClickHouseProfileEvents_RejectedInserts{host=\"dist-d\"}[5m]))) or vector(0)",
      null,
      1,
      "up",
      false
    ],
    "dist-d|db.failedinsert": [
      "(sum(increase(ClickHouseProfileEvents_FailedInsertQuery{host=\"dist-d\"}[5m]))) or vector(0)",
      null,
      1,
      "up",
      false
    ],
    "dist-d|db.restart": [
      "(sum(resets(ClickHouseAsyncMetrics_Uptime{host=\"dist-d\"}[10m]))) or vector(0)",
      1,
      null,
      "up",
      false
    ],
    "dist-d|db.disk": [
      "min(ClickHouseAsyncMetrics_FilesystemMainPathAvailableBytes{host=\"dist-d\"} / ClickHouseAsyncMetrics_FilesystemMainPathTotalBytes{host=\"dist-d\"}) * 100",
      30,
      15,
      "down",
      false
    ],
    "dist-d|db.memory": [
      "max(ClickHouseMetrics_MemoryTracking{host=\"dist-d\"} / ((ClickHouseAsyncMetrics_CGroupMemoryTotal{host=\"dist-d\"} > 0) or ClickHouseAsyncMetrics_OSMemoryTotal{host=\"dist-d\"})) * 100",
      70,
      85,
      "up",
      false
    ]
  }
};
