-- OPS-809 프로토타입 저장 스키마. ClickHouse 데이터 폴더가 비어 있을 때 한 번 실행된다.
-- 중복 처리: at-least-once로 같은 줄이 여러 번 들어올 수 있다. 정렬 키(device_id, source, offset)가
-- 같은 행은 병합 때 하나로 합쳐지며, 병합 전에도 조회는 FINAL로 논리 1건만 본다(물리 exactly-once 아님).
-- 날짜 파티션 · 압축 코덱 · TTL은 측정 근거가 생긴 뒤 정한다.

CREATE DATABASE IF NOT EXISTS oht;

CREATE TABLE IF NOT EXISTS oht.logs
(
    schema_version     UInt8,
    device_id          LowCardinality(String),
    -- 실행(run) 폴더부터 시작하는 상대 경로. 같은 물리 파일은 항상 같은 문자열.
    source             String,
    -- Fluent Bit Tail이 준 파일 byte 위치(줄 시작). 행 번호 · Kafka offset이 아님.
    `offset`           UInt64,
    log_family         LowCardinality(String),
    log_type           LowCardinality(String),
    -- 에이전트가 줄을 읽은 시각(재전송해도 같은 값).
    collected_at       DateTime64(6, 'UTC'),
    -- 수집 서버가 요청을 받은 시각. 재전송마다 달라질 수 있다.
    received_at        DateTime64(3, 'UTC'),
    -- 원문 time. INVALID 행은 collected_at으로 대체하고 event_time_source로 구분한다.
    event_time         DateTime64(3, 'UTC'),
    event_time_source  LowCardinality(String),
    level              LowCardinality(String),
    event_group        LowCardinality(String),
    event_name         LowCardinality(String),
    -- 원문의 data 객체를 잘라낸 문자열(재직렬화하지 않음). INVALID면 빈 문자열.
    data_json          String,
    parse_status       LowCardinality(String),
    parse_error        String,
    -- 원본 한 줄. 줄 구분자만 제외하고 그대로.
    raw                String,
    -- DB INSERT 시각. 재시도마다 달라지므로 identity에 넣지 않는다.
    stored_at          DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree
ORDER BY (device_id, source, `offset`);
