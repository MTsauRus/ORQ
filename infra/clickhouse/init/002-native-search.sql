-- STO-403: 정상 로그는 원문을 저장하지 않고 shape + 분리 컬럼 + native JSON으로 복원한다.
-- raw_input/data_input은 INSERT 전용 EPHEMERAL이며 디스크에 저장되지 않는다.
-- 기존 oht.logs와 원본 데이터는 자동 삭제/이관하지 않는다. 전환은 별도 검증 후 수행한다.
CREATE DATABASE IF NOT EXISTS oht;

CREATE TABLE IF NOT EXISTS oht.logs_v2
(
    schema_version UInt8,
    device_id LowCardinality(String),
    source String,
    `offset` UInt64,
    log_family LowCardinality(String),
    log_type LowCardinality(String),
    collected_at DateTime64(6, 'UTC'),
    received_at DateTime64(3, 'UTC'),
    event_time DateTime64(3, 'UTC'),
    event_time_source LowCardinality(String),
    level LowCardinality(String),
    event_group LowCardinality(String),
    event_name LowCardinality(String),
    parse_status LowCardinality(String),
    parse_error String,
    stored_at DateTime64(3, 'UTC') DEFAULT now64(3),

    raw_input String EPHEMERAL,
    -- CREATE TABLE validates defaults; an empty String cannot be cast to native JSON.
    data_input String EPHEMERAL '{}',
    shape LowCardinality(String),
    raw_bytes UInt64 MATERIALIZED length(raw_input),
    logger LowCardinality(String)
        -- 계열 폴더 이름은 보지 않는다. <종류>_<YYYYMMDD>_<HH>.jsonl 이면 파일 이름 앞부분, 아니면 부모 폴더 이름.
        MATERIALIZED if(match(basename(source), '^[A-Z][A-Z0-9_]*_[0-9]{8}_[0-9]{2}\\.jsonl$'),
                        splitByChar('_', basename(source))[1],
                        splitByChar('/', source)[-2]),
    grp LowCardinality(String) ALIAS event_group,
    type LowCardinality(String) MATERIALIZED concat(event_group, '/', event_name),
    method LowCardinality(String) MATERIALIZED JSONExtractString(data_input, 'mth'),
    result LowCardinality(Nullable(String))
        MATERIALIZED JSONExtract(data_input, 'result', 'Nullable(String)'),
    is_error UInt8 MATERIALIZED level IN ('ERROR', 'FATAL')
        OR JSONExtractString(data_input, 'result') = 'fail',
    err_text Nullable(String) MATERIALIZED JSONExtract(data_input, 'err', 'Nullable(String)'),
    reason Nullable(String) MATERIALIZED JSONExtract(data_input, 'reason', 'Nullable(String)'),
    carrier_id Nullable(String)
        MATERIALIZED coalesce(JSONExtract(data_input, 'carrier_id', 'Nullable(String)'),
                              JSONExtract(data_input, 'carrier', 'Nullable(String)')),
    port_id Nullable(String) MATERIALIZED JSONExtract(data_input, 'port_id', 'Nullable(String)'),
    node Nullable(Int32) MATERIALIZED JSONExtract(data_input, 'node', 'Nullable(Int32)'),
    alarm_code Nullable(Int32)
        MATERIALIZED if(event_group = 'ALM' AND event_name = 'ALARM', JSONExtract(data_input, 'code', 'Nullable(Int32)'), NULL),
    alarm_name Nullable(String) MATERIALIZED JSONExtract(data_input, 'name', 'Nullable(String)'),
    -- 문자열 값만 추출한다. 키/숫자/불리언은 제외하며 JSON escape를 해제한다.
    search_text String MATERIALIZED arrayStringConcat(
        arrayMap(x -> JSONExtractString(concat('"', x, '"')),
                 extractAll(data_input, '"((?:[^"\\\\]|\\\\.)*)"\\s*[,}\\]]')), ' ')
        CODEC(ZSTD(3)),
    data JSON(SKIP mth, SKIP result, SKIP err, SKIP reason, SKIP carrier_id, SKIP carrier,
              SKIP port_id, SKIP node, SKIP name)
        MATERIALIZED CAST(data_input AS JSON(SKIP mth, SKIP result, SKIP err, SKIP reason,
              SKIP carrier_id, SKIP carrier, SKIP port_id, SKIP node, SKIP name)),

    -- 조회 코드 전환용 ALIAS. 원문/본문 문자열을 물리적으로 중복 저장하지 않는다.
    -- data_json은 검색 호환용이다. 원래 키 존재 여부/null/숫자 표기는 shape 기반 복원에서 처리한다.
    raw String ALIAS '',
    data_json String ALIAS JSONMergePatch(toJSONString(data), concat(
        '{"mth":', toJSONString(method), ',"result":', ifNull(toJSONString(result), 'null'),
        ',"err":', ifNull(toJSONString(err_text), 'null'), ',"reason":', ifNull(toJSONString(reason), 'null'),
        ',"carrier_id":', ifNull(toJSONString(carrier_id), 'null'), ',"carrier":', ifNull(toJSONString(carrier_id), 'null'),
        ',"port_id":', ifNull(toJSONString(port_id), 'null'), ',"node":', ifNull(toJSONString(node), 'null'),
        ',"name":', ifNull(toJSONString(alarm_name), 'null'), '}')),

    INDEX st_ng3 search_text TYPE text(tokenizer = ngrams(3)),
    INDEX err_ngrams err_text TYPE text(tokenizer = ngrams(2)),
    INDEX rsn_ngrams reason TYPE text(tokenizer = ngrams(2)),
    INDEX method_eq method TYPE text(tokenizer = array),
    INDEX carrier_ng carrier_id TYPE text(tokenizer = ngrams(2)),
    INDEX port_ng port_id TYPE text(tokenizer = ngrams(2)),
    INDEX et_minmax event_time TYPE minmax GRANULARITY 1,
    INDEX err_minmax is_error TYPE minmax GRANULARITY 1,
    INDEX alarm_minmax alarm_code TYPE minmax GRANULARITY 1,
    INDEX type_set type TYPE set(256) GRANULARITY 1
)
ENGINE = ReplacingMergeTree
-- STO-404 §9: 시간/type을 키나 날짜 파티션에 넣으면 재해석된 동일 identity가 중복으로 남는다.
-- 검증된 식별자 키를 유지한다. reference의 압축/기간 조회 성능 수치를 이 구조에 전용하지 않는다.
ORDER BY (device_id, source, `offset`);

-- 파싱/변환/저장 형식 실패만 원문과 이유를 보존한다. DB 장애는 Kafka에서 재시도한다.
CREATE TABLE IF NOT EXISTS oht.log_failures
(
    schema_version UInt8,
    device_id LowCardinality(String),
    source String,
    `offset` UInt64,
    log_family LowCardinality(String),
    log_type LowCardinality(String),
    collected_at DateTime64(6, 'UTC'),
    received_at DateTime64(3, 'UTC'),
    event_time DateTime64(3, 'UTC'),
    event_time_source LowCardinality(String),
    level LowCardinality(String),
    event_group LowCardinality(String),
    event_name LowCardinality(String),
    data_json String,
    parse_status LowCardinality(String),
    parse_error String,
    raw String CODEC(ZSTD(9)),
    stored_at DateTime64(3, 'UTC') DEFAULT now64(3),
    failure_reason LowCardinality(String),
    -- 목록/검색 공통 계약. 깨진 data_json은 보존하되 추출식에는 유효한 JSON만 전달한다.
    failure_data String ALIAS if(isValidJSON(data_json), data_json, '{}'),
    shape String ALIAS '',
    raw_bytes UInt64 MATERIALIZED length(raw),
    logger LowCardinality(String)
        MATERIALIZED if(match(basename(source), '^[A-Z][A-Z0-9_]*_[0-9]{8}_[0-9]{2}\\.jsonl$'),
                        splitByChar('_', basename(source))[1], splitByChar('/', source)[-2]),
    grp LowCardinality(String) ALIAS event_group,
    type LowCardinality(String) MATERIALIZED concat(event_group, '/', event_name),
    method LowCardinality(String) MATERIALIZED JSONExtractString(failure_data, 'mth'),
    result LowCardinality(Nullable(String)) MATERIALIZED JSONExtract(failure_data, 'result', 'Nullable(String)'),
    is_error UInt8 MATERIALIZED level IN ('ERROR', 'FATAL') OR JSONExtractString(failure_data, 'result') = 'fail',
    err_text Nullable(String) MATERIALIZED JSONExtract(failure_data, 'err', 'Nullable(String)'),
    reason Nullable(String) MATERIALIZED JSONExtract(failure_data, 'reason', 'Nullable(String)'),
    carrier_id Nullable(String)
        MATERIALIZED coalesce(JSONExtract(failure_data, 'carrier_id', 'Nullable(String)'),
                              JSONExtract(failure_data, 'carrier', 'Nullable(String)')),
    port_id Nullable(String) MATERIALIZED JSONExtract(failure_data, 'port_id', 'Nullable(String)'),
    node Nullable(Int32) MATERIALIZED JSONExtract(failure_data, 'node', 'Nullable(Int32)'),
    alarm_code Nullable(Int32)
        MATERIALIZED if(event_group = 'ALM' AND event_name = 'ALARM', JSONExtract(failure_data, 'code', 'Nullable(Int32)'), NULL),
    alarm_name Nullable(String) MATERIALIZED JSONExtract(failure_data, 'name', 'Nullable(String)'),
    search_text String MATERIALIZED arrayStringConcat(
        arrayMap(x -> JSONExtractString(concat('"', x, '"')),
                 extractAll(failure_data, '"((?:[^"\\\\]|\\\\.)*)"\\s*[,}\\]]')), ' ')
        CODEC(ZSTD(3)),
    INDEX failure_time_minmax event_time TYPE minmax GRANULARITY 1
)
ENGINE = ReplacingMergeTree
ORDER BY (device_id, source, `offset`);

-- 수동으로 같은 이름의 테이블을 만든 경우도 핵심 저장 계약이 다르면 ledger에 기록하지 않는다.
SELECT throwIf(count() != 2, 'STO-403 requires stable identity ReplacingMergeTree tables')
FROM system.tables
WHERE database = 'oht' AND name IN ('logs_v2', 'log_failures')
  AND engine = 'ReplacingMergeTree' AND partition_key = ''
  AND replaceAll(sorting_key, ' ', '') = 'device_id,source,offset';

SELECT throwIf(count() != 21, 'STO-403 native storage/default column contract mismatch')
FROM system.columns WHERE database = 'oht' AND table = 'logs_v2' AND (
    (name IN ('raw_input', 'data_input') AND type = 'String' AND default_kind = 'EPHEMERAL')
    OR (name IN ('raw', 'data_json') AND type = 'String' AND default_kind = 'ALIAS')
    OR (name = 'grp' AND type = 'LowCardinality(String)' AND default_kind = 'ALIAS')
    OR (name = 'shape' AND type = 'LowCardinality(String)' AND default_kind = '')
    OR (name = 'data' AND startsWith(type, 'JSON(') AND default_kind = 'MATERIALIZED')
    OR (name IN ('raw_bytes', 'logger', 'type', 'method', 'result', 'is_error', 'err_text',
                 'reason', 'carrier_id', 'port_id', 'node', 'alarm_code', 'alarm_name', 'search_text')
        AND default_kind = 'MATERIALIZED')
);

SELECT throwIf(arraySort(groupArray(name)) != arraySort([
    'st_ng3', 'err_ngrams', 'rsn_ngrams', 'method_eq', 'carrier_ng', 'port_ng',
    'et_minmax', 'err_minmax', 'alarm_minmax', 'type_set']), 'STO-403 index contract mismatch')
FROM system.data_skipping_indices WHERE database = 'oht' AND table = 'logs_v2';

SELECT throwIf(count() != 3, 'STO-403 failure raw/body/reason must be physical columns')
FROM system.columns WHERE database = 'oht' AND table = 'log_failures'
  AND name IN ('raw', 'data_json', 'failure_reason') AND default_kind = '';
