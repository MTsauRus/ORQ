-- STO-406: logs_v2 컬럼 압축 코덱. 기본 LZ4 대신 컬럼 성질에 맞는 코덱을 쓴다.
-- 정렬 키 (device_id, source, offset) 안에서 offset·시각은 거의 늘기만 하므로 Delta 뒤 ZSTD(1)로 줄인다.
-- 가장 큰 native JSON data는 ZSTD(3), 나머지는 ZSTD(1)이다. search_text는 002 그대로 ZSTD(3)이다.
-- 결정 0032. 타입·DEFAULT/MATERIALIZED 식·인덱스·정렬 키는 그대로다.
-- 메타데이터만 바꾼다. 기존 part는 다시 쓰지 않고 다음 병합(또는 OPTIMIZE)부터 새 코덱으로 쓴다.
ALTER TABLE oht.logs_v2
    MODIFY COLUMN schema_version CODEC(ZSTD(1)),
    MODIFY COLUMN device_id CODEC(ZSTD(1)),
    MODIFY COLUMN source CODEC(ZSTD(1)),
    MODIFY COLUMN `offset` CODEC(Delta, ZSTD(1)),
    MODIFY COLUMN log_family CODEC(ZSTD(1)),
    MODIFY COLUMN log_type CODEC(ZSTD(1)),
    MODIFY COLUMN collected_at CODEC(Delta, ZSTD(1)),
    MODIFY COLUMN received_at CODEC(Delta, ZSTD(1)),
    MODIFY COLUMN event_time CODEC(Delta, ZSTD(1)),
    MODIFY COLUMN event_time_source CODEC(ZSTD(1)),
    MODIFY COLUMN level CODEC(ZSTD(1)),
    MODIFY COLUMN event_group CODEC(ZSTD(1)),
    MODIFY COLUMN event_name CODEC(ZSTD(1)),
    MODIFY COLUMN parse_status CODEC(ZSTD(1)),
    MODIFY COLUMN parse_error CODEC(ZSTD(1)),
    MODIFY COLUMN stored_at CODEC(ZSTD(1)),
    MODIFY COLUMN shape CODEC(ZSTD(1)),
    MODIFY COLUMN raw_bytes CODEC(T64, ZSTD(1)),
    MODIFY COLUMN logger CODEC(ZSTD(1)),
    MODIFY COLUMN type CODEC(ZSTD(1)),
    MODIFY COLUMN method CODEC(ZSTD(1)),
    MODIFY COLUMN result CODEC(ZSTD(1)),
    MODIFY COLUMN is_error CODEC(ZSTD(1)),
    MODIFY COLUMN err_text CODEC(ZSTD(1)),
    MODIFY COLUMN reason CODEC(ZSTD(1)),
    MODIFY COLUMN carrier_id CODEC(ZSTD(1)),
    MODIFY COLUMN port_id CODEC(ZSTD(1)),
    MODIFY COLUMN node CODEC(ZSTD(1)),
    MODIFY COLUMN alarm_code CODEC(ZSTD(1)),
    MODIFY COLUMN alarm_name CODEC(ZSTD(1)),
    MODIFY COLUMN data CODEC(ZSTD(3));

SELECT throwIf(count() != 32, 'STO-406 logs_v2 column codecs mismatch')
FROM system.columns
WHERE database = 'oht' AND table = 'logs_v2'
  AND compression_codec = multiIf(
        name IN ('offset', 'collected_at', 'received_at', 'event_time'), 'CODEC(Delta(8), ZSTD(1))',
        name = 'raw_bytes', 'CODEC(T64, ZSTD(1))',
        name IN ('data', 'search_text'), 'CODEC(ZSTD(3))',
        'CODEC(ZSTD(1))')
  AND default_kind NOT IN ('ALIAS', 'EPHEMERAL');
