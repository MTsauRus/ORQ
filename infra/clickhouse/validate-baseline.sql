-- 이미 logs가 있는 DB에서도 CREATE IF NOT EXISTS를 무조건 성공으로 기록하지 않는다.
SELECT throwIf(count() != 1, 'STO-401 baseline requires unpartitioned ReplacingMergeTree with stable identity key')
FROM system.tables
WHERE database = 'oht' AND name = 'logs'
  AND engine = 'ReplacingMergeTree'
  AND partition_key = ''
  AND replaceAll(sorting_key, ' ', '') = 'device_id,source,offset';

SELECT throwIf(arraySort(groupArray((name, type))) != arraySort([
    ('schema_version', 'UInt8'),
    ('device_id', 'LowCardinality(String)'),
    ('source', 'String'),
    ('offset', 'UInt64'),
    ('log_family', 'LowCardinality(String)'),
    ('log_type', 'LowCardinality(String)'),
    ('collected_at', 'DateTime64(6, \'UTC\')'),
    ('received_at', 'DateTime64(3, \'UTC\')'),
    ('event_time', 'DateTime64(3, \'UTC\')'),
    ('event_time_source', 'LowCardinality(String)'),
    ('level', 'LowCardinality(String)'),
    ('event_group', 'LowCardinality(String)'),
    ('event_name', 'LowCardinality(String)'),
    ('data_json', 'String'),
    ('parse_status', 'LowCardinality(String)'),
    ('parse_error', 'String'),
    ('raw', 'String'),
    ('stored_at', 'DateTime64(3, \'UTC\')')
]), 'STO-401 baseline column contract mismatch')
FROM system.columns WHERE database = 'oht' AND table = 'logs';
