-- SRV-213: the store worker already parsed data_input, so it may send these 13 values itself. Each MATERIALIZED
-- column becomes a DEFAULT with the same expression: an INSERT that omits it (Java store worker) is computed by
-- ClickHouse exactly as before, an INSERT that sends it (Rust store worker) stores the sent value.
-- Metadata only: existing parts are not rewritten. Types, codecs, indexes and alarm_code are unchanged.
ALTER TABLE oht.logs_v2
    MODIFY COLUMN raw_bytes UInt64 DEFAULT length(raw_input),
    MODIFY COLUMN logger LowCardinality(String) DEFAULT if(match(basename(source), '^[A-Z][A-Z0-9_]*_[0-9]{8}_[0-9]{2}\\.jsonl$'), splitByChar('_', basename(source))[1], splitByChar('/', source)[-2]),
    MODIFY COLUMN type LowCardinality(String) DEFAULT concat(event_group, '/', event_name),
    MODIFY COLUMN method LowCardinality(String) DEFAULT JSONExtractString(data_input, 'mth'),
    MODIFY COLUMN result LowCardinality(Nullable(String)) DEFAULT JSONExtract(data_input, 'result', 'Nullable(String)'),
    MODIFY COLUMN is_error UInt8 DEFAULT level IN ('ERROR', 'FATAL') OR JSONExtractString(data_input, 'result') = 'fail',
    MODIFY COLUMN err_text Nullable(String) DEFAULT JSONExtract(data_input, 'err', 'Nullable(String)'),
    MODIFY COLUMN reason Nullable(String) DEFAULT JSONExtract(data_input, 'reason', 'Nullable(String)'),
    MODIFY COLUMN carrier_id Nullable(String) DEFAULT coalesce(JSONExtract(data_input, 'carrier_id', 'Nullable(String)'), JSONExtract(data_input, 'carrier', 'Nullable(String)')),
    MODIFY COLUMN port_id Nullable(String) DEFAULT JSONExtract(data_input, 'port_id', 'Nullable(String)'),
    MODIFY COLUMN node Nullable(Int32) DEFAULT JSONExtract(data_input, 'node', 'Nullable(Int32)'),
    MODIFY COLUMN alarm_name Nullable(String) DEFAULT JSONExtract(data_input, 'name', 'Nullable(String)'),
    MODIFY COLUMN search_text String DEFAULT arrayStringConcat( arrayMap(x -> JSONExtractString(concat('"', x, '"')), extractAll(data_input, '"((?:[^"\\\\]|\\\\.)*)"\\s*[,}\\]]')), ' ') CODEC(ZSTD(3));

SELECT throwIf(count() != 13, 'SRV-213 precomputed columns must be DEFAULT with the 002 expressions')
FROM system.columns
WHERE database = 'oht' AND table = 'logs_v2' AND default_kind = 'DEFAULT'
  AND name IN ('raw_bytes', 'logger', 'type', 'method', 'result', 'is_error', 'err_text', 'reason',
               'carrier_id', 'port_id', 'node', 'alarm_name', 'search_text');
