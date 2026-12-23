-- Synthetic fixture only. Raw is 512 ASCII bytes; offsets are virtual line byte offsets.
-- Each device/type has its own virtual file. No source file or enterprise data is read.
INSERT INTO oht.logs
(schema_version, device_id, source, offset, log_family, log_type,
 collected_at, received_at, event_time, event_time_source, level,
 event_group, event_name, data_json, parse_status, parse_error, raw)
WITH
    number AS n,
    intDiv(n, {devices:UInt64}) AS seq,
    concat({run:String}, '-', leftPad(toString(n % {devices:UInt64}), 4, '0')) AS device,
    seq % 9 AS kind,
    ['MAIN_A', 'MAIN_B', 'MAIN_C', 'MAIN_D', 'SIDEA', 'SIDEB', 'SIDEC', 'SIDED', 'SIDEE'][kind + 1] AS logger,
    if(kind < 4, 'MainLogger', 'SideLogger') AS family,
    concat({run:String}, '/', device, '/', family, '/',
        if(kind < 4, concat(logger, '/20300101_00_', logger), concat(logger, '_20300101_00')), '.jsonl') AS src,
    {base_ms:Int64} + toInt64(intDiv(n * 86400000, {rows:UInt64})) AS millis,
    fromUnixTimestamp64Milli(millis, 'UTC') AS stamp,
    concat(formatDateTime(stamp, '%Y-%m-%dT%H:%i:%S', 'UTC'), '.',
        leftPad(toString(millis % 1000), 3, '0'), 'Z') AS iso,
    multiIf(seq % 100 < 2, 'ERROR', seq % 100 < 7, 'WARN', 'INFO') AS lvl,
    concat('CARRIER-', leftPad(toString(n % 997), 4, '0')) AS carrier,
    if(seq % 17 = 0, 'synthetic recovery completed', 'synthetic normal operation') AS message,
    concat('{"seq":', toString(n), ',"carrier_id":', toJSONString(carrier),
        ',"core_heat":', toString(30 + seq % 50), ',"message":', toJSONString(message), ',"pad":"') AS data_head,
    concat('{"time":', toJSONString(iso), ',"lvl":', toJSONString(lvl),
        ',"grp":"SYNTHETIC","ev":"LOAD","data":', data_head) AS raw_head,
    substring(repeat(hex(SHA256(toString(n))), 8), 1, 512 - length(raw_head) - 3) AS pad,
    concat(data_head, pad, '"}') AS data_value,
    concat(raw_head, pad, '"}}') AS raw_value
SELECT 1, device, src, intDiv(seq, 9) * 513, family, logger,
       stamp, stamp, stamp, 'raw', lvl, 'SYNTHETIC', 'LOAD', data_value, 'VALID', '', raw_value
FROM numbers({start:UInt64}, {batch:UInt64})
SETTINGS async_insert = 0, max_threads = 2, max_memory_usage = 536870912;
