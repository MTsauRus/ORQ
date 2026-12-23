-- DSH-505 규모 시험(가짜 줄): 장비 2,000대 × 초당 10줄 × 60분 = 7,200만 행.
-- 장비 번호 %50 = 0 은 10분 전부터 무수신, %7 = 0 은 가끔 ERROR, %3 = 0 은 가끔 WARN.
CREATE TABLE oht.logs_scale AS oht.logs;
INSERT INTO oht.logs_scale (schema_version, device_id, source, `offset`, log_family, log_type, collected_at, received_at, event_time, event_time_source, level, event_group, event_name, data_json, parse_status, parse_error, raw)
WITH now64(3) AS base
SELECT 1, concat('S-', leftPad(toString(d), 4, '0')), concat('S-', leftPad(toString(d), 4, '0'), '/FAKE/SIDEA_', toString(k div 36000), '.jsonl'), k * 64,
       'SideLogger', 'SIDEA', toDateTime64(t, 6, 'UTC'), t, t, 'raw',
       multiIf(d % 7 = 0 AND k % 600 = 0, 'ERROR', d % 3 = 0 AND k % 300 = 0, 'WARN', 'INFO'), 'DEV', 'NOTES', '{"mth":"Fake"}', 'VALID', '', '{"f":1}'
FROM (SELECT number % 2000 AS d, intDiv(number, 2000) AS k, base - toIntervalMillisecond(intDiv(number, 2000) * 100) AS t FROM numbers(72000000))
WHERE NOT (d % 50 = 0 AND k < 6000)
SETTINGS max_insert_threads = 4;
