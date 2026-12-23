-- STO-412 (결정 0049): 정상 logs_v2 정렬 키를 (device_id, source, offset) → (device_id, event_time, source, offset)로 바꾼다.
-- 장비 안에서 시간순이 되어 "기간 안 최신 N건" 검색이 장비마다 최신 그래뉼부터 읽는다. 장비 1대 검색은 기본 키 앞자리
-- device_id로 그대로 찾는다. 시각 없이 (device_id, source, offset)으로 한 줄을 찾는 조회(상세 · 앞뒤 로그 기준 줄 · 목록 본문)는
-- 새 인덱스 src_bf(source bloom filter)로 그 파일의 시간대 그래뉼만 읽는다(파일은 시간당 하나). DSH-525 집계는
-- LogStatsReader가 새 키 순서(device_id, event_time, source, offset)로 묶는다(같은 MR).
-- 같은 줄 중복 접기: 정상 테이블 event_time은 원문 time 그대로이고(INVALID 줄은 log_failures) 바뀌지 않는다(사용자 결정).
-- 같은 줄이면 같은 정렬 키라 ReplacingMergeTree 병합 · FINAL이 계속 하나로 접는다.
-- ClickHouse는 기존 테이블의 정렬 키를 바꿀 수 없다. 같은 컬럼 · 코덱 · 인덱스로 새 테이블을 만들어 이름을 맞바꾼다.
-- 데이터가 있는 DB에서는 첫 문장에서 멈춘다(아무것도 바꾸지 않음). 그런 DB는 infra/clickhouse/README.md의 이관 절차를 따른다.
-- 실행 전 store(저장 워커)를 멈춘다: 바꾸는 순간의 INSERT가 사라지지 않게. 멈춘 동안 로그는 Kafka에 쌓인다.
SELECT throwIf((SELECT count() FROM oht.logs_v2) > 0,
    'STO-412 009: oht.logs_v2 has rows; nothing changed. Follow the copy procedure in infra/clickhouse/README.md');

DROP TABLE IF EXISTS oht.logs_v2_next;

-- AS oht.logs_v2: 컬럼 · DEFAULT · EPHEMERAL · 코덱 · 인덱스 12개를 그대로 가져온다(26.8 확인). 엔진 절의 설정은 다시 적는다.
CREATE TABLE oht.logs_v2_next AS oht.logs_v2
ENGINE = ReplacingMergeTree
ORDER BY (device_id, event_time, source, `offset`)
SETTINGS min_bytes_for_wide_part = 268435456,
         merge_max_dynamic_subcolumns_in_wide_part = 64,
         merge_max_dynamic_subcolumns_in_compact_part = 64,
         non_replicated_deduplication_window = 10000;

-- 시각 없이 한 줄을 찾는 조회용. 그래뉼 하나에 같은 장비의 파일 몇 개뿐이라 bloom filter가 다른 시간대를 건너뛴다.
ALTER TABLE oht.logs_v2_next ADD INDEX src_bf source TYPE bloom_filter(0.01) GRANULARITY 1;

EXCHANGE TABLES oht.logs_v2 AND oht.logs_v2_next;

DROP TABLE oht.logs_v2_next;

SELECT throwIf(count() != 1, 'STO-412 009 logs_v2 sorting key or settings mismatch')
FROM system.tables
WHERE database = 'oht' AND name = 'logs_v2'
  AND sorting_key = 'device_id, event_time, source, offset'
  AND partition_key = ''
  AND position(engine_full, 'non_replicated_deduplication_window = 10000') > 0
  AND position(engine_full, 'min_bytes_for_wide_part = 268435456') > 0;

SELECT throwIf(count() != 13, 'STO-412 009 logs_v2 index count mismatch')
FROM system.data_skipping_indices
WHERE database = 'oht' AND table = 'logs_v2';
