-- STO-402: 같은 배치를 다시 보낸 INSERT를 ClickHouse가 버리게 한다. 메타데이터만 바꾸며 기존 part를 다시 쓰지 않는다.
-- 저장 워커(Java · Rust)는 INSERT마다 Kafka 위치로 만든 insert_deduplication_token(테이블별)을 붙인다. 같은 배치의
-- 재시도(시간 초과 · 두 번째 테이블 실패)는 같은 토큰이라 이미 들어간 블록이 버려진다. 재시작 · 리밸런스 뒤 재수신은
-- 배치 경계가 달라 막지 못하며 병합과 FINAL 조회가 그대로 접는다.
-- 창(최근 INSERT 블록 수)은 재시도 사이에 들어오는 INSERT 수보다 커야 한다.
-- 주의: 창이 켜지면 토큰 없는 INSERT도 같은 내용 블록을 버린다(내용 해시). 같은 블록을 일부러 두 번 넣는 적재 도구는
-- insert_deduplicate=0 또는 서로 다른 insert_deduplication_token을 써야 한다.
ALTER TABLE oht.logs_v2 MODIFY SETTING non_replicated_deduplication_window = 10000;
ALTER TABLE oht.log_failures MODIFY SETTING non_replicated_deduplication_window = 10000;

SELECT throwIf(count() != 2, 'STO-402 insert dedup window mismatch')
FROM system.tables
WHERE database = 'oht' AND name IN ('logs_v2', 'log_failures')
  AND position(engine_full, 'non_replicated_deduplication_window = 10000') > 0;
