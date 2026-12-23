-- STO-408: 정상 테이블의 INSERT·병합 메모리를 줄인다. 메타데이터만 바꾸며 기존 part를 다시 쓰지 않는다(mutation 없음).
-- 컬럼 타입·인덱스 10개·정렬 키·무파티션·FINAL 조회 계약은 002 그대로다.
-- 작은 INSERT part는 Compact(컬럼 파일 하나)로 쓰고, 256 MiB를 넘는 병합 결과부터 Wide로 쓴다.
-- 병합 결과 part의 native JSON 동적 경로는 64개까지만 별도 파일로 두고 나머지는 shared data에 둔다.
-- INSERT 시점의 경로 상한(max_dynamic_subcolumns_in_json_type_parsing)은 쿼리 설정이라 LogWriter가 붙인다.
ALTER TABLE oht.logs_v2 MODIFY SETTING
    min_bytes_for_wide_part = 268435456,
    merge_max_dynamic_subcolumns_in_wide_part = 64,
    merge_max_dynamic_subcolumns_in_compact_part = 64;

SELECT throwIf(count() != 1, 'STO-408 logs_v2 storage settings mismatch')
FROM system.tables
WHERE database = 'oht' AND name = 'logs_v2'
  AND position(engine_full, 'min_bytes_for_wide_part = 268435456') > 0
  AND position(engine_full, 'merge_max_dynamic_subcolumns_in_wide_part = 64') > 0
  AND position(engine_full, 'merge_max_dynamic_subcolumns_in_compact_part = 64') > 0;
