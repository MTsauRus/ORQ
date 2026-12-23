-- DSH-501: 검색 · live tail이 인덱스 없이 기간 전체를 읽던 두 조건에 skip index를 더한다.
--   level_set : POST 검색의 levels 필터(level IN [...]). 그래뉼 안에 없는 level 값이면 건너뛴다. ERROR · FATAL만
--               찾을 때는 검색 코드가 is_error = 1(err_minmax)도 함께 붙인다. INFO처럼 거의 모든 그래뉼에 있는 값은
--               건너뛸 것이 없어 효과가 없다.
--   st_minmax : live tail(LogStreamController → LogContentSearchReader.recent)의 stored_at >= now - 10초.
--               최근에 저장된 part 밖의 그래뉼을 건너뛴다.
-- 새 part는 INSERT · 병합 때 인덱스가 생긴다. 기존 part는 MATERIALIZE INDEX가 백그라운드 mutation으로 채우며
-- (level · stored_at 두 컬럼만 읽는다), 끝나기 전 part는 인덱스 없이 지금처럼 읽는다. 결과는 같다.
-- 007(STO-402)과 독립이다. 파일 이름 순서로 적용되며 007이 나중에 들어와도 migrate.sh는 기록 없는 파일을 적용한다.
ALTER TABLE oht.logs_v2 ADD INDEX IF NOT EXISTS level_set level TYPE set(16) GRANULARITY 1;
ALTER TABLE oht.logs_v2 ADD INDEX IF NOT EXISTS st_minmax stored_at TYPE minmax GRANULARITY 1;
ALTER TABLE oht.logs_v2 MATERIALIZE INDEX level_set;
ALTER TABLE oht.logs_v2 MATERIALIZE INDEX st_minmax;

SELECT throwIf(count() != 2, 'DSH-501 logs_v2 level_set / st_minmax index mismatch')
FROM system.data_skipping_indices
WHERE database = 'oht' AND table = 'logs_v2'
  AND ((name = 'level_set' AND type = 'set' AND expr = 'level')
    OR (name = 'st_minmax' AND type = 'minmax' AND expr = 'stored_at'));
