-- STO-410: search_text 부분 일치 인덱스를 ngrams(3)에서 ngrams(2)로 바꾼다. 2글자 검색어도 인덱스로 후보를 줄인다.
-- 한 컬럼에는 text 인덱스를 하나만 둘 수 있어 st_ng3를 지우고 st_ng2를 만든다. 검색 SQL(escape한 LIKE)은 그대로다.
-- 기존 part의 인덱스는 MATERIALIZE INDEX가 백그라운드 mutation으로 다시 만든다. 끝나기 전 part는 LIKE를 전체 읽기로 평가한다.
ALTER TABLE oht.logs_v2 DROP INDEX IF EXISTS st_ng3;
ALTER TABLE oht.logs_v2 ADD INDEX IF NOT EXISTS st_ng2 search_text TYPE text(tokenizer = ngrams(2));
ALTER TABLE oht.logs_v2 MATERIALIZE INDEX st_ng2;

SELECT throwIf(count() != 1, 'STO-410 search_text index must be st_ng2 ngrams(2)')
FROM system.data_skipping_indices
WHERE database = 'oht' AND table = 'logs_v2' AND name = 'st_ng2' AND expr = 'search_text'
  AND type_full = 'text(tokenizer = ngrams(2))';

SELECT throwIf(arraySort(groupArray(name)) != arraySort([
    'st_ng2', 'err_ngrams', 'rsn_ngrams', 'method_eq', 'carrier_ng', 'port_ng',
    'et_minmax', 'err_minmax', 'alarm_minmax', 'type_set']), 'STO-410 index contract mismatch')
FROM system.data_skipping_indices WHERE database = 'oht' AND table = 'logs_v2';
