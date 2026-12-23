package ssafy.a508.logcollector.store;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.querydsl.sql.Configuration;
import com.querydsl.sql.SQLBindings;
import com.querydsl.sql.SQLQueryFactory;

import ssafy.a508.logcollector.store.LogSearchReader.Criteria;
import ssafy.a508.logcollector.store.LogSearchReader.Position;
import ssafy.a508.logcollector.store.query.ClickHouseTemplates;
import ssafy.a508.logcollector.store.query.QLogs;

/** DB 없이 생성 SQL을 본다. 실제 ClickHouse 결과(커서 이어 읽기 · 중복 · 동률)는 docs/impl/DSH-503 result에 기록한다. */
class LogSearchReaderTest {

    private static final Instant FROM = Instant.parse("2030-01-01T00:00:00Z");
    private static final Instant TO = Instant.parse("2030-01-01T01:00:00Z");

    private final LogSearchReader reader = new LogSearchReader(
            new SQLQueryFactory(new Configuration(new ClickHouseTemplates()), () -> null),
            new QLogs("logs", "oht", "logs"),
            new StoreProperties(new StoreProperties.Clickhouse("http://x", "u", "p", "oht", "logs",
                    Duration.ofSeconds(1), Duration.ofSeconds(7))));

    private static Criteria criteria(List<String> levels, boolean desc, Position after) {
        return new Criteria(List.of("TEST-0001", "TEST-0002"), FROM, TO, List.of(), List.of(), levels, desc, 100, after);
    }

    @Test
    void 조건이_없으면_장비_기간만_걸고_목록에는_raw를_읽지_않는다() {
        SQLBindings sql = reader.query(criteria(List.of(), true, null)).getSQL();

        assertThat(sql.getSQL()).isEqualTo("""
                select `logs`.`device_id`, `logs`.`source`, `logs`.`offset`, toUnixTimestamp64Milli(`logs`.`event_time`), \
                `logs`.`event_time_source`, `logs`.`log_family`, `logs`.`log_type`, `logs`.`level`, `logs`.`event_group`, \
                `logs`.`event_name`, `logs`.`parse_status`, `logs`.`parse_error`
                from `oht`.`logs` `logs`
                where `logs`.`device_id` in (?, ?) and `logs`.`event_time` >= fromUnixTimestamp64Milli(?, 'UTC') \
                and `logs`.`event_time` < fromUnixTimestamp64Milli(?, 'UTC')
                order by `logs`.`event_time` desc, `logs`.`device_id` desc, `logs`.`source` desc, `logs`.`offset` desc
                limit ?
                SETTINGS max_execution_time = 7""");
        assertThat(sql.getNullFriendlyBindings())
                .containsExactly("TEST-0001", "TEST-0002", FROM.toEpochMilli(), TO.toEpochMilli(), 101L);
    }

    @Test
    void 장비가_비면_장비_조건_없이_기간만_건다() {
        String sql = reader.query(new Criteria(List.of(), FROM, TO, List.of(), List.of(), List.of(), true, 100, null))
                .getSQL().getSQL();

        assertThat(sql).doesNotContain("`logs`.`device_id` in", "`logs`.`device_id` =")
                .contains("where `logs`.`event_time` >= fromUnixTimestamp64Milli(?, 'UTC') and `logs`.`event_time` < ");
    }

    @Test
    void 고른_조건만_붙는다() {
        String sql = reader.query(new Criteria(List.of("TEST-0001"), FROM, TO, List.of("SideLogger"),
                List.of("SIDEA", "SEQ"), List.of("ERROR"), true, 100, null)).getSQL().getSQL();

        assertThat(sql).contains("`logs`.`log_family` = ?", "`logs`.`log_type` in (?, ?)", "`logs`.`level` = ?");
    }

    @Test
    void 커서는_방향에_맞춰_시각_범위와_네_값_튜플로_이어_간다() {
        Position p = new Position(Instant.parse("2030-01-01T00:30:00Z"), "TEST-0002", "a/b.jsonl", 42);

        SQLBindings desc = reader.query(criteria(List.of(), true, p)).getSQL();
        assertThat(desc.getSQL()).contains("and (`logs`.`event_time` <= fromUnixTimestamp64Milli(?, 'UTC') "
                + "and (`logs`.`event_time`, `logs`.`device_id`, `logs`.`source`, `logs`.`offset`) "
                + "< (fromUnixTimestamp64Milli(?, 'UTC'), ?, ?, ?))");
        assertThat(desc.getNullFriendlyBindings()).containsSubsequence(
                p.eventTime().toEpochMilli(), p.eventTime().toEpochMilli(), "TEST-0002", "a/b.jsonl", 42L);

        String asc = reader.query(criteria(List.of(), false, p)).getSQL().getSQL();
        assertThat(asc).contains("and (`logs`.`event_time` >= fromUnixTimestamp64Milli(?, 'UTC') and (`logs`.`event_time`")
                .contains(") > (fromUnixTimestamp64Milli(?, 'UTC'), ?, ?, ?)")
                .contains("order by `logs`.`event_time` asc, `logs`.`device_id` asc");
    }

    @Test
    void 기준_줄은_정렬_키_세_값으로_찾고_상세라_원문까지_읽는다() {
        SQLBindings sql = reader.anchorQuery("TEST-0001", "a/b.jsonl", 42).getSQL();

        assertThat(sql.getSQL()).contains("toUnixTimestamp64Micro(`logs`.`collected_at`)", "`logs`.`raw`")
                .contains("`logs` `logs`\nwhere `logs`.`device_id` = ? and `logs`.`source` = ? and `logs`.`offset` = ?\n"
                        + "order by `logs`.`stored_at` desc\nlimit ?")
                .doesNotContain("FINAL");
        assertThat(sql.getNullFriendlyBindings()).containsExactly("TEST-0001", "a/b.jsonl", 42L, 1L);
    }

    @Test
    void 요약용_data_json은_페이지_행만_정렬_키_튜플로_다시_찾는다() {
        var items = List.of(
                new LogSearchReader.ListItem("TEST-0001", "a/b.jsonl", 1, FROM, "raw", "F", "T", "INFO", "MOT", "HALT", "VALID", "", ""),
                new LogSearchReader.ListItem("TEST-0002", "a/c.jsonl", 2, FROM, "raw", "F", "T", "INFO", "MOT", "HALT", "VALID", "", ""));
        SQLBindings sql = reader.dataJsonQuery(items).getSQL();

        assertThat(sql.getSQL()).isEqualTo("""
                select `logs`.`device_id`, `logs`.`source`, `logs`.`offset`, `logs`.`data_json`
                from `oht`.`logs` `logs`
                where (`logs`.`device_id`, `logs`.`event_time`, `logs`.`source`, `logs`.`offset`) in \
                ((?, fromUnixTimestamp64Milli(?, 'UTC'), ?, ?), (?, fromUnixTimestamp64Milli(?, 'UTC'), ?, ?))
                SETTINGS max_execution_time = 7""");
        assertThat(sql.getNullFriendlyBindings()).containsExactly("TEST-0001", FROM.toEpochMilli(), "a/b.jsonl", 1L,
                "TEST-0002", FROM.toEpochMilli(), "a/c.jsonl", 2L);
    }

    /** 결정 0055: FINAL 없이 읽은 상위 n행에서 같은 줄의 사본을 한 번만 남기고, 모자라면 LIMIT을 늘려 다시 읽는다. */
    @Test
    void 사본은_앱에서_한_번만_남기고_모자라면_더_읽는다() {
        // 정렬된 물리 행: 2번 줄에 사본이 하나 있다(정렬 키가 같아 붙어 나온다)
        List<Integer> physical = List.of(1, 2, 2, 3, 4, 5);
        List<Integer> asked = new java.util.ArrayList<>();
        java.util.function.IntFunction<List<Integer>> fetch = n -> {
            asked.add(n);
            return physical.subList(0, Math.min(n, physical.size()));
        };
        assertThat(LogReader.onePerLine(3, fetch, x -> x)).containsExactly(1, 2, 3);
        assertThat(asked).containsExactly(3, 4);
        asked.clear();
        assertThat(LogReader.onePerLine(9, fetch, x -> x)).containsExactly(1, 2, 3, 4, 5);
        assertThat(asked).containsExactly(9);
        asked.clear();
        assertThat(LogReader.onePerLine(1, fetch, x -> x)).containsExactly(1);
        assertThat(asked).containsExactly(1);
    }

    @Test
    void 목록은_offset_없이_limit_더하기_1만_읽는다() {
        Criteria c = new Criteria(List.of("TEST-0001"), FROM, TO, List.of(), List.of(), List.of("ERROR"), true, 100, null);
        SQLBindings list = reader.query(c).getSQL();
        assertThat(list.getSQL()).contains("limit ?").doesNotContain("offset ?", "stored_at");
        assertThat(list.getNullFriendlyBindings()).endsWith(101L);
    }
}

