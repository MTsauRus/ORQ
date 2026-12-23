package ssafy.a508.logcollector.store.query;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;

import org.junit.jupiter.api.Test;

import com.querydsl.sql.Configuration;
import com.querydsl.sql.SQLBindings;
import com.querydsl.sql.SQLQuery;
import com.querydsl.sql.SQLQueryFactory;

/** DB 없이 생성 SQL만 본다. 실제 ClickHouse에서의 결과 비교는 docs/impl/DSH-503 result에 기록한다. */
class ClickHouseSqlTest {

    private final SQLQueryFactory factory = new SQLQueryFactory(new Configuration(new ClickHouseTemplates()), () -> null);
    private final QLogs l = new QLogs("logs", "oht", "logs");

    @Test
    void 스키마와_식별자를_백틱으로_감싸고_SETTINGS를_제자리에_붙인다() {
        SQLQuery<Long> q = factory.select(l.offset).from(l).where(l.deviceId.eq("TEST-0001")).limit(10);
        ClickHouseSql.timeout(q, Duration.ofSeconds(10));

        // 결정 0055: FINAL을 붙이지 않는다(사본은 LogReader.onePerLine이 앱에서 거른다)
        assertThat(q.getSQL().getSQL()).isEqualTo("""
                select `logs`.`offset`
                from `oht`.`logs` `logs`
                where `logs`.`device_id` = ?
                limit ?
                SETTINGS max_execution_time = 10""");
    }

    @Test
    void 시각은_epoch_밀리초_파라미터로_넘기고_꺼낸다() {
        Instant t = Instant.parse("2030-01-01T00:00:00.007Z");
        SQLQuery<Long> q = factory.select(ClickHouseSql.epochMillis(l.eventTime)).from(l)
                .where(l.eventTime.goe(ClickHouseSql.utc(t)));
        SQLBindings sql = q.getSQL();

        assertThat(sql.getSQL()).contains("select toUnixTimestamp64Milli(`logs`.`event_time`)")
                .contains("`logs`.`event_time` >= fromUnixTimestamp64Milli(?, 'UTC')");
        assertThat(sql.getNullFriendlyBindings()).containsExactly(1893456000007L);
    }

    @Test
    void LIKE에_escape_절을_붙이지_않고_값의_와일드카드는_이스케이프한다() {
        SQLBindings sql = factory.select(l.offset).from(l).where(l.eventName.contains("A_1%")).getSQL();

        assertThat(sql.getSQL()).endsWith("where `logs`.`event_name` like ?").doesNotContain("escape");
        assertThat(sql.getNullFriendlyBindings()).containsExactly("%A\\_1\\%%");
    }

    @Test
    void 사용자_값은_SQL_문자열에_섞이지_않고_파라미터로만_남는다() {
        SQLBindings sql = factory.select(l.offset).from(l).where(l.deviceId.eq("X' OR '1'='1")).getSQL();

        assertThat(sql.getSQL()).doesNotContain("OR '1'");
        assertThat(sql.getNullFriendlyBindings()).containsExactly("X' OR '1'='1");
    }
}
