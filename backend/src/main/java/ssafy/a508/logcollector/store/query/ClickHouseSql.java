package ssafy.a508.logcollector.store.query;

import java.time.Duration;
import java.time.Instant;

import com.querydsl.core.QueryFlag.Position;
import com.querydsl.core.types.Expression;
import com.querydsl.core.types.dsl.DateTimeExpression;
import com.querydsl.core.types.dsl.Expressions;
import com.querydsl.core.types.dsl.NumberExpression;
import com.querydsl.sql.SQLQuery;

/** QueryDSL로 표현할 수 없는 ClickHouse 문법을 모은 곳. 조회 쿼리는 여기 것을 써서 빠뜨리지 않게 한다. */
public final class ClickHouseSql {

    private ClickHouseSql() {
    }

    /**
     * 쿼리 단위 실행 시간 상한. 행 수 상한(max_rows_to_read)은 쿼리 조건 캐시가 데워지면 통과될 수 있어
     * 범위 제한은 API 입력 검사가 1차다. 이건 2차 안전장치다.
     */
    public static <T> SQLQuery<T> timeout(SQLQuery<T> query, Duration limit) {
        query.addFlag(Position.END, "\nSETTINGS max_execution_time = " + Math.max(1, limit.toSeconds()));
        return query;
    }

    /** UTC 시각 값. 서버 시간대와 상관없이 같은 순간을 가리키도록 epoch 밀리초로 넘긴다. */
    public static DateTimeExpression<Instant> utc(Instant t) {
        return Expressions.dateTimeTemplate(Instant.class, "fromUnixTimestamp64Milli({0}, 'UTC')", t.toEpochMilli());
    }

    /** DateTime64(3) 컬럼을 epoch 밀리초로 꺼낸다. JDBC 시간대 변환을 거치지 않는다. */
    public static NumberExpression<Long> epochMillis(Expression<Instant> column) {
        return Expressions.numberTemplate(Long.class, "toUnixTimestamp64Milli({0})", column);
    }

    /** DateTime64(6) 컬럼(collected_at)을 epoch 마이크로초로 꺼낸다. */
    public static NumberExpression<Long> epochMicros(Expression<Instant> column) {
        return Expressions.numberTemplate(Long.class, "toUnixTimestamp64Micro({0})", column);
    }
}
