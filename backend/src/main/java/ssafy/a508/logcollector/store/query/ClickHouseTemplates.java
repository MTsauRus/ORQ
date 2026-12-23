package ssafy.a508.logcollector.store.query;

import com.querydsl.core.types.Ops;
import com.querydsl.sql.Keywords;
import com.querydsl.sql.SQLTemplates;

/**
 * QueryDSL-SQL에는 ClickHouse 방언이 없어 필요한 만큼만 만든다.
 * <ul>
 * <li>식별자는 항상 백틱으로 감싼다({@code offset}이 예약어). 스키마 이름도 출력한다.</li>
 * <li>LIKE 계열: 기본 방언이 붙이는 {@code escape '\'}를 clickhouse-jdbc가 {@code Missing quote}로 거부한다.
 * ClickHouse는 백슬래시가 기본 이스케이프라 절만 뺀다. {@code contains()} 등의 값 안 % _ \ 는 그대로 이스케이프된다.</li>
 * </ul>
 */
public class ClickHouseTemplates extends SQLTemplates {

    public ClickHouseTemplates() {
        super(Keywords.DEFAULT, "`", '\\', true);
        setPrintSchema(true);
        add(Ops.LIKE, "{0} like {1}");
        add(Ops.STARTS_WITH, "{0} like {1%}");
        add(Ops.STARTS_WITH_IC, "{0l} like {1%%}");
        add(Ops.ENDS_WITH, "{0} like {%1}");
        add(Ops.ENDS_WITH_IC, "{0l} like {%%1}");
        add(Ops.STRING_CONTAINS, "{0} like {%1%}");
        add(Ops.STRING_CONTAINS_IC, "{0l} like {%%1%%}");
    }
}
