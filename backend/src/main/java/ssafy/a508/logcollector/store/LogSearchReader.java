package ssafy.a508.logcollector.store;

import static ssafy.a508.logcollector.store.query.ClickHouseSql.epochMicros;
import static ssafy.a508.logcollector.store.query.ClickHouseSql.epochMillis;
import static ssafy.a508.logcollector.store.query.ClickHouseSql.timeout;
import static ssafy.a508.logcollector.store.query.ClickHouseSql.utc;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.springframework.stereotype.Component;
import org.springframework.beans.factory.annotation.Autowired;

import com.querydsl.core.BooleanBuilder;
import com.querydsl.core.Tuple;
import com.querydsl.core.types.Order;
import com.querydsl.core.types.OrderSpecifier;
import com.querydsl.core.types.dsl.BooleanExpression;
import com.querydsl.core.types.dsl.DateTimeExpression;
import com.querydsl.core.types.dsl.Expressions;
import com.querydsl.core.types.dsl.NumberExpression;
import com.querydsl.sql.SQLQuery;
import com.querydsl.sql.SQLQueryFactory;

import ssafy.a508.logcollector.role.ApiRole;
import ssafy.a508.logcollector.store.query.QLogs;

/**
 * DSH-503 조건 목록. 여러 장비 · 기간 · 분류 · 레벨을 조합하고 커서로 페이지를 넘긴다.
 * 정렬은 (event_time, device_id, source, offset)이라 같은 밀리초 · 여러 장비가 섞여도 순서가 매번 같다.
 * FINAL 없이 읽고(결정 0055) 재전송된 물리 사본은 {@link LogReader#onePerLine}이 한 번만 남긴다.
 * 목록이라 raw · data_json은 읽지 않는다.
 * 앞뒤 보기는 선택한 줄을 커서로 삼아 같은 목록 쿼리를 양쪽으로 한 번씩 실행한다.
 * 목록의 summary(화면 표시용 요약)는 LIMIT까지 끝난 페이지 행만 정렬 키로 다시 찾아 data_json을 읽어 만든다.
 * 목록 쿼리에 data_json을 넣으면 조건에 걸린 모든 행의 data_json을 읽는다.
 */
@Component
@ApiRole
public class LogSearchReader {

    private final SQLQueryFactory factory;
    private final QLogs l;
    private final Duration queryTimeout;
    private final NumberExpression<Long> eventMs;
    private final NumberExpression<Long> collectedUs;
    private final NumberExpression<Long> receivedMs;
    private final NumberExpression<Long> storedMs;
    private LogReader bodyReader;

    @Autowired
    public LogSearchReader(SQLQueryFactory factory, QLogs logsTable, StoreProperties props, LogReader bodyReader) {
        this(factory, logsTable, props);
        this.bodyReader = bodyReader;
    }

    public LogSearchReader(SQLQueryFactory factory, QLogs logsTable, StoreProperties props) {
        this.factory = factory;
        this.l = logsTable;
        this.queryTimeout = props.clickhouse().queryTimeout();
        this.eventMs = epochMillis(l.eventTime);
        this.collectedUs = epochMicros(l.collectedAt);
        this.receivedMs = epochMillis(l.receivedAt);
        this.storedMs = epochMillis(l.storedAt);
    }

    public Page search(Criteria c) {
        List<Tuple> rows;
        try {
            rows = LogReader.onePerLine(c.limit() + 1, n -> query(c, n).fetch(),
                    t -> rowKey(t.get(l.deviceId), t.get(l.source), t.get(l.offset)));
        } catch (RuntimeException e) {
            throw StoreException.of("query", e);
        }
        // limit + 1건을 읽어 다음 페이지가 있는지 안다. 빈 페이지를 한 번 더 부르지 않게 한다.
        List<ListItem> items = rows.stream().limit(c.limit()).map(this::toItem).toList();
        Position next = rows.size() > c.limit() ? position(items.getLast()) : null;
        return new Page(withSummaries(items), next);
    }

    /** 페이지 행의 data_json만 읽어 요약을 붙인다. 저장된 값은 바꾸지 않는다. */
    private List<ListItem> withSummaries(List<ListItem> items) {
        if (items.isEmpty()) {
            return items;
        }
        Map<String, String> dataJson = new HashMap<>();
        try {
            for (Tuple t : dataJsonQuery(items).fetch()) {
                dataJson.put(rowKey(t.get(l.deviceId), t.get(l.source), t.get(l.offset)), t.get(l.dataJson));
            }
        } catch (RuntimeException e) {
            throw StoreException.of("query", e);
        }
        return items.stream().map(i -> i.withSummary(EventSummary.of(i.eventGroup(), i.eventName(),
                dataJson.get(rowKey(i.deviceId(), i.source(), i.offset()))))).toList();
    }

    /**
     * 페이지 행을 정렬 키 네 값(device_id, event_time, source, offset, migration 009) 튜플로 찾아 그 그래뉼만 읽는다.
     * FINAL 없이 읽으므로 사본이 함께 올 수 있지만 같은 줄은 내용이 같아 맵에 한 번만 남는다(결정 0055).
     */
    SQLQuery<Tuple> dataJsonQuery(List<ListItem> items) {
        StringBuilder tpl = new StringBuilder("({0}, {1}, {2}, {3}) in (");
        List<Object> args = new ArrayList<>(List.of(l.deviceId, l.eventTime, l.source, l.offset));
        for (ListItem i : items) {
            int n = args.size();
            tpl.append(n == 4 ? "" : ", ").append("({").append(n).append("}, fromUnixTimestamp64Milli({").append(n + 1)
                    .append("}, 'UTC'), {").append(n + 2).append("}, {").append(n + 3).append("})");
            args.add(i.deviceId());
            args.add(i.eventTime().toEpochMilli());
            args.add(i.source());
            args.add(i.offset());
        }
        tpl.append(')');
        SQLQuery<Tuple> q = factory.select(l.deviceId, l.source, l.offset, l.dataJson).from(l)
                .where(Expressions.booleanTemplate(tpl.toString(), args.toArray()));
        return timeout(q, queryTimeout);
    }

    private static String rowKey(String deviceId, String source, long offset) {
        return deviceId + '\u0000' + source + '\u0000' + offset;
    }

    /**
     * 선택한 줄과 같은 장비의 앞 before건 · 뒤 after건. 기준 줄이 없으면 null.
     * 앞뒤 목록은 기준 시각 ±window 안에서만 찾는다(정렬 키 device_id → event_time이라 그 범위만 읽는다, migration 009).
     */
    public Context context(String deviceId, String source, long offset, int before, int after, Duration window) {
        Detail anchor = anchor(deviceId, source, offset);
        if (anchor == null) {
            return null;
        }
        ListItem a = anchor.item();
        Position at = position(a);
        Page older = before == 0 ? new Page(List.of(), null)
                : search(new Criteria(List.of(deviceId), a.eventTime().minus(window), a.eventTime().plusMillis(1),
                        List.of(), List.of(), List.of(), true, before, at));
        Page newer = after == 0 ? new Page(List.of(), null)
                : search(new Criteria(List.of(deviceId), a.eventTime(), a.eventTime().plus(window),
                        List.of(), List.of(), List.of(), false, after, at));
        List<ListItem> olderAscending = new ArrayList<>(older.items());
        Collections.reverse(olderAscending);
        return new Context(anchor, olderAscending, newer.items(), older.next() != null, newer.next() != null);
    }

    Detail anchor(String deviceId, String source, long offset) {
        Tuple t;
        try {
            t = anchorQuery(deviceId, source, offset).fetchFirst();
        } catch (RuntimeException e) {
            throw StoreException.of("query", e);
        }
        if (t == null) {
            return null;
        }
        long us = t.get(collectedUs);
        ListItem item = toItem(t);
        LogBodyCodec.Decoded body = bodyReader == null ? null : bodyReader.detailBody(deviceId, source, offset);
        return new Detail(item.withSummary(EventSummary.of(item.eventGroup(), item.eventName(), t.get(l.dataJson))),
                Instant.ofEpochSecond(Math.floorDiv(us, 1_000_000L), Math.floorMod(us, 1_000_000L) * 1000L),
                Instant.ofEpochMilli(t.get(receivedMs)), Instant.ofEpochMilli(t.get(storedMs)),
                body == null ? t.get(l.dataJson) : body.data().toString(), body == null ? t.get(l.raw) : body.raw());
    }

    /**
     * device_id(기본 키 앞자리) + source bloom filter(src_bf)로 그 파일 시간대의 그래뉼만 읽어 한 줄을 찾는다.
     * FINAL 대신 가장 늦게 저장된 사본 하나(결정 0055).
     */
    SQLQuery<Tuple> anchorQuery(String deviceId, String source, long offset) {
        SQLQuery<Tuple> q = factory
                .select(l.deviceId, l.source, l.offset, eventMs, l.eventTimeSource, l.logFamily, l.logType,
                        l.level, l.eventGroup, l.eventName, l.parseStatus, l.parseError,
                        collectedUs, receivedMs, storedMs, l.dataJson, l.raw)
                .from(l)
                .where(l.deviceId.eq(deviceId), l.source.eq(source), l.offset.eq(offset))
                .orderBy(l.storedAt.desc())
                .limit(1);
        return timeout(q, queryTimeout);
    }

    SQLQuery<Tuple> query(Criteria c) {
        return query(c, c.limit() + 1);
    }

    /** 상위 {@code fetch}행. FINAL 없이 읽으므로 사본이 섞일 수 있다 — {@link #search}가 거른다. */
    SQLQuery<Tuple> query(Criteria c, int fetch) {
        Order dir = c.descending() ? Order.DESC : Order.ASC;
        SQLQuery<Tuple> q = factory
                .select(l.deviceId, l.source, l.offset, eventMs, l.eventTimeSource, l.logFamily, l.logType,
                        l.level, l.eventGroup, l.eventName, l.parseStatus, l.parseError)
                .from(l)
                .where(conditions(c, true))
                .orderBy(new OrderSpecifier<>(dir, l.eventTime), new OrderSpecifier<>(dir, l.deviceId),
                        new OrderSpecifier<>(dir, l.source), new OrderSpecifier<>(dir, l.offset))
                .limit(fetch);
        return timeout(q, queryTimeout);
    }

    private BooleanBuilder conditions(Criteria c, boolean withCursor) {
        BooleanBuilder where = new BooleanBuilder();
        if (!c.deviceIds().isEmpty()) {
            where.and(l.deviceId.in(c.deviceIds()));
        }
        where.and(l.eventTime.goe(utc(c.from())))
                .and(l.eventTime.lt(utc(c.to())));
        if (!c.logFamilies().isEmpty()) {
            where.and(l.logFamily.in(c.logFamilies()));
        }
        if (!c.logTypes().isEmpty()) {
            where.and(l.logType.in(c.logTypes()));
        }
        if (!c.levels().isEmpty()) {
            where.and(l.level.in(c.levels()));
        }
        if (withCursor && c.after() != null) {
            where.and(after(c.after(), c.descending()));
        }
        return where;
    }

    /** 커서 다음 행. 시각 조건을 먼저 둬 읽는 범위를 좁히고, 같은 시각 안에서는 네 값 튜플로 이어 간다. */
    private BooleanExpression after(Position p, boolean descending) {
        DateTimeExpression<Instant> t = utc(p.eventTime());
        BooleanExpression bound = descending ? l.eventTime.loe(t) : l.eventTime.goe(t);
        BooleanExpression tuple = Expressions.booleanTemplate(
                "({0}, {1}, {2}, {3}) " + (descending ? "<" : ">") + " ({4}, {5}, {6}, {7})",
                l.eventTime, l.deviceId, l.source, l.offset, t, p.deviceId(), p.source(), p.offset());
        return bound.and(tuple);
    }

    private ListItem toItem(Tuple t) {
        return new ListItem(t.get(l.deviceId), t.get(l.source), t.get(l.offset), Instant.ofEpochMilli(t.get(eventMs)),
                t.get(l.eventTimeSource), t.get(l.logFamily), t.get(l.logType), t.get(l.level), t.get(l.eventGroup),
                t.get(l.eventName), t.get(l.parseStatus), t.get(l.parseError), "");
    }

    private static Position position(ListItem i) {
        return new Position(i.eventTime(), i.deviceId(), i.source(), i.offset());
    }

    /**
     * 검증된 조회 조건. 빈 목록은 그 조건을 걸지 않는다는 뜻이다(deviceIds가 비면 전체 차량).
     * 다음 페이지는 after(커서)로만 잇는다(DSH-501: page 번호 · 전체 건수 방식은 없앰).
     */
    public record Criteria(List<String> deviceIds, Instant from, Instant to, List<String> logFamilies,
                           List<String> logTypes, List<String> levels, boolean descending, int limit,
                           Position after) {
    }

    /** 정렬 순서상 한 행의 위치. 커서의 내용이다. */
    public record Position(Instant eventTime, String deviceId, String source, long offset) {
    }

    /**
     * 목록 한 행. 원문 · data는 앞뒤 보기에서 따로 읽는다. 시각은 UTC Instant.
     * summary는 화면 표시용으로 원본 data 필드를 {@code 키=값}으로 이은 것({@link EventSummary}). 없으면 빈 문자열.
     */
    public record ListItem(String deviceId, String source, long offset, Instant eventTime, String eventTimeSource,
                           String logFamily, String logType, String level, String eventGroup, String eventName,
                           String parseStatus, String parseError, String summary) {

        ListItem withSummary(String s) {
            return new ListItem(deviceId, source, offset, eventTime, eventTimeSource, logFamily, logType, level,
                    eventGroup, eventName, parseStatus, parseError, s);
        }
    }

    /** 상세 보기 한 줄: 목록 필드에 수집 · 수신 · 저장 시각과 data · 원문을 더한다. */
    public record Detail(ListItem item, Instant collectedAt, Instant receivedAt, Instant storedAt, String dataJson,
                         String raw) {
    }

    /** before는 시간순(오래된 것 먼저)으로 뒤집어 둔다. more*는 범위 안에 더 있는지. */
    public record Context(Detail anchor, List<ListItem> before, List<ListItem> after, boolean moreBefore,
                          boolean moreAfter) {
    }

    /** next가 null이면 마지막 페이지. */
    public record Page(List<ListItem> items, Position next) {
    }
}
