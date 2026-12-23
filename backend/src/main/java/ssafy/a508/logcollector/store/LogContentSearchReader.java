package ssafy.a508.logcollector.store;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.ArrayList;

import org.springframework.stereotype.Component;
import io.micrometer.core.instrument.MeterRegistry;
import ssafy.a508.logcollector.api.LogCursorCodec.Cursor;
import ssafy.a508.logcollector.api.LogSearchQuery;
import ssafy.a508.logcollector.role.ApiRole;
import ssafy.a508.logcollector.store.LogReader.StoredLog;

/** 이전 POST 계약과 SSE 어댑터. 정상 본문은 shape로 복원하고 문자열 검색은 search_text를 쓴다. */
@Component
@ApiRole
public class LogContentSearchReader {
    private static final String COLUMNS = """
            SELECT device_id, source, toInt64(`offset`) AS offset_value, log_family, log_type,
                   toUnixTimestamp64Milli(event_time) AS event_ms, event_time_source,
                   level, event_group, event_name, parse_status, parse_error,
                   toUnixTimestamp64Micro(collected_at) AS collected_us,
                   toUnixTimestamp64Milli(stored_at) AS stored_ms, '' AS data_json, '' AS raw, %s, %s
            FROM %s
            """;
    private final LogReader reader;
    /**
     * 결정 0055: FINAL 없이 읽는다. 검색은 {@link LogReader#onePerLine}으로 같은 줄의 사본을 한 행만 남기고,
     * live tail({@link #recent})의 사본은 LogStreamController가 (device_id, source, offset)으로 거른다.
     */
    private final String columns;
    private final long queryTimeoutNanos;
    private final QueryGate queries;

    public LogContentSearchReader(LogReader reader, StoreProperties props, MeterRegistry meters) {
        this.reader = reader;
        this.queries = new QueryGate("content_search", 4, meters);
        // BUF-304: StoredLog.noiseClass를 채우도록 목록과 같은 분류 열을 넣는다.
        this.columns = COLUMNS.formatted(reader.noiseColumn(), LogReader.BODY_COLUMNS, props.clickhouse().table());
        this.queryTimeoutNanos = props.clickhouse().queryTimeout().toNanos();
    }

    public List<StoredLog> search(LogSearchQuery q, Cursor cursor) {
        if (q.dataConditions().stream().noneMatch(c -> DocumentedLogReader.PROMOTED.contains(c.path())))
            return searchBatch(q, cursor);
        // 호환 ALIAS는 carrier/carrier_id를 함께 합성한다. 실제 원래 키 존재는 복원된 data에서 확인한다.
        // 후보를 버린 경우 다음 후보 묶음을 계속 읽어 페이지 수와 커서에 빈 구멍을 만들지 않는다.
        long deadline = System.nanoTime() + queryTimeoutNanos;
        List<StoredLog> found = new ArrayList<>();
        Cursor after = cursor;
        do {
            var batch = searchBatch(q, after);
            for (StoredLog row : batch) {
                if (matchesOriginalData(row, q)) found.add(row);
                if (found.size() > q.limit()) return found;
            }
            if (batch.size() < q.limit() + 1) return found;
            StoredLog last = batch.getLast();
            after = new Cursor(1, "", last.eventTime().toEpochMilli(), last.deviceId(), last.source(), last.offset());
        } while (System.nanoTime() < deadline);
        throw new StoreException("legacy search candidate scan timed out");
    }

    static boolean matchesOriginalData(StoredLog row, LogSearchQuery q) {
        for (var condition : q.dataConditions()) {
            var value = row.dataJson() == null ? null : row.dataJson().get(condition.path());
            var expected = condition.value();
            if (value == null || value.isNull()) return false;
            if (expected.isString()) {
                if (!value.isString() || !value.asString().equals(expected.asString())) return false;
            } else if (expected.isBoolean()) {
                if (!value.isBoolean() || value.asBoolean() != expected.asBoolean()) return false;
            } else {
                if (!value.isNumber()) return false;
                int comparison = Double.compare(value.asDouble(), expected.asDouble());
                if (condition.op().equals("eq") && comparison != 0 || condition.op().equals("gte") && comparison < 0
                        || condition.op().equals("lte") && comparison > 0) return false;
            }
        }
        return true;
    }

    private List<StoredLog> searchBatch(LogSearchQuery q, Cursor cursor) {
        Map<String, Object> p = new LinkedHashMap<>();
        p.put("fromMs", q.from().toEpochMilli());
        p.put("toMs", q.to().toEpochMilli());
        p.put("limit", q.limit() + 1);
        // JSON 조건이 있으면 원래 data_json을 읽어야 한다. 빈 별칭이 WHERE의 같은 이름을 가리지 않게 한다.
        String selected = q.dataConditions().isEmpty() ? columns : columns.replace("'' AS data_json", "data_json");
        StringBuilder sql = new StringBuilder(selected).append("""
                WHERE event_time >= fromUnixTimestamp64Milli({fromMs:Int64}, 'UTC')
                  AND event_time < fromUnixTimestamp64Milli({toMs:Int64}, 'UTC')
                """);
        in(sql, p, "device_id", "devices", q.deviceIds());
        in(sql, p, "log_type", "types", q.logTypes());
        in(sql, p, "level", "levels", q.levels());
        if (q.onlyErrors()) {
            sql.append(" AND is_error = 1");
        }
        if (q.text() != null) {
            // JSON 이스케이프를 해제해 따옴표·역슬래시·Unicode를 실제 문자열 값으로 검색한다.
            String content = "search_text";
            if (q.textMode().equals("contains")) {
                p.put("text", "%" + DocumentedLogReader.escapeLike(q.text()) + "%");
                sql.append(" AND search_text LIKE {text:String}");
            } else {
                p.put("tokenPattern", "[\\p{L}\\p{N}_]+");
                sql.append(" AND hasAll(extractAll(").append(content)
                        .append(", {tokenPattern:String}), ")
                        .append(stringArray(p, "token", q.tokens())).append(")");
            }
        }
        for (int i = 0; i < q.dataConditions().size(); i++) {
            var c = q.dataConditions().get(i);
            String path = "{path" + i + ":String}";
            String value = "value" + i;
            p.put("path" + i, c.path());
            String op = switch (c.op()) { case "gte" -> ">="; case "lte" -> "<="; default -> "="; };
            if (c.value().isString()) {
                p.put(value, c.value().asString());
                sql.append(" AND JSONType(data_json, ").append(path).append(") = 'String'")
                        .append(" AND JSONExtractString(data_json, ").append(path).append(") = {").append(value).append(":String}");
            } else if (c.value().isBoolean()) {
                p.put(value, c.value().asBoolean() ? 1 : 0);
                sql.append(" AND JSONType(data_json, ").append(path).append(") = 'Bool'")
                        .append(" AND JSONExtractBool(data_json, ").append(path).append(") = {").append(value).append(":UInt8}");
            } else {
                p.put(value, c.value().asDouble());
                sql.append(" AND JSONType(data_json, ").append(path).append(") IN ('Int64', 'UInt64', 'Double')")
                        .append(" AND JSONExtractFloat(data_json, ").append(path).append(") ").append(op)
                        .append(" {").append(value).append(":Float64}");
            }
        }
        if (cursor != null) {
            p.put("cursorTime", cursor.eventMillis());
            p.put("cursorDevice", cursor.deviceId());
            p.put("cursorSource", cursor.source());
            p.put("cursorOffset", cursor.offset());
            sql.append("""
                     AND event_time <= fromUnixTimestamp64Milli({cursorTime:Int64}, 'UTC')
                     AND (event_time, device_id, source, `offset`) <
                         (fromUnixTimestamp64Milli({cursorTime:Int64}, 'UTC'), {cursorDevice:String},
                          {cursorSource:String}, {cursorOffset:UInt64})
                    """);
        }
        sql.append(" ORDER BY event_time DESC, device_id DESC, source DESC, `offset` DESC LIMIT {limit:UInt32}");
        // 결정 0055: 같은 줄의 사본은 앱에서 한 번만 남긴다(모자라면 LIMIT을 늘려 다시 읽는다).
        return LogReader.onePerLine(q.limit() + 1, n -> {
            p.put("limit", n);
            return execute(sql.toString(), p);
        }, s -> List.of(s.deviceId(), s.source(), s.offset()));
    }

    public List<StoredLog> recent(String deviceId, Instant since, int limit) {
        Map<String, Object> p = new LinkedHashMap<>();
        p.put("since", since.toEpochMilli());
        p.put("limit", limit);
        String sql = columns + " WHERE stored_at >= fromUnixTimestamp64Milli({since:Int64}, 'UTC')";
        if (deviceId != null) {
            sql += " AND device_id = {device:String}";
            p.put("device", deviceId);
        }
        return execute(sql + " ORDER BY stored_at, device_id, source, `offset` LIMIT {limit:UInt32}", p);
    }

    private List<StoredLog> execute(String sql, Map<String, Object> params) {
        queries.acquire();
        try {
            return reader.query(sql, params).stream().map(reader::toStoredLog).toList();
        } finally {
            queries.release();
        }
    }

    private static void in(StringBuilder sql, Map<String, Object> p, String column, String name, List<String> values) {
        if (!values.isEmpty()) {
            sql.append(" AND ").append(column).append(" IN ").append(stringArray(p, name, values));
        }
    }

    private static String stringArray(Map<String, Object> params, String name, List<String> values) {
        // client-v2 0.10.0은 List<String>의 요소를 SQL 문자열로 인코딩하지 않는다.
        // 값을 직접 SQL에 넣지 않고 배열의 각 요소를 서버 String 파라미터로 바인딩한다.
        var placeholders = new java.util.ArrayList<String>();
        for (int i = 0; i < values.size(); i++) {
            String key = name + i;
            params.put(key, values.get(i));
            placeholders.add("{" + key + ":String}");
        }
        return "[" + String.join(",", placeholders) + "]";
    }
}
