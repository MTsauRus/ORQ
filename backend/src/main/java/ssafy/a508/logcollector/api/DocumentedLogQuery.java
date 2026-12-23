package ssafy.a508.logcollector.api;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.HashSet;
import java.util.Set;

import com.fasterxml.jackson.annotation.JsonAnySetter;
import tools.jackson.databind.JsonNode;
import ssafy.a508.logcollector.pipeline.NoiseFilter;

/** 문서의 검색 필드와 현재 REST 시간·페이지 상한을 함께 적용한다. */
public record DocumentedLogQuery(Instant from, Instant to, Request request, int limit, NoiseFilter noise) {
    private static final Set<String> DATA_PATHS = dataPaths();

    private static Set<String> dataPaths() {
        var paths = new HashSet<String>();
        for (JsonNode path : new tools.jackson.databind.ObjectMapper().readTree(ssafy.a508.logcollector.schema.SchemaFiles.read("log-data-paths.json"))) {
            paths.add(path.asString());
        }
        return Set.copyOf(paths);
    }
    public record Request(String from, String to, List<String> device_ids, List<String> loggers,
                          List<String> levels, List<String> groups, List<String> types, String method,
                          Boolean only_errors, String text, String message, IdMatch carrier_id,
                          IdMatch port_id, Long node, Long alarm_code, List<DataCondition> data,
                          Integer limit, Cursor cursor, String noise) {
        @JsonAnySetter public void unknown(String name, JsonNode value) {
            throw new IllegalArgumentException("unknown search field: " + name);
        }
    }
    public record IdMatch(String value, String match) { }
    public record DataCondition(String path, String op, JsonNode value) { }
    public record Cursor(String event_time, String device_id, String source, Long offset) { }

    public static DocumentedLogQuery of(Request r, Clock clock) {
        return of(r, clock, java.time.temporal.ChronoUnit.MILLIS);
    }

    /**
     * @param defaultToUnit {@code to}가 없을 때 지금 시각을 이 단위로 내린다. DSH-530 검색은 초 — 같은 초 안의 요청이
     *                      같은 캐시 키를 쓰게(그 초에 들어온 줄은 다음 초 요청부터 보인다). 집계는 밀리초 그대로
     */
    public static DocumentedLogQuery of(Request r, Clock clock, java.time.temporal.ChronoUnit defaultToUnit) {
        if (r == null) throw new BadQueryException("search body is required");
        Instant to = r.to == null ? clock.instant().truncatedTo(defaultToUnit)
                : LogSearchQuery.utc("to", r.to);
        Instant from = r.from == null ? to.minus(Duration.ofDays(1)) : LogSearchQuery.utc("from", r.from);
        if (!from.isBefore(to) || Duration.between(from, to).compareTo(Duration.ofDays(7)) > 0)
            throw new BadQueryException("search window must be positive and at most 7 days");
        values(r.device_ids, 100, true); values(r.loggers, 32, false); values(r.levels, 16, false);
        values(r.groups, 32, false); values(r.types, 100, false);
        text(r.method); text(r.text); text(r.message);
        id(r.carrier_id); id(r.port_id);
        if (r.node != null && (r.node < Integer.MIN_VALUE || r.node > Integer.MAX_VALUE))
            throw new BadQueryException("node must fit Int32");
        if (r.alarm_code != null && (r.alarm_code < Integer.MIN_VALUE || r.alarm_code > Integer.MAX_VALUE))
            throw new BadQueryException("alarm_code must fit Int32");
        int limit = r.limit == null ? 100 : r.limit;
        if (limit < 1 || limit > 500) throw new BadQueryException("limit must be between 1 and 500");
        if (r.data != null) {
            if (r.data.size() > 10) throw new BadQueryException("at most 10 data conditions are allowed");
            for (DataCondition c : r.data) {
                if (c == null || c.path == null || c.path.length() > 128
                        || !DATA_PATHS.contains(c.path)
                        || !c.path.matches("[A-Za-z_][A-Za-z0-9_]*(\\.[A-Za-z_][A-Za-z0-9_]*)*")
                        || c.op == null || !Set.of("=", "!=", ">", ">=", "<", "<=").contains(c.op))
                    throw new BadQueryException("invalid data path or operator");
                JsonNode v = c.value;
                if (v == null || !(v.isString() || v.isNumber() || v.isBoolean()))
                    throw new BadQueryException("data value must be a string, number or boolean");
                if (!Set.of("=", "!=").contains(c.op) && !v.isNumber())
                    throw new BadQueryException("ordered data comparison requires a number");
                if (v.isString()) text(v.asString());
                if (v.isNumber() && (!Double.isFinite(v.asDouble()) || Math.abs(v.asDouble()) > 9007199254740991d))
                    throw new BadQueryException("numeric data conditions exceed safe number range");
            }
        }
        if (r.cursor != null) {
            Cursor c = r.cursor;
            if (c.event_time == null) throw new BadQueryException("cursor.event_time is required");
            Instant time = LogSearchQuery.utc("cursor.event_time", c.event_time);
            if (time.isBefore(from) || !time.isBefore(to) || c.device_id == null
                    || !LogQuery.DEVICE_ID.matcher(c.device_id).matches() || c.source == null
                    || c.source.isBlank() || c.source.length() > 2048 || c.offset == null
                    || c.offset < 0 || c.offset > 9007199254740991L)
                throw new BadQueryException("invalid cursor");
        }
        NoiseFilter noise = r.noise == null ? NoiseFilter.INCLUDE : NoiseFilter.fromValue(r.noise);
        if (noise == null) throw new BadQueryException("noise must be include, exclude or only");
        return new DocumentedLogQuery(from, to, r, limit, noise);
    }

    private static void values(List<String> values, int max, boolean device) {
        if (values == null) return;
        if (values.isEmpty() || values.size() > max) throw new BadQueryException("invalid filter size");
        for (String value : values) {
            text(value);
            if (value == null || value.length() > 128 || (device && !LogQuery.DEVICE_ID.matcher(value).matches()))
                throw new BadQueryException("invalid filter value");
        }
    }
    private static void text(String value) {
        if (value != null && (value.isBlank() || value.length() > 256))
            throw new BadQueryException("search text must contain 1 to 256 characters");
    }
    private static void id(IdMatch value) {
        if (value == null) return;
        text(value.value);
        if (value.value == null || value.match == null || !Set.of("exact", "prefix").contains(value.match))
            throw new BadQueryException("identifier match must be exact or prefix");
    }
}
