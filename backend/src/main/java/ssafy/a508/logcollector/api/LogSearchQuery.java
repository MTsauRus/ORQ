package ssafy.a508.logcollector.api;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

import tools.jackson.databind.JsonNode;
import com.fasterxml.jackson.annotation.JsonAnySetter;

/** 통합 검색 계약. 토큰 검색은 전체 장비·7일, 부분 일치는 장비 지정·24시간까지다. */
public record LogSearchQuery(Instant from, Instant to, List<String> deviceIds, List<String> logTypes,
                             List<String> levels, boolean onlyErrors, String text, String textMode,
                             List<String> tokens, List<DataCondition> dataConditions, int limit, String cursor) {
    private static final Pattern TOKEN = Pattern.compile("[\\p{L}\\p{N}_]+");
    /** 샘플 스키마의 이름. 실제 스키마로 실행하면 names.json 으로 실제 이름을 받는다. */
    private static final Set<String> DATA_PATHS = java.util.stream.Stream.of("seq", "core_heat", "carrier_id", "carrier", "port_id",
            "node", "code", "result", "mth", "message", "err", "reason", "phase", "radio_db")
            .map(ssafy.a508.logcollector.schema.Names::field).collect(java.util.stream.Collectors.toUnmodifiableSet());

    public record Request(String from, String to, List<String> deviceIds, List<String> logTypes,
                          List<String> levels, Boolean onlyErrors, String text, String textMode,
                          List<DataCondition> dataConditions, Integer limit, String cursor) {
        @JsonAnySetter
        public void unknownField(String name, JsonNode value) {
            throw new IllegalArgumentException("unknown search field");
        }
    }

    public record DataCondition(String path, String op, JsonNode value) { }

    public static LogSearchQuery of(Request r, Clock clock) {
        if (r == null) throw new BadQueryException("search body is required");
        Instant to = r.to() == null ? clock.instant().truncatedTo(java.time.temporal.ChronoUnit.MILLIS)
                : utc("to", r.to());
        Instant from = r.from() == null ? to.minus(Duration.ofDays(1)) : utc("from", r.from());
        if (!from.isBefore(to) || Duration.between(from, to).compareTo(Duration.ofDays(7)) > 0) {
            throw new BadQueryException("search window must be positive and at most 7 days");
        }
        List<String> devices = values("deviceIds", r.deviceIds(), 100, true);
        List<String> types = values("logTypes", r.logTypes(), 32, false);
        List<String> levels = values("levels", r.levels(), 16, false);
        String mode = r.textMode() == null ? "tokens" : r.textMode();
        if (!Set.of("tokens", "contains").contains(mode)) {
            throw new BadQueryException("textMode must be tokens or contains");
        }
        String text = r.text();
        if (text != null && (text.isBlank() || text.length() > 256)) {
            throw new BadQueryException("text must contain 1 to 256 characters");
        }
        List<String> tokens = new ArrayList<>();
        if (text != null && mode.equals("tokens")) {
            TOKEN.matcher(text).results().map(m -> m.group()).distinct().forEach(tokens::add);
            if (tokens.isEmpty() || tokens.size() > 32) {
                throw new BadQueryException("text must contain 1 to 32 letter, number or underscore tokens");
            }
        }
        if (text != null && mode.equals("contains")
                && (devices.isEmpty() || Duration.between(from, to).compareTo(Duration.ofDays(1)) > 0)) {
            throw new BadQueryException("contains search requires deviceIds and at most 24 hours");
        }
        int limit = r.limit() == null ? 100 : r.limit();
        if (limit < 1 || limit > 500) throw new BadQueryException("limit must be between 1 and 500");
        List<DataCondition> conditions = r.dataConditions() == null ? List.of() : r.dataConditions();
        if (conditions.size() > 10) throw new BadQueryException("at most 10 dataConditions are allowed");
        for (DataCondition condition : conditions) {
            if (condition == null || condition.path() == null || !DATA_PATHS.contains(condition.path())
                    || condition.op() == null || !Set.of("eq", "gte", "lte").contains(condition.op())) {
                throw new BadQueryException("unsupported data path or operator");
            }
            JsonNode value = condition.value();
            if (value == null || !(value.isString() || value.isNumber() || value.isBoolean())) {
                throw new BadQueryException("data value must be a string, number or boolean");
            }
            if (!condition.op().equals("eq") && !value.isNumber()) {
                throw new BadQueryException("gte and lte require a number");
            }
            if (value.isString() && value.asString().length() > 256) {
                throw new BadQueryException("data string value is too long");
            }
            if (value.isNumber() && (!Double.isFinite(value.asDouble()) || Math.abs(value.asDouble()) > 9007199254740991d)) {
                throw new BadQueryException("numeric data conditions must be within the safe integer magnitude");
            }
        }
        if (r.cursor() != null && (r.cursor().isBlank() || r.cursor().length() > 4096)) {
            throw new BadQueryException("invalid cursor");
        }
        return new LogSearchQuery(from, to, devices, types, levels, Boolean.TRUE.equals(r.onlyErrors()), text,
                mode, List.copyOf(tokens), List.copyOf(conditions), limit, r.cursor());
    }

    private static List<String> values(String name, List<String> values, int max, boolean device) {
        if (values == null) return List.of();
        if (values.isEmpty() || values.size() > max) throw new BadQueryException(name + " has invalid size");
        for (String value : values) {
            if (value == null || value.isBlank() || value.length() > 64
                    || (device && !LogQuery.DEVICE_ID.matcher(value).matches())) {
                throw new BadQueryException("invalid " + name + " value");
            }
        }
        return values.stream().distinct().sorted().toList();
    }

    static Instant utc(String field, String value) {
        try {
            OffsetDateTime time = OffsetDateTime.parse(value);
            if (!time.getOffset().equals(ZoneOffset.UTC) || time.getNano() % 1_000_000 != 0) {
                throw new BadQueryException(field + " must be UTC with at most millisecond precision");
            }
            return time.toInstant();
        } catch (java.time.DateTimeException e) {
            throw new BadQueryException(field + " must be ISO 8601 UTC");
        }
    }
}
