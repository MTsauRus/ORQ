package ssafy.a508.logcollector.api;

import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.regex.Pattern;

import ssafy.a508.logcollector.pipeline.NoiseFilter;

/**
 * 조회 조건 검증. 장비 생략은 전체, UTC [from, to) 필수, 최대 24시간, limit 1~500.
 * 범위를 벗어나면 {@link BadQueryException}(400).
 */
public record LogQuery(String deviceId, Instant from, Instant to, int limit) {

    static final Duration MAX_WINDOW = Duration.ofHours(24);
    static final int DEFAULT_LIMIT = 100;
    static final int MAX_LIMIT = 500;
    static final Pattern DEVICE_ID = Pattern.compile("^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$");

    public static LogQuery of(String deviceId, String from, String to, String limit) {
        if (deviceId != null && deviceId.isBlank()) {
            deviceId = null;
        }
        if (deviceId != null && !DEVICE_ID.matcher(deviceId).matches()) {
            throw new BadQueryException("deviceId has unexpected characters or length");
        }
        Instant f = utc("from", from);
        Instant t = utc("to", to);
        if (!f.isBefore(t)) {
            throw new BadQueryException("from must be earlier than to");
        }
        if (Duration.between(f, t).compareTo(MAX_WINDOW) > 0) {
            throw new BadQueryException("time window must be at most 24 hours");
        }
        return new LogQuery(deviceId, f, t, limit(limit));
    }

    static Instant utc(String name, String value) {
        if (value == null || value.isBlank()) {
            throw new BadQueryException(name + " is required (ISO 8601 UTC, e.g. 2026-10-19T06:00:00Z)");
        }
        OffsetDateTime t;
        try {
            t = OffsetDateTime.parse(value);
        } catch (DateTimeParseException e) {
            throw new BadQueryException(name + " must be ISO 8601 UTC, e.g. 2026-10-19T06:00:00Z");
        }
        if (!t.getOffset().equals(ZoneOffset.UTC)) {
            throw new BadQueryException(name + " must be in UTC (Z)");
        }
        return t.toInstant();
    }

    /** BUF-304 목록의 노이즈 조건. 없으면 include(기존 동작). include · exclude · only 외에는 400. */
    public static NoiseFilter noise(String value) {
        if (value == null || value.isBlank()) {
            return NoiseFilter.INCLUDE;
        }
        NoiseFilter f = NoiseFilter.fromValue(value.trim());
        if (f == null) {
            throw new BadQueryException("noise must be one of include, exclude, only");
        }
        return f;
    }

    static int limit(String value) {
        if (value == null || value.isBlank()) {
            return DEFAULT_LIMIT;
        }
        int n;
        try {
            n = Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            throw new BadQueryException("limit must be an integer between 1 and " + MAX_LIMIT);
        }
        if (n < 1 || n > MAX_LIMIT) {
            throw new BadQueryException("limit must be an integer between 1 and " + MAX_LIMIT);
        }
        return n;
    }
}
