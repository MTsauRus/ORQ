package ssafy.a508.logcollector.api;

import java.time.Duration;

/**
 * DSH-503 앞뒤 보기의 입력 검증. 장비 · 경로 · offset으로 한 줄을 고르고, 앞뒤 각 0~200건(기본 50).
 * 찾는 범위는 기준 시각 ±24시간이다(정렬 키가 장비부터라 범위를 두지 않으면 장비 전체 기간을 훑는다).
 */
record LogContextQuery(String deviceId, String source, long offset, int before, int after) {

    static final Duration WINDOW = Duration.ofHours(24);
    static final int DEFAULT_SIZE = 50;
    static final int MAX_SIZE = 200;
    private static final int MAX_SOURCE_LENGTH = 1024;

    static LogContextQuery of(String deviceId, String source, String offset, String before, String after) {
        if (deviceId == null || !LogQuery.DEVICE_ID.matcher(deviceId).matches()) {
            throw new BadQueryException("deviceId is required and must be a valid device id");
        }
        if (source == null || source.isEmpty() || source.length() > MAX_SOURCE_LENGTH) {
            throw new BadQueryException("source is required (at most " + MAX_SOURCE_LENGTH + " characters)");
        }
        long o;
        try {
            o = Long.parseLong(offset == null ? "" : offset.trim());
        } catch (NumberFormatException e) {
            throw new BadQueryException("offset is required and must be a non-negative integer");
        }
        if (o < 0) {
            throw new BadQueryException("offset is required and must be a non-negative integer");
        }
        return new LogContextQuery(deviceId, source, o, size("before", before), size("after", after));
    }

    private static int size(String name, String value) {
        if (value == null || value.isBlank()) {
            return DEFAULT_SIZE;
        }
        try {
            int n = Integer.parseInt(value.trim());
            if (n >= 0 && n <= MAX_SIZE) {
                return n;
            }
        } catch (NumberFormatException e) {
            // 아래 공통 메시지
        }
        throw new BadQueryException(name + " must be an integer between 0 and " + MAX_SIZE);
    }
}
