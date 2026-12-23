package ssafy.a508.logcollector.api;

import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.regex.Pattern;

import ssafy.a508.logcollector.store.LogSearchReader.Criteria;
import ssafy.a508.logcollector.store.LogSearchReader.Position;

/**
 * DSH-503 조건 목록의 입력 검증. 장비는 0~50대: 고르면 UTC [from, to) 최대 24시간, 비우면 전체 차량이고 최대 1시간.
 * 분류 · 레벨은 선택(각 20개까지), order desc(기본) · asc, limit 1~500.
 * 전체 차량 1시간 제한은 돌려주고 정렬하는 행을 줄일 뿐, 현재 정렬 키(장비 → 경로 → offset)에서는 읽는 양이 줄지 않는다.
 * 시각이 정렬 키 · 파티션에 들어오면(STO-401) 다시 정한다. 범위 제한은 여기서 먼저 막는다(DB 행 수 상한은 쿼리 조건 캐시가 데워지면 통과될 수 있다).
 * <p>페이지는 cursor(nextCursor)만 쓴다(DSH-501, 2026-11-09 결정). 예전 page 번호 방식(LIMIT/OFFSET + 전체 건수 + asOf)은
 * 매 페이지 FINAL로 기간 전체를 읽고 건수를 따로 세어 데이터가 클수록 느려져 없앴다. page · asOf를 보내면 400이다.
 */
record LogSearch(List<String> deviceIds, Instant from, Instant to, List<String> logFamilies, List<String> logTypes,
                 List<String> levels, boolean descending, int limit, Position after) {

    static final int MAX_DEVICES = 50;
    static final String PAGE_MODE_REMOVED = "page mode was removed; use cursor (nextCursor)";
    static final Duration MAX_WINDOW_ALL_DEVICES = Duration.ofHours(1);
    static final int MAX_VALUES = 20;
    private static final Pattern VALUE = Pattern.compile("^[A-Za-z0-9][A-Za-z0-9._/-]{0,63}$");

    static LogSearch of(List<String> deviceIds, String from, String to, List<String> logFamilies,
                        List<String> logTypes, List<String> levels, String order, String limit, String cursor) {
        return of(deviceIds, from, to, logFamilies, logTypes, levels, order, limit, cursor, null, null);
    }

    /** page · asOf는 예전 page 번호 방식의 파라미터다. 값이 있으면 400으로 cursor를 쓰라고 알린다. */
    static LogSearch of(List<String> deviceIds, String from, String to, List<String> logFamilies,
                        List<String> logTypes, List<String> levels, String order, String limit, String cursor,
                        String page, String asOf) {
        if ((page != null && !page.isBlank()) || (asOf != null && !asOf.isBlank())) {
            throw new BadQueryException(PAGE_MODE_REMOVED);
        }
        List<String> devices = distinct(deviceIds);
        if (devices.size() > MAX_DEVICES) {
            throw new BadQueryException("deviceIds must have at most " + MAX_DEVICES + " devices");
        }
        for (String d : devices) {
            if (!LogQuery.DEVICE_ID.matcher(d).matches()) {
                throw new BadQueryException("deviceIds has unexpected characters or length");
            }
        }
        Instant f = LogQuery.utc("from", from);
        Instant t = LogQuery.utc("to", to);
        if (!f.isBefore(t)) {
            throw new BadQueryException("from must be earlier than to");
        }
        if (Duration.between(f, t).compareTo(LogQuery.MAX_WINDOW) > 0) {
            throw new BadQueryException("time window must be at most 24 hours");
        }
        if (devices.isEmpty() && Duration.between(f, t).compareTo(MAX_WINDOW_ALL_DEVICES) > 0) {
            throw new BadQueryException("without deviceIds (all devices) the time window must be at most 1 hour");
        }
        boolean descending = descending(order);
        Position after = null;
        if (cursor != null && !cursor.isBlank()) {
            SearchCursor.Decoded c = SearchCursor.decode(cursor.trim());
            Position p = c.position();
            if (c.descending() != descending || (!devices.isEmpty() && !devices.contains(p.deviceId()))
                    || p.eventTime().isBefore(f) || !p.eventTime().isBefore(t)) {
                throw new BadQueryException("cursor does not belong to this query; send the same conditions as before");
            }
            after = p;
        }
        int size = LogQuery.limit(limit);
        return new LogSearch(devices, f, t, values("logFamilies", logFamilies), values("logTypes", logTypes),
                values("levels", levels), descending, size, after);
    }

    Criteria criteria() {
        return new Criteria(deviceIds, from, to, logFamilies, logTypes, levels, descending, limit, after);
    }

    private static boolean descending(String order) {
        if (order == null || order.isBlank() || order.trim().equalsIgnoreCase("desc")) {
            return true;
        }
        if (order.trim().equalsIgnoreCase("asc")) {
            return false;
        }
        throw new BadQueryException("order must be desc or asc");
    }

    private static List<String> values(String name, List<String> raw) {
        List<String> v = distinct(raw);
        if (v.size() > MAX_VALUES) {
            throw new BadQueryException(name + " must have at most " + MAX_VALUES + " values");
        }
        for (String s : v) {
            if (!VALUE.matcher(s).matches()) {
                throw new BadQueryException(name + " has unexpected characters or length");
            }
        }
        return v;
    }

    /** 반복 파라미터(a=1&a=2)와 쉼표 구분(a=1,2)을 모두 받는다. 빈 값은 버리고 순서를 지켜 중복을 없앤다. */
    private static List<String> distinct(List<String> raw) {
        if (raw == null) {
            return List.of();
        }
        LinkedHashSet<String> out = new LinkedHashSet<>();
        for (String r : raw) {
            if (r == null) {
                continue;
            }
            for (String s : r.split(",")) {
                if (!s.isBlank()) {
                    out.add(s.trim());
                }
            }
        }
        return List.copyOf(out);
    }
}
