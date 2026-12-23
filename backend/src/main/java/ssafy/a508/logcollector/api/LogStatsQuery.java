package ssafy.a508.logcollector.api;

import java.time.Clock;
import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.annotation.JsonAnySetter;
import tools.jackson.databind.JsonNode;

/**
 * DSH-525 정확 집계 요청. 목록 검색 요청에서 {@code cursor} · {@code limit}를 빼고 {@code bucket}을 더한 것이다.
 * 검색 조건의 검증 · 의미는 {@link DocumentedLogQuery#of}를 그대로 쓴다(같은 7일 · 배열 · 문자열 · data 규칙).
 *
 * @param search   검색과 같은 조건(커서 없음)
 * @param bucketMs 시간대 칸 크기(밀리초)
 */
public record LogStatsQuery(DocumentedLogQuery search, long bucketMs) {
    /** 시간대 칸 상한. 넘으면 400(예: 1분 칸 × 201분, 15분 칸 × 7일). */
    public static final int MAX_BUCKETS = 200;
    static final Map<String, Long> BUCKETS = Map.of("1m", 60_000L, "5m", 300_000L, "15m", 900_000L, "1h", 3_600_000L);

    public record Request(String from, String to, List<String> device_ids, List<String> loggers,
                          List<String> levels, List<String> groups, List<String> types, String method,
                          Boolean only_errors, String text, String message, DocumentedLogQuery.IdMatch carrier_id,
                          DocumentedLogQuery.IdMatch port_id, Long node, Long alarm_code,
                          List<DocumentedLogQuery.DataCondition> data, String noise, String bucket) {
        @JsonAnySetter public void unknown(String name, JsonNode value) {
            throw new IllegalArgumentException("unknown stats field: " + name);
        }
    }

    public static LogStatsQuery of(Request r, Clock clock) {
        if (r == null) throw new BadQueryException("stats body is required");
        DocumentedLogQuery search = DocumentedLogQuery.of(new DocumentedLogQuery.Request(r.from, r.to, r.device_ids,
                r.loggers, r.levels, r.groups, r.types, r.method, r.only_errors, r.text, r.message, r.carrier_id,
                r.port_id, r.node, r.alarm_code, r.data, null, null, r.noise), clock);
        long range = search.to().toEpochMilli() - search.from().toEpochMilli();
        long bucketMs;
        if (r.bucket == null || r.bucket.equals("auto")) bucketMs = autoBucketMs(range);
        else {
            Long fixed = BUCKETS.get(r.bucket);
            if (fixed == null) throw new BadQueryException("bucket must be auto, 1m, 5m, 15m or 1h");
            bucketMs = fixed;
        }
        if (bucketCount(search.from().toEpochMilli(), search.to().toEpochMilli(), bucketMs) > MAX_BUCKETS)
            throw new BadQueryException("stats window has more than " + MAX_BUCKETS + " buckets; use a larger bucket");
        return new LogStatsQuery(search, bucketMs);
    }

    /** auto: ≤1시간 1분 · ≤6시간 5분 · ≤24시간 15분 · ≤7일 1시간. 화면 autoBucketMs와 같다. */
    static long autoBucketMs(long rangeMs) {
        if (rangeMs <= 3_600_000L) return 60_000L;
        if (rangeMs <= 6 * 3_600_000L) return 300_000L;
        if (rangeMs <= 24 * 3_600_000L) return 900_000L;
        return 3_600_000L;
    }

    /** [from, to)를 덮는 epoch 정렬 칸 수. 첫 · 끝 칸이 잘려도 한 칸으로 센다. */
    public static long bucketCount(long fromMs, long toMs, long bucketMs) {
        return Math.floorDiv(toMs - 1, bucketMs) - Math.floorDiv(fromMs, bucketMs) + 1;
    }
}
