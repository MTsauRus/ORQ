package ssafy.a508.logcollector.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import com.clickhouse.client.api.query.GenericRecord;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import ssafy.a508.logcollector.api.DocumentedLogQuery;
import ssafy.a508.logcollector.api.LogStatsQuery;
import tools.jackson.databind.ObjectMapper;

/** DSH-525 집계 SQL 모양 · 응답 조립 · 실패 구분. 실제 ClickHouse 정확성은 bench/store/stats 하네스가 격리 DB에서 본다. */
class LogStatsReaderTest {
    private final ObjectMapper mapper = new ObjectMapper();
    private final Clock clock = Clock.fixed(Instant.parse("2030-01-02T00:00:00Z"), ZoneOffset.UTC);
    private final LogReader base = mock(LogReader.class);
    private final StoreProperties props = new StoreProperties(new StoreProperties.Clickhouse(
            "http://localhost:8123", "u", "p", "oht", "logs_v2", Duration.ofSeconds(30), Duration.ofSeconds(10)));
    private final LogStatsReader reader;
    private final DocumentedLogReader search;

    LogStatsReaderTest() {
        when(base.noiseColumn(false)).thenReturn("'none' AS noise_class");
        when(base.noiseColumn(true)).thenReturn("'none' AS noise_class");
        reader = new LogStatsReader(base, props, new SimpleMeterRegistry(), clock);
        search = new DocumentedLogReader(base, props, mapper, new SimpleMeterRegistry());
    }

    private LogStatsQuery stats(String json) {
        return LogStatsQuery.of(mapper.readValue(json, LogStatsQuery.Request.class), clock);
    }

    private static final String RICH = """
            {"from":"2030-01-01T00:00:00Z","to":"2030-01-01T06:00:00Z","device_ids":["OHT-EX-01","OHT-EX-02"],
             "levels":["ERROR","FATAL"],"groups":["SEQ"],"types":["ALARM"],"loggers":["SideLogger"],"method":"MoveTo",
             "text":"a%_b","message":"jam","carrier_id":{"value":"CR-","match":"prefix"},"port_id":{"value":"P-1","match":"exact"},
             "node":7,"alarm_code":12,"data":[{"path":"phase","op":"=","value":"end"}],"noise":"exclude"}
            """;

    /** 검색 목록 SQL의 WHERE와 집계 안쪽 SQL의 WHERE가 글자 그대로 같다(필터 의미를 나눠 갖지 않는다). */
    @Test void statsUsesExactlyTheSearchWhereClause() {
        for (boolean failures : new boolean[]{false, true}) {
            String list = search.build(DocumentedLogQuery.of(mapper.readValue(RICH, DocumentedLogQuery.Request.class), clock), failures).sql();
            String where = list.substring(list.indexOf(" WHERE "), list.indexOf(" ORDER BY event_time DESC"));
            var built = reader.build(stats(RICH), failures);
            String inner = built.sql().substring(built.sql().indexOf(" WHERE "), built.sql().indexOf(") GROUP BY GROUPING SETS"));
            assertThat(inner).isEqualTo(where);
            // 결정 0055: 물리 행을 그대로 센다 — 식별자 묶기 · 사본 비교 · FINAL 없음
            assertThat(built.sql()).contains(failures ? "FROM log_failures WHERE" : "FROM logs_v2 WHERE",
                    failures ? "((), (device_id), (stats_bucket), (failure_reason))" : "((), (device_id), (stats_bucket))",
                    "grouping(device_id) AS g_device", "toStartOfInterval(event_time, INTERVAL {stats_bucket_s:UInt32} SECOND) AS stats_bucket",
                    "countIf(is_error = 1) AS errors", "maxIf(event_time, is_error = 1)")
                    .doesNotContain("FINAL", "ORDER BY", "LIMIT", "conflict", "min(event_time)", "GROUP BY device_id");
            assertThat(built.sql().indexOf("GROUP BY")).isEqualTo(built.sql().lastIndexOf("GROUP BY"));
            if (!failures) assertThat(built.sql()).doesNotContain("failure_reason");
            assertThat(built.parameters()).containsEntry("stats_bucket_s", 300L).containsEntry("text", "%a\\%\\_b%");
        }
    }

    @Test void settingsAreExplicitAndLimitsStayFromLogReader() {
        when(base.query(anyString(), anyMap(), anyString(), any(Duration.class), eq(LogStatsReader.SETTINGS))).thenReturn(List.of());
        var out = reader.stats(stats("{\"from\":\"2030-01-01T00:00:00Z\",\"to\":\"2030-01-01T00:03:00Z\"}"), false);
        assertThat(LogStatsReader.SETTINGS).containsOnly(Map.entry("force_grouping_standard_compatibility", "1"));
        assertThat(out).containsEntry("total", 0L).containsEntry("errors", 0L).containsEntry("bucket_ms", 60_000L)
                .containsEntry("computed_at", "2030-01-02T00:00:00Z");
        assertThat((List<?>) out.get("buckets")).hasSize(3);
        assertThat((List<?>) out.get("devices")).isEmpty();
    }

    @Test void normalTrackOrdersDevicesByErrorsAndFillsClippedBuckets() {
        // 00:02:30 ~ 00:05:10, 1분 칸: [02:30,03) [03,04) [04,05) [05,05:10)
        var q = stats("{\"from\":\"2030-01-01T00:02:30Z\",\"to\":\"2030-01-01T00:05:10Z\",\"bucket\":\"1m\"}");
        long t0 = Instant.parse("2030-01-01T00:02:00Z").toEpochMilli();
        long lastErr = Instant.parse("2030-01-01T00:04:59.999Z").toEpochMilli();
        List<GenericRecord> rows = List.of(
                row(1, 1, 1, "", 0, 9, 3, lastErr),
                row(0, 1, 1, "OHT-EX-02", 0, 2, 2, lastErr),
                row(0, 1, 1, "OHT-EX-01", 0, 6, 1, lastErr - 1000),
                row(0, 1, 1, "", 0, 1, 0, 0),
                row(1, 0, 1, "", t0, 4, 1, 0),
                row(1, 0, 1, "", t0 + 120_000, 5, 2, 0));
        var out = LogStatsReader.response(q, false, rows, clock.instant());
        assertThat(out).containsEntry("total", 9L).containsEntry("errors", 3L)
                .containsEntry("from", "2030-01-01T00:02:30Z").containsEntry("to", "2030-01-01T00:05:10Z");
        @SuppressWarnings("unchecked") var devices = (List<Map<String, Object>>) out.get("devices");
        assertThat(devices).extracting(d -> d.get("device_id")).containsExactly("OHT-EX-02", "OHT-EX-01", "");
        assertThat(devices.getFirst()).containsEntry("last_error_at", "2030-01-01T00:04:59.999Z");
        assertThat(devices.getLast()).containsEntry("errors", 0L).containsEntry("last_error_at", null);
        @SuppressWarnings("unchecked") var buckets = (List<Map<String, Object>>) out.get("buckets");
        assertThat(buckets).extracting(b -> b.get("start")).containsExactly("2030-01-01T00:02:30Z", "2030-01-01T00:03:00Z",
                "2030-01-01T00:04:00Z", "2030-01-01T00:05:00Z");
        assertThat(buckets.getLast()).containsEntry("end", "2030-01-01T00:05:10Z").containsEntry("total", 0L);
        assertThat(buckets).extracting(b -> b.get("total")).containsExactly(4L, 0L, 5L, 0L);
        assertThat(out).doesNotContainKey("reasons");
    }

    @Test void failureTrackHasReasonsAndNoErrorFigures() {
        var q = stats("{\"from\":\"2030-01-01T00:00:00Z\",\"to\":\"2030-01-01T00:02:00Z\"}");
        long t0 = Instant.parse("2030-01-01T00:00:00Z").toEpochMilli();
        List<GenericRecord> rows = List.of(
                failure(1, 1, 1, "", "", 0, 3), failure(0, 1, 1, "OHT-EX-01", "", 0, 3),
                failure(1, 0, 1, "", "", t0 + 60_000, 3),
                failure(1, 1, 0, "", "PARSE_ERROR", 0, 1), failure(1, 1, 0, "", "SCHEMA", 0, 2));
        var out = LogStatsReader.response(q, true, rows, clock.instant());
        assertThat(out).containsEntry("total", 3L).doesNotContainKey("errors");
        @SuppressWarnings("unchecked") var devices = (List<Map<String, Object>>) out.get("devices");
        assertThat(devices.getFirst()).containsOnlyKeys("device_id", "total");
        @SuppressWarnings("unchecked") var buckets = (List<Map<String, Object>>) out.get("buckets");
        assertThat(buckets).allSatisfy(b -> assertThat(b).doesNotContainKey("errors"));
        @SuppressWarnings("unchecked") var reasons = (List<Map<String, Object>>) out.get("reasons");
        assertThat(reasons).extracting(r -> r.get("failure_reason")).containsExactly("SCHEMA", "PARSE_ERROR");
    }

    @Test void mismatchedTotalsAreRejectedInsteadOfShown() {
        var q = stats("{\"from\":\"2030-01-01T00:00:00Z\",\"to\":\"2030-01-01T00:02:00Z\"}");
        long t0 = Instant.parse("2030-01-01T00:00:00Z").toEpochMilli();
        List<GenericRecord> rows = List.of(row(1, 1, 1, "", 0, 5, 0, 0), row(0, 1, 1, "OHT-EX-01", 0, 5, 0, 0),
                row(1, 0, 1, "", t0, 4, 0, 0));
        assertThatThrownBy(() -> LogStatsReader.response(q, false, rows, clock.instant()))
                .isInstanceOf(StoreException.class).hasMessageContaining("do not match");
        List<GenericRecord> outside = List.of(row(1, 1, 1, "", 0, 1, 0, 0), row(0, 1, 1, "OHT-EX-01", 0, 1, 0, 0),
                row(1, 0, 1, "", t0 + 600_000, 1, 0, 0));
        assertThatThrownBy(() -> LogStatsReader.response(q, false, outside, clock.instant()))
                .isInstanceOf(StoreException.class).hasMessageContaining("outside");
    }

    /** 결정 0055: 물리 사본은 감지하지 않고 그대로 센다(STATS_CONFLICT 없음). 서버가 센 숫자를 그대로 낸다. */
    @Test void copiesAreCountedAsStoredWithoutConflictCheck() {
        var q = stats("{\"from\":\"2030-01-01T00:00:00Z\",\"to\":\"2030-01-01T00:02:00Z\"}");
        long t0 = Instant.parse("2030-01-01T00:00:00Z").toEpochMilli();
        List<GenericRecord> rows = List.of(row(1, 1, 1, "", 0, 2, 2, t0),row(0, 1, 1, "OHT-EX-01", 0, 2, 2, t0), row(1, 0, 1, "", t0, 2, 2, 0));
        assertThat(LogStatsReader.response(q, false, rows, clock.instant())).containsEntry("total", 2L).containsEntry("errors", 2L);
        List<GenericRecord> failed = List.of(failure(1, 1, 1, "", "", 0, 2), failure(0, 1, 1, "OHT-EX-01", "", 0, 2),
                failure(1, 0, 1, "", "", t0, 2), failure(1, 1, 0, "", "INVALID_FIELD", 0, 2));
        assertThat(LogStatsReader.response(q, true, failed, clock.instant())).containsEntry("total", 2L);
    }

    @Test void timeoutAndMemoryErrorsKeepTheirMeaning() {
        var q = stats("{}");
        when(base.query(anyString(), anyMap(), anyString(), any(Duration.class), anyMap()))
                .thenThrow(new StoreException("query failed", 159))
                .thenThrow(new StoreException("query failed", 241))
                .thenThrow(new StoreException("query failed: connection refused"));
        assertThatThrownBy(() -> reader.stats(q, false)).isInstanceOfSatisfying(StatsException.class,
                e -> assertThat(e.code()).isEqualTo("STATS_TIMEOUT"));
        assertThatThrownBy(() -> reader.stats(q, false)).isInstanceOfSatisfying(StatsException.class,
                e -> assertThat(e.code()).isEqualTo("STATS_MEMORY_LIMIT"));
        assertThatThrownBy(() -> reader.stats(q, false)).isExactlyInstanceOf(StoreException.class);
        // 실패한 뒤에도 자리가 남아 있다
        when(base.query(anyString(), anyMap(), anyString(), any(Duration.class), anyMap())).thenReturn(List.of());
        assertThat(reader.stats(q, false)).containsEntry("total", 0L);
    }

    @Test void concurrencyLimitIsSeparateAndRejectsImmediately() {
        var q = stats("{}");
        AtomicInteger depth = new AtomicInteger();
        List<Throwable> inner = new ArrayList<>();
        when(base.query(anyString(), anyMap(), anyString(), any(Duration.class), anyMap())).thenAnswer(inv -> {
            if (depth.incrementAndGet() < LogStatsReader.CONCURRENCY + 1) {
                try { reader.stats(q, false); } catch (Throwable t) { inner.add(t); }
            }
            return List.of();
        });
        reader.stats(q, false);
        assertThat(inner).singleElement().isInstanceOfSatisfying(StatsException.class,
                e -> assertThat(e.code()).isEqualTo("STATS_BUSY"));
    }

    @Test void storeExceptionKeepsTheServerCodeOnly() {
        assertThat(StoreException.serverCode(new RuntimeException(new com.clickhouse.client.api.ServerException(159, "secret row", 500, "q"))))
                .isEqualTo(159);
        assertThat(StoreException.of("query", new RuntimeException("x")).serverCode()).isZero();
    }

    private static GenericRecord row(int gd, int gb, int gr, String device, long bucket, long total, long errors, long last) {
        GenericRecord r = mock(GenericRecord.class);
        when(r.getInteger("g_device")).thenReturn(gd);
        when(r.getInteger("g_bucket")).thenReturn(gb);
        when(r.getInteger("g_reason")).thenReturn(gr);
        when(r.getString("device_id")).thenReturn(device);
        when(r.getLong("bucket_ms")).thenReturn(bucket);
        when(r.getLong("total")).thenReturn(total);
        when(r.getLong("errors")).thenReturn(errors);
        when(r.getLong("last_error_ms")).thenReturn(last);
        return r;
    }

    private static GenericRecord failure(int gd, int gb, int gr, String device, String reason, long bucket, long total) {
        GenericRecord r = row(gd, gb, gr, device, bucket, total, 0, 0);
        when(r.getString("failure_reason")).thenReturn(reason);
        return r;
    }
}
