package ssafy.a508.logcollector.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.doReturn;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.any;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import com.clickhouse.client.api.query.GenericRecord;
import org.junit.jupiter.api.Test;
import ssafy.a508.logcollector.api.BadQueryException;
import ssafy.a508.logcollector.api.DocumentedLogQuery;
import tools.jackson.databind.ObjectMapper;

class DocumentedLogReaderTest {
    private final ObjectMapper mapper = new ObjectMapper();
    private final Clock clock = Clock.fixed(Instant.parse("2030-01-02T00:00:00Z"), ZoneOffset.UTC);
    private final LogReader base = mock(LogReader.class);
    private final DocumentedLogReader reader;
    DocumentedLogReaderTest() {
        when(base.noiseColumn()).thenReturn("'none' AS noise_class");
        when(base.noiseColumn(false)).thenReturn("'none' AS noise_class");
        when(base.noiseColumn(true)).thenReturn("'none' AS noise_class");
        reader = new DocumentedLogReader(base, new StoreProperties(new StoreProperties.Clickhouse(
                "http://localhost:8123", "u", "p", "oht", "logs_v2", Duration.ofSeconds(30), Duration.ofSeconds(10))), mapper,
                new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
    }
    private DocumentedLogQuery parse(String json) {
        return DocumentedLogQuery.of(mapper.readValue(json, DocumentedLogQuery.Request.class), clock);
    }
    @Test void lightListUsesLiteralSubstringAndFourPartTimeBoundedCursor() {
        var q = parse("""
                {"from":"2030-01-01T00:00:00Z","to":"2030-01-02T00:00:00Z",
                 "device_ids":["OHT-TEST"],"text":"a%_\\\\b","limit":50,
                 "cursor":{"event_time":"2030-01-01T12:00:00Z","device_id":"OHT-TEST","source":"synthetic.jsonl","offset":12}}
                """);
        var built = reader.build(q, false);
        assertThat(built.sql()).contains("search_text LIKE {text:String}", "event_time <=", "(event_time, device_id, source, `offset`) <",
                "ORDER BY event_time DESC, device_id DESC, source DESC, `offset` DESC")
                .doesNotContain("raw", "data_json", "toJSONString(data)", "position(", "OFFSET");
        assertThat(built.parameters().get("text")).isEqualTo("%a\\%\\_\\\\b%");
        assertThat(built.parameters().get("limit")).isEqualTo(51);
    }
    @Test void nativeDataAndSeparateColumnsUseTypedConditions() {
        var built = reader.build(parse("""
                {"only_errors":true,"method":"SyntheticMethod","carrier_id":{"value":"C_%","match":"prefix"},
                 "data":[{"path":"core_heat","op":">=","value":70}]}
                """), false);
        assertThat(built.sql()).contains("is_error = 1", "method = {method:String}", "carrier_id LIKE", "dynamicElement(data.`core_heat`");
        assertThat(built.parameters().get("carrier_id")).isEqualTo("C\\_\\%%");
    }
    @Test void pathsUnknownFieldsAndTimeBoundsAreRejected() {
        assertThatThrownBy(() -> parse("{\"data\":[{\"path\":\"loggers.logger\",\"op\":\"=\",\"value\":\"SIDEA\"}]}"))
                .isInstanceOf(BadQueryException.class);
        assertThatThrownBy(() -> parse("{\"data\":[{\"path\":\"carrier\",\"op\":\"=\",\"value\":\"x\"}]}"))
                .isInstanceOf(BadQueryException.class);
        assertThatThrownBy(() -> parse("{\"data\":[{\"path\":\"not_in_contract\",\"op\":\"=\",\"value\":1}]}"))
                .isInstanceOf(BadQueryException.class);
        assertThatThrownBy(() -> parse("{\"data\":[{\"path\":\"core_heat` OR 1\",\"op\":\"=\",\"value\":1}]}"))
                .isInstanceOf(BadQueryException.class);
        assertThatThrownBy(() -> parse("{\"from\":\"2030-01-02T00:00:00Z\",\"to\":\"2030-01-01T00:00:00Z\"}"))
                .isInstanceOf(BadQueryException.class);
        assertThatThrownBy(() -> parse("{\"limit\":501}")) .isInstanceOf(BadQueryException.class);
        assertThatThrownBy(() -> parse("{\"deviceIds\":[\"wrong-contract\"]}")) .isInstanceOf(RuntimeException.class);
    }
    @Test void failureSearchUsesSeparateTableWithoutRawSubstringSearch() {
        var built = reader.build(parse("{\"text\":\"synthetic\",\"data\":[{\"path\":\"phase\",\"op\":\"=\",\"value\":\"end\"}]}"), true);
        assertThat(built.sql()).contains("FROM log_failures WHERE", "failure_reason", "JSONType(failure_data",
                        DocumentedLogReader.ONE_PER_LINE + " LIMIT {limit:UInt32}")
                .doesNotContain("raw LIKE", "dynamicElement", "FINAL");
    }

    /** 결정 0055: 상세는 FINAL 없이 식별자로 가장 늦게 저장된 사본 하나를 읽는다(두 테이블 모두). */
    @Test void detailReadsTheLatestStoredCopyWithoutFinal() {
        List<String> seen = new ArrayList<>();
        when(base.query(anyString(), anyMap())).thenAnswer(inv -> { seen.add(inv.getArgument(0)); return List.of(); });
        assertThatThrownBy(() -> reader.detail("OHT-TEST", "synthetic.jsonl", 1, null))
                .isInstanceOf(ssafy.a508.logcollector.api.LogNotFoundException.class);
        assertThat(seen).hasSize(2).allSatisfy(s -> assertThat(s).doesNotContain("FINAL")
                .endsWith("`offset`={offset:UInt64} ORDER BY stored_at DESC LIMIT 1"));
        assertThat(seen.get(1)).contains("FROM log_failures WHERE");
    }

    @Test void booleanParametersStayIntegerForBothTables() {
        for (boolean failures : List.of(false, true)) for (boolean value : List.of(false, true)) {
            var built = reader.build(parse("{\"data\":[{\"path\":\"phase\",\"op\":\"=\",\"value\":" + value + "}]}"), failures);
            assertThat(built.parameters().get("value0")).isInstanceOf(Integer.class).isEqualTo(value ? 1 : 0);
            assertThat(built.sql()).contains("{value0:UInt8}");
        }
    }

    /** Rows are timed relative to 23:59:00 on the last day of the default one-day window (clock 2030-01-02T00:00Z). */
    private static final long T0 = Instant.parse("2030-01-01T23:59:00Z").toEpochMilli();

    private GenericRecord row(long offset, int second) {
        GenericRecord r = mock(GenericRecord.class);
        when(r.getString("device_id")).thenReturn("OHT-TEST");
        when(r.getString("source")).thenReturn("synthetic.jsonl");
        when(r.getLong("offset_value")).thenReturn(offset);
        when(r.getLong("event_ms")).thenReturn(T0 + second * 1000L);
        return r;
    }

    /** Sort key of a fake row (one device and source, so time then offset), compared newest first. */
    private static int compare(GenericRecord r, long time, long offset) {
        long t = r.getLong("event_ms");
        return t != time ? Long.compare(t, time) : Long.compare(r.getLong("offset_value"), offset);
    }

    /**
     * Fake ClickHouse for one device/source. {@code physical} (all stored versions) answers the candidate stage inside
     * the slice [from, to) below scan_upper, newest first, with LIMIT; {@code finals} (the FINAL view) answers the
     * verified stage for the bound identities inside [scan_lower, scan_upper). Records every statement and parameters.
     */
    private final class Fake {
        final List<GenericRecord> physical;
        final List<GenericRecord> finals;
        final List<String> statements = new ArrayList<>();
        final List<Map<String, Object>> parameters = new ArrayList<>();
        final List<Duration> limits = new ArrayList<>();
        Runnable tick = () -> { };

        Fake(List<GenericRecord> physical, List<GenericRecord> finals) {
            this.physical = physical;
            this.finals = finals;
            when(base.query(anyString(), anyMap(), anyString(), any(Duration.class))).thenAnswer(inv -> {
                limits.add(inv.getArgument(3));
                tick.run();
                return answer(inv.getArgument(0), inv.getArgument(1));
            });
        }

        List<GenericRecord> answer(String sql, Map<String, Object> p) {
            statements.add(sql);
            parameters.add(p);
            List<GenericRecord> pool;
            if (sql.contains("sto403_candidates")) {
                long from = (Long) p.get("from"), to = (Long) p.get("to");
                pool = physical.stream().filter(r -> r.getLong("event_ms") >= from && r.getLong("event_ms") < to).toList();
            } else {
                Set<Long> ids = new HashSet<>();
                p.forEach((k, v) -> { if (k.startsWith("candidate") && k.endsWith("_offset")) ids.add((Long) v); });
                pool = finals.stream().filter(r -> ids.contains(r.getLong("offset_value"))).toList();
            }
            return pool.stream()
                    .filter(r -> !p.containsKey("scan_upper_time")
                            || compare(r, (Long) p.get("scan_upper_time"), (Long) p.get("scan_upper_offset")) < 0)
                    .filter(r -> !p.containsKey("scan_lower_time")
                            || compare(r, (Long) p.get("scan_lower_time"), (Long) p.get("scan_lower_offset")) >= 0)
                    .sorted((a, b) -> compare(b, a.getLong("event_ms"), a.getLong("offset_value")))
                    .limit((Integer) p.get("limit"))
                    .toList();
        }

        long count(String stage) {
            return statements.stream().filter(s -> s.contains(stage)).count();
        }

        List<Map<String, Object>> parameters(String stage) {
            List<Map<String, Object>> out = new ArrayList<>();
            for (int i = 0; i < statements.size(); i++) if (statements.get(i).contains(stage)) out.add(parameters.get(i));
            return out;
        }
    }

    @Test void rejectedCandidatesDoNotTruncatePage() {
        GenericRecord old = row(1, 9), a = row(2, 7), b = row(3, 6), c = row(4, 5);
        Fake fake = new Fake(List.of(old, a, b, c), List.of(a, b, c)); // latest version of 1 no longer matches
        var page = reader.search(parse("{\"limit\":2,\"text\":\"needle\"}"), false);
        assertThat(page.rows()).extracting(r -> r.get("offset")).containsExactly(2L, 3L);
        assertThat(page.next_cursor().offset()).isEqualTo(3L);
        assertThat(fake.statements.getFirst()).contains("sto403_candidates", "search_text LIKE").doesNotContain(" FINAL");
        assertThat(fake.statements.stream().filter(s -> s.contains("sto403_verified")).findFirst().orElseThrow())
                .contains("search_text LIKE", "scan_lower", " AND (device_id, event_time, source, `offset`) IN (",
                        "fromUnixTimestamp64Milli({candidate0_time:Int64}, 'UTC')", DocumentedLogReader.ONE_PER_LINE)
                .doesNotContain("FINAL");
    }

    /** 결정 0055: 같은 줄의 물리 사본은 2단계 전에 앱에서 한 번만 남기고, LIMIT은 서로 다른 줄 수다. */
    @Test void physicalCopiesAreDedupedBeforeStageTwo() {
        GenericRecord a = row(1, 9), copy = row(1, 9), b = row(2, 8), c = row(3, 7);
        Fake fake = new Fake(List.of(a, copy, b, c), List.of(a, b, c));
        var page = reader.search(parse("{\"limit\":2}"), false);
        assertThat(page.rows()).extracting(r -> r.get("offset")).containsExactly(1L, 2L);
        assertThat(page.next_cursor().offset()).isEqualTo(2L);
        Map<String, Object> first = fake.parameters("sto403_verified").getFirst();
        assertThat(first).containsEntry("limit", 2).containsKeys("candidate0_time", "candidate1_offset")
                .doesNotContainKey("candidate2_offset");
        // 실패 테이블은 정렬 키 (device_id, source, offset) 튜플로 찾는다
        Fake failed = new Fake(List.of(a, copy, b, c), List.of(a, b, c));
        reader.search(parse("{\"limit\":2}"), true);
        assertThat(failed.statements.stream().filter(s -> s.contains("sto403_verified")).findFirst().orElseThrow())
                .contains(" AND (device_id, source, `offset`) IN (", DocumentedLogReader.ONE_PER_LINE)
                .doesNotContain("candidate0_time", "FINAL");
    }

    @Test void onlyNormalVerifiedStageSkipsSearchTextIndex() {
        GenericRecord a = row(1, 9), b = row(2, 8);
        Fake normal = new Fake(List.of(a, b), List.of(a, b));
        reader.search(parse("{\"limit\":1,\"text\":\"needle\"}"), false);
        for (String s : normal.statements) {
            if (s.contains("sto403_verified")) assertThat(s).endsWith(DocumentedLogReader.VERIFY_SETTINGS);
            else assertThat(s).doesNotContain("ignore_data_skipping_indices");
        }
        assertThat(normal.count("sto403_verified")).isPositive();
        Fake failed = new Fake(List.of(a, b), List.of(a, b));
        reader.search(parse("{\"limit\":1,\"text\":\"needle\"}"), true);
        assertThat(failed.statements).noneMatch(s -> s.contains("ignore_data_skipping_indices"));
        assertThat(reader.build(parse("{\"text\":\"needle\"}"), false).sql()).doesNotContain("ignore_data_skipping_indices");
    }

    @Test void concurrentReparseCannotDuplicateIdentityOrHideRemainingCandidate() {
        GenericRecord first = row(1, 9), old = row(2, 8), changed = row(1, 7), b = row(3, 6), c = row(4, 5);
        new Fake(List.of(first, old, changed, b, c), List.of(changed, b, c));
        var page = reader.search(parse("{\"limit\":2}"), false);
        assertThat(page.rows()).extracting(r -> r.get("offset")).containsExactly(1L, 3L);
        assertThat(page.next_cursor().offset()).isEqualTo(3L);
    }

    @Test void exhaustedPhysicalRangeReturnsNullCursorAfterFinalRejection() {
        GenericRecord old = row(1, 9), current = row(2, 8);
        new Fake(List.of(old, current), List.of(current));
        var page = reader.search(parse("{\"limit\":2}"), true);
        assertThat(page.rows()).extracting(r -> r.get("offset")).containsExactly(2L);
        assertThat(page.next_cursor()).isNull();
    }

    @Test void queryFailureAfterSomeMatchesNeverReturnsPartialSuccess() {
        GenericRecord first = row(1, 9), old = row(2, 8);
        AtomicInteger verified = new AtomicInteger();
        when(base.query(anyString(), anyMap(), anyString(), any(Duration.class))).thenAnswer(inv -> {
            String sql = inv.getArgument(0);
            if (sql.contains("sto403_candidates")) return List.of(first, old, old);
            if (verified.getAndIncrement() == 0) return List.of(first);
            throw new StoreException("synthetic query failure");
        });
        assertThatThrownBy(() -> reader.search(parse("{\"limit\":2}"), false)).isInstanceOf(StoreException.class);
        // Failure must also release the shared concurrency permit.
        doReturn(List.of()).when(base).query(anyString(), anyMap(), anyString(), any(Duration.class));
        for (int i = 0; i < 5; i++) assertThat(reader.search(parse("{}"), false).rows()).isEmpty();
    }

    @Test void multipleVerifiedChunksCannotExceedCombinedResultByteLimit() {
        GenericRecord a = row(1, 9), b = row(2, 8), c = row(3, 7);
        for (GenericRecord r : List.of(a, b, c)) when(r.getString("search_text")).thenReturn("x".repeat(3 * 1024 * 1024));
        new Fake(List.of(a, b, c), List.of(a, b, c));
        assertThatThrownBy(() -> reader.search(parse("{\"limit\":2}"), false))
                .isInstanceOf(StoreException.class).hasMessageContaining("byte limit");
    }

    @Test void fiveHundredRowsUseOneCandidateScanAndBoundedVerifyBindings() {
        List<GenericRecord> all = new ArrayList<>();
        for (int i = 501; i > 0; i--) all.add(row(i, 9));
        Fake fake = new Fake(all, all);
        var page = reader.search(parse("{\"limit\":500}"), false);
        assertThat(page.rows()).hasSize(500);
        assertThat(page.rows().getFirst().get("offset")).isEqualTo(501L);
        assertThat(page.rows().getLast().get("offset")).isEqualTo(2L);
        assertThat(page.next_cursor().offset()).isEqualTo(2L);
        // DSH-501: one candidate scan for the whole page (all rows are in the newest 5-minute slice); verify in 128s.
        assertThat(fake.count("sto403_candidates")).isEqualTo(1);
        assertThat(fake.parameters("sto403_candidates").getFirst().get("limit")).isEqualTo(501);
        assertThat(fake.count("sto403_verified")).isEqualTo(4);
        for (Map<String, Object> p : fake.parameters("sto403_verified")) {
            assertThat((Integer) p.get("limit")).isLessThanOrEqualTo(DocumentedLogReader.CANDIDATE_BATCH_SIZE);
            assertThat(p.size()).isLessThan(1000);
        }
    }

    @Test void candidatesAreSlicedNewestFirstAndWidenWithoutGaps() {
        long to = Instant.parse("2030-01-02T00:00:00Z").toEpochMilli();
        GenericRecord recent = row(2, 50), older = row(1, -3 * 3600); // 23:59:50 and about three hours earlier
        Fake fake = new Fake(List.of(recent, older), List.of(recent, older));
        var page = reader.search(parse("{\"limit\":5}"), false);
        assertThat(page.rows()).extracting(r -> r.get("offset")).containsExactly(2L, 1L);
        List<Map<String, Object>> slices = fake.parameters("sto403_candidates");
        assertThat(slices.getFirst().get("to")).isEqualTo(to);
        assertThat(slices.getFirst().get("from")).isEqualTo(to - DocumentedLogReader.FIRST_SLICE_MILLIS);
        for (int i = 1; i < slices.size(); i++) {
            assertThat(slices.get(i).get("to")).isEqualTo(slices.get(i - 1).get("from"));
            long width = (Long) slices.get(i).get("to") - (Long) slices.get(i).get("from");
            long previous = (Long) slices.get(i - 1).get("to") - (Long) slices.get(i - 1).get("from");
            assertThat(width).isLessThanOrEqualTo(previous * 2);
        }
        assertThat(slices.getLast().get("from")).isEqualTo(Instant.parse("2030-01-01T00:00:00Z").toEpochMilli());
    }

    @Test void plentifulMatchesStopAtTheFirstSlice() {
        List<GenericRecord> all = new ArrayList<>();
        for (int i = 60; i > 0; i--) all.add(row(i, i)); // one per second in the newest minute
        Fake fake = new Fake(all, all);
        reader.search(parse("{\"limit\":10}"), false);
        assertThat(fake.count("sto403_candidates")).isEqualTo(1);
    }

    @Test void cursorPageStartsSlicingAtTheCursor() {
        GenericRecord a = row(3, 30), b = row(2, 20), c = row(1, 10);
        Fake fake = new Fake(List.of(a, b, c), List.of(a, b, c));
        reader.search(parse("""
                {"limit":1,"cursor":{"event_time":"2030-01-01T23:59:30Z","device_id":"OHT-TEST","source":"synthetic.jsonl","offset":3}}
                """), false);
        assertThat(fake.parameters("sto403_candidates").getFirst().get("to"))
                .isEqualTo(Instant.parse("2030-01-01T23:59:30Z").toEpochMilli() + 1);
        assertThat(fake.statements.getFirst()).contains("cursor_time");
    }

    @Test void errorLevelsUseTheIsErrorIndexAndOtherLevelsDoNot() {
        assertThat(reader.build(parse("{\"levels\":[\"ERROR\",\"FATAL\"]}"), false).sql()).contains("is_error = 1", "level IN");
        assertThat(reader.build(parse("{\"levels\":[\"FATAL\"]}"), true).sql()).contains("is_error = 1");
        assertThat(reader.build(parse("{\"levels\":[\"ERROR\",\"WARN\"]}"), false).sql()).doesNotContain("is_error = 1");
        assertThat(reader.build(parse("{\"levels\":[\"INFO\"]}"), false).sql()).doesNotContain("is_error = 1");
    }

    @Test void windowLongerThanSevenDaysIsStillRejected() {
        assertThatThrownBy(() -> parse("{\"from\":\"2029-12-01T00:00:00Z\"}")).isInstanceOf(BadQueryException.class);
    }

    private DocumentedLogReader timed(AtomicLong now) {
        return new DocumentedLogReader(base, new StoreProperties(new StoreProperties.Clickhouse(
                "http://localhost:8123", "u", "p", "oht", "logs_v2", Duration.ofSeconds(30), Duration.ofSeconds(10))), mapper,
                new io.micrometer.core.instrument.simple.SimpleMeterRegistry(), now::get);
    }

    /** DSH-508: the whole request stays inside query-timeout (10 s here); each query gets only the time left. */
    @Test void eachQueryGetsOnlyTheTimeLeftAndTheRequestFailsInsteadOfReturningPartialRows() {
        AtomicLong now = new AtomicLong();
        var timed = timed(now);
        List<GenericRecord> all = new ArrayList<>();
        for (int i = 501; i > 0; i--) all.add(row(i, 9));
        Fake fake = new Fake(all, all);
        fake.tick = () -> now.addAndGet(Duration.ofSeconds(3).toNanos()); // 3 s per query
        assertThatThrownBy(() -> timed.search(parse("{\"limit\":500}"), false))
                .isInstanceOf(StoreException.class).hasMessageContaining("search time limit");
        // one candidate scan + 4 verify chunks are needed; the 5th query would start after 12 s and is never sent.
        assertThat(fake.limits).containsExactly(Duration.ofSeconds(10), Duration.ofSeconds(7), Duration.ofSeconds(4),
                Duration.ofSeconds(1));
        // Failure must also release the shared concurrency permit.
        doReturn(List.of()).when(base).query(anyString(), anyMap(), anyString(), any(Duration.class));
        for (int i = 0; i < 5; i++) assertThat(timed.search(parse("{}"), false).rows()).isEmpty();
    }

    @Test void searchWithinTheDeadlineIsUnchanged() {
        AtomicLong now = new AtomicLong();
        var timed = timed(now);
        List<GenericRecord> all = new ArrayList<>();
        for (int i = 501; i > 0; i--) all.add(row(i, 9));
        Fake fake = new Fake(all, all);
        fake.tick = () -> now.addAndGet(Duration.ofMillis(1200).toNanos()); // 5 queries x 1.2 s = 6 s
        assertThat(timed.search(parse("{\"limit\":500}"), false).rows()).hasSize(500);
        assertThat(fake.statements).hasSize(5);
    }
}
