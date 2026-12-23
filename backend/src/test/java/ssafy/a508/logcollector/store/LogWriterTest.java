package ssafy.a508.logcollector.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowableOfType;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.AbstractList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.DataStreamWriter;
import com.clickhouse.client.api.insert.InsertResponse;
import com.clickhouse.client.api.insert.InsertSettings;
import com.clickhouse.data.ClickHouseFormat;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import ssafy.a508.logcollector.pipeline.LogEvent;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

class LogWriterTest {

    private final JsonMapper mapper = JsonMapper.builder().build();
    private final LogWriter writer = new LogWriter(mock(Client.class), mapper,
            new StoreProperties(new StoreProperties.Clickhouse("http://x", "u", "p", "oht", "logs",
                    Duration.ofSeconds(1), Duration.ofSeconds(1))));

    static LogEvent event(long offset, String raw) {
        return new LogEvent(1, "TEST-0001", "run-a/TEST-0001/SideLogger/SIDEA_20300101_00.jsonl", offset, "SideLogger",
                "SIDEA", Instant.parse("2030-01-01T00:00:01.123456Z"), Instant.parse("2030-01-01T00:00:02.5Z"),
                Instant.parse("2030-01-01T00:00:00.007Z"), "raw", "INFO", "DEV", "NOTES", "{\"mth\":\"m\"}", "VALID",
                "", raw);
    }

    @Test
    @DisplayName("UTF-8 JSONEachRow의 시간·raw·열 계약을 보존한다. stored_at은 DB 기본값에 맡긴다")
    void 배치_본문() throws IOException {
        byte[] body = body(List.of(event(0, "a"), event(10, "{\"한글\":  \"공백\"}")));
        String[] lines = new String(body, StandardCharsets.UTF_8).split("\n");
        assertThat(lines).hasSize(2);

        JsonNode row = mapper.readTree(lines[1]);
        assertThat(row.get("offset").asLong()).isEqualTo(10);
        assertThat(row.get("collected_at").asString()).isEqualTo("2030-01-01 00:00:01.123456");
        assertThat(row.get("received_at").asString()).isEqualTo("2030-01-01 00:00:02.500");
        assertThat(row.get("event_time").asString()).isEqualTo("2030-01-01 00:00:00.007");
        assertThat(row.get("raw").asString()).isEqualTo("{\"한글\":  \"공백\"}");
        assertThat(row.has("stored_at")).isFalse();
    }

    // ---- SRV-212: 저장 전용 작업 스레드 · deadline · 자원 상한 (client는 mock, 입력은 합성) ----

    static final String MARKER = "synthetic-payload-marker";

    @Test
    @DisplayName("실패 테이블에는 기존 메타데이터·원문과 원문을 포함하지 않는 실패 코드를 보낸다")
    void 열_구조() throws IOException {
        assertThat(mapper.readTree(body(List.of(event(3, "a")))).propertyNames()).containsExactly("schema_version", "device_id",
                "source", "offset", "log_family", "log_type", "collected_at", "received_at", "event_time",
                "event_time_source", "level", "event_group", "event_name", "data_json", "parse_status",
                "parse_error", "raw", "failure_reason");
    }

    private byte[] body(List<LogEvent> events) throws IOException {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        writer.writeJsonEachRow(prepared(events), output, () -> false, true);
        return output.toByteArray();
    }

    private static List<LogWriter.PreparedLog> prepared(List<LogEvent> events) {
        return new AbstractList<>() {
            public int size() { return events.size(); }
            public LogWriter.PreparedLog get(int index) {
                LogEvent event = events.get(index);
                return new LogWriter.PreparedLog(event, LogBodyCodec.encode(event));
            }
        };
    }

    static LogEvent normalEvent(long offset) {
        return event(offset, "{\"time\":\"2030-01-01T00:00:00.007Z\",\"lvl\":\"INFO\","
                + "\"grp\":\"DEV\",\"ev\":\"NOTES\",\"data\":{\"mth\":\"m\"}}");
    }

    @Test
    @DisplayName("정상·실패를 테이블당 bulk 한 번으로 분리하고 두 응답 정리 뒤에만 성공한다")
    void 정상_실패_분리() {
        Client client = mock(Client.class);
        List<String> tables = new CopyOnWriteArrayList<>();
        List<JsonNode> rows = new CopyOnWriteArrayList<>();
        List<String> queryIds = new CopyOnWriteArrayList<>();
        AtomicInteger closedResponses = new AtomicInteger();
        stubInsert(client, inv -> {
            assertThat(closedResponses.get()).isEqualTo(tables.size());
            tables.add(inv.getArgument(0, String.class));
            queryIds.add(inv.getArgument(4, InsertSettings.class).getQueryId());
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            inv.getArgument(2, DataStreamWriter.class).onOutput(out);
            for (String line : out.toString(StandardCharsets.UTF_8).split("\n")) {
                JsonNode row = mapper.readTree(line);
                // Assert the actual serialized row matches the SQL column list, including EPHEMERAL inputs.
                List<String> columns = inv.getArgument(1);
                assertThat(columns).containsExactlyElementsOf(row.propertyNames());
                assertThat(columns).doesNotHaveDuplicates();
                rows.add(row);
            }
            InsertResponse response = mock(InsertResponse.class);
            doAnswer(close -> { closedResponses.incrementAndGet(); return null; }).when(response).close();
            return CompletableFuture.completedFuture(response);
        });
        try (LogWriter w = new LogWriter(client, mapper, props(Duration.ofSeconds(5)))) {
            w.insertBatch(List.of(normalEvent(0), event(1, "synthetic broken raw"), normalEvent(2)));
            assertThat(tables).containsExactly("logs", "log_failures");
            assertThat(closedResponses.get()).isEqualTo(2);
            assertThat(queryIds).doesNotHaveDuplicates();
            assertThat(rows).hasSize(3);
            assertThat(rows.get(0).has("raw")).isFalse();
            assertThat(rows.get(0).has("data_json")).isFalse();
            assertThat(rows.get(0).get("raw_input").asString()).isEqualTo(normalEvent(0).raw());
            assertThat(rows.get(0).get("data_input").asString()).isEqualTo("{\"mth\":\"m\"}");
            assertThat(rows.get(0).get("shape").asString()).contains("\"mth\":}");
            assertThat(rows.get(2).get("raw").asString()).isEqualTo("synthetic broken raw");
            assertThat(rows.get(2).get("failure_reason").asString()).isEqualTo("INVALID_JSON_OR_VALUE");
            assertThat(rows.get(2).has("raw_input")).isFalse();
        }
    }

    @Test
    @DisplayName("실패 테이블 DB 오류는 전체 배치를 실패시켜 Kafka 재시도를 유지한다")
    void 실패_테이블_장애() {
        Client client = mock(Client.class);
        List<String> tables = new CopyOnWriteArrayList<>();
        stubInsert(client, inv -> {
            String table = inv.getArgument(0, String.class);
            tables.add(table);
            inv.getArgument(2, DataStreamWriter.class).onOutput(OutputStream.nullOutputStream());
            return table.equals("log_failures")
                    ? CompletableFuture.failedFuture(new IOException(MARKER)) : ok();
        });
        SimpleMeterRegistry meters = new SimpleMeterRegistry();
        try (LogWriter w = new LogWriter(client, mapper, props(Duration.ofSeconds(5)), 1, meters, Thread::new)) {
            assertThatThrownBy(() -> w.insertBatch(List.of(normalEvent(0), event(1, MARKER))))
                    .isExactlyInstanceOf(StoreException.class).hasNoCause().hasMessageNotContaining(MARKER);
            assertThat(tables).containsExactly("logs", "log_failures");
            assertThat(meters.get(LogWriter.INSERT_METER).tag("result", "ok").timer().count()).isZero();
            assertThat(meters.get(LogWriter.INSERT_METER).tag("result", "failed").timer().count()).isEqualTo(1);
            assertThat(w.availablePermits()).isEqualTo(1);
        }
    }

    @Test
    @DisplayName("두 번째 INSERT 시간 초과도 현재 실패 테이블 query_id를 취소한다")
    void 두번째_요청_취소() throws Exception {
        Client client = mock(Client.class);
        List<String> queryIds = new CopyOnWriteArrayList<>();
        CountDownLatch release = new CountDownLatch(1);
        stubInsert(client, inv -> {
            queryIds.add(inv.getArgument(4, InsertSettings.class).getQueryId());
            inv.getArgument(2, DataStreamWriter.class).onOutput(OutputStream.nullOutputStream());
            if (queryIds.size() == 2) { awaitIgnoringInterrupts(release); }
            return ok();
        });
        try (LogWriter w = new LogWriter(client, mapper, props(Duration.ofMillis(200)))) {
            try {
                assertThatThrownBy(() -> w.insertBatch(List.of(normalEvent(0), event(1, "broken"))))
                        .isExactlyInstanceOf(StoreException.class).hasMessageContaining("timed out");
                assertThat(queryIds).hasSize(2);
                verify(client, atLeast(1)).cancelTransportRequest(queryIds.get(1));
            } finally {
                release.countDown();
            }
            awaitTrue(() -> w.availablePermits() == 1, Duration.ofSeconds(5));
        }
    }

    @Test
    @DisplayName("shape 준비도 worker deadline에 포함되며 취소된 준비는 INSERT를 시작하지 않는다")
    void shape_준비_deadline() throws Exception {
        Client client = mock(Client.class);
        CountDownLatch release = new CountDownLatch(1);
        List<LogEvent> blocked = new AbstractList<>() {
            public int size() { return 1; }
            public LogEvent get(int index) {
                awaitIgnoringInterrupts(release);
                return normalEvent(0);
            }
        };
        try (LogWriter w = new LogWriter(client, mapper, props(Duration.ofMillis(200)))) {
            try {
                assertThatThrownBy(() -> w.insertBatch(blocked)).isExactlyInstanceOf(StoreException.class)
                        .hasMessageContaining("timed out");
                assertThat(w.availablePermits()).isZero();
            } finally {
                release.countDown();
            }
            awaitTrue(() -> w.availablePermits() == 1, Duration.ofSeconds(5));
            verify(client, never()).insert(anyString(), anyList(), any(DataStreamWriter.class), any(ClickHouseFormat.class),
                    any(InsertSettings.class));
        }
    }

    @Test
    @DisplayName("정상 배치는 첫 행만 준비하고 HTTP 출력 중 나머지 shape를 만들어 즉시 쓴다")
    void 정상_shape_점진적_준비() {
        Client client = mock(Client.class);
        int count = 5_000;
        AtomicInteger read = new AtomicInteger();
        AtomicInteger writes = new AtomicInteger();
        List<LogEvent> events = new AbstractList<>() {
            public int size() { return count; }
            public LogEvent get(int index) { read.incrementAndGet(); return normalEvent(index); }
        };
        stubInsert(client, inv -> {
            assertThat(inv.getArgument(0, String.class)).isEqualTo("logs");
            assertThat(read.get()).isEqualTo(1);
            inv.getArgument(2, DataStreamWriter.class).onOutput(new OutputStream() {
                public void write(int value) { throw new AssertionError("bulk output expected"); }
                public void write(byte[] bytes, int offset, int length) {
                    if (writes.getAndIncrement() == 0) { assertThat(read.get()).isLessThan(count); }
                    assertThat(length).isLessThanOrEqualTo(16 * 1024);
                }
            });
            return ok();
        });
        try (LogWriter w = new LogWriter(client, mapper, props(Duration.ofSeconds(10)))) {
            w.insertBatch(events);
            assertThat(read.get()).isEqualTo(count);
            assertThat(writes.get()).isPositive();
            verify(client, times(1)).insert(anyString(), anyList(), any(DataStreamWriter.class),
                    any(ClickHouseFormat.class), any(InsertSettings.class));
        }
    }

    @Test
    @DisplayName("정상 행이 없는 배치는 빈 정상 INSERT 없이 실패 테이블에 한 번만 쓴다")
    void 실패만_있는_배치() {
        Client client = mock(Client.class);
        stubInsert(client, inv -> {
            assertThat(inv.getArgument(0, String.class)).isEqualTo("log_failures");
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            inv.getArgument(2, DataStreamWriter.class).onOutput(out);
            assertThat(out.toString(StandardCharsets.UTF_8).lines().count()).isEqualTo(2);
            return ok();
        });
        try (LogWriter w = new LogWriter(client, mapper, props(Duration.ofSeconds(5)))) {
            w.insertBatch(List.of(event(0, "bad-a"), event(1, "bad-b")));
            verify(client, times(1)).insert(anyString(), anyList(), any(DataStreamWriter.class),
                    any(ClickHouseFormat.class), any(InsertSettings.class));
        }
    }

    @Test
    @DisplayName("앞부분과 스트리밍 중 만난 실패를 모두 모으고 정상 ACK 뒤에 저장한다")
    void 앞뒤_실패_분리() {
        Client client = mock(Client.class);
        List<String> tables = new ArrayList<>();
        List<List<Long>> offsets = new ArrayList<>();
        stubInsert(client, inv -> {
            tables.add(inv.getArgument(0, String.class));
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            inv.getArgument(2, DataStreamWriter.class).onOutput(out);
            offsets.add(out.toString(StandardCharsets.UTF_8).lines()
                    .map(line -> mapper.readTree(line).get("offset").asLong()).toList());
            return ok();
        });
        try (LogWriter w = new LogWriter(client, mapper, props(Duration.ofSeconds(5)))) {
            w.insertBatch(List.of(event(0, "bad-a"), normalEvent(1), event(2, "bad-b"), normalEvent(3)));
            assertThat(tables).containsExactly("logs", "log_failures");
            assertThat(offsets).containsExactly(List.of(1L, 3L), List.of(0L, 2L));
        }
    }

    @Test
    @DisplayName("정상 스트리밍 중 실패하면 모아 둔 실패 행도 보내지 않고 전체 배치를 재시도한다")
    void 정상_스트림_실패시_후속_생략() {
        Client client = mock(Client.class);
        List<String> tables = new ArrayList<>();
        stubInsert(client, inv -> {
            tables.add(inv.getArgument(0, String.class));
            inv.getArgument(2, DataStreamWriter.class).onOutput(new OutputStream() {
                public void write(int value) throws IOException { throw new IOException(MARKER); }
                public void write(byte[] bytes, int offset, int length) throws IOException { throw new IOException(MARKER); }
            });
            return ok();
        });
        try (LogWriter w = new LogWriter(client, mapper, props(Duration.ofSeconds(5)))) {
            assertThatThrownBy(() -> w.insertBatch(List.of(event(0, "bad-a"), normalEvent(1), event(2, "bad-b"))))
                    .isExactlyInstanceOf(StoreException.class).hasMessageNotContaining(MARKER).hasNoCause();
            assertThat(tables).containsExactly("logs");
            assertThat(w.availablePermits()).isEqualTo(1);
        }
    }

    @Test
    @DisplayName("큰 raw의 이스케이프·개행·보충 문자를 보존하고 JSON 행을 나누지 않는다")
    void 큰_raw_보존() throws IOException {
        String raw = "한글🙂\t\r\n\u0000\\\"".repeat(20_000);
        byte[] result = body(List.of(event(Long.MAX_VALUE, raw), event(0, "")));
        String[] lines = new String(result, StandardCharsets.UTF_8).split("\n");
        assertThat(lines).hasSize(2);
        JsonNode row = mapper.readTree(lines[0]);
        assertThat(row.get("raw").asString()).isEqualTo(raw);
        assertThat(row.get("offset").asLong()).isEqualTo(Long.MAX_VALUE);
        assertThat(row.get("data_json").asString()).isEqualTo("{\"mth\":\"m\"}");
    }

    @Test
    @DisplayName("배치를 다 읽기 전에 출력하고 큰 행도 작은 청크로 쓴다. SDK 스트림은 flush·close하지 않는다")
    void 점진적_출력() throws IOException {
        AtomicInteger read = new AtomicInteger();
        int count = 2_000;
        LogEvent large = event(0, "한글".repeat(20_000));
        List<LogEvent> events = new AbstractList<>() {
            public int size() { return count; }
            public LogEvent get(int i) { read.incrementAndGet(); return large; }
        };
        AtomicInteger writes = new AtomicInteger();
        OutputStream output = new OutputStream() {
            public void write(int b) { throw new AssertionError("bulk write expected"); }
            public void write(byte[] b, int off, int len) {
                if (writes.getAndIncrement() == 0) {
                    assertThat(read.get()).isLessThan(count);
                }
                assertThat(len).isLessThanOrEqualTo(16 * 1024);
            }
            public void flush() { throw new AssertionError("SDK owns flush"); }
            public void close() { throw new AssertionError("SDK owns close"); }
        };
        writer.writeJsonEachRow(prepared(events), output, () -> false, true);
        assertThat(read.get()).isEqualTo(count);
        assertThat(writes.get()).isGreaterThan(count);
    }

    @Test
    @DisplayName("출력 중 실패는 성공으로 반환하지 않고 원문을 숨긴다. close에서 실패한 출력에 다시 쓰지 않는다")
    void 스트림_출력_실패() {
        Client client = mock(Client.class);
        AtomicInteger writes = new AtomicInteger();
        stubInsert(client, inv -> {
            inv.getArgument(2, DataStreamWriter.class).onOutput(new OutputStream() {
                public void write(int b) throws IOException { throw new IOException(MARKER); }
                public void write(byte[] b, int off, int len) throws IOException {
                    if (writes.incrementAndGet() == 2) { throw new IOException(MARKER); }
                }
            });
            return ok();
        });
        try (LogWriter w = new LogWriter(client, mapper, props(Duration.ofSeconds(5)))) {
            assertThatThrownBy(() -> w.insertBatch(List.of(event(0, MARKER.repeat(10_000)))))
                    .isExactlyInstanceOf(StoreException.class).hasNoCause().hasMessageNotContaining(MARKER);
            assertThat(writes.get()).isEqualTo(2);
            assertThat(w.availablePermits()).isEqualTo(1);
        }
    }

    @Test
    @DisplayName("성공 기준 설정: async_insert · 오류 행 허용 · 모르는 열 무시를 모두 0으로 명시하고 시도마다 새 query_id")
    void 성공_기준_설정() {
        InsertSettings s = writer.insertSettings();
        assertThat(s.getAllSettings()).containsEntry("clickhouse_setting_async_insert", "0")
                .containsEntry("clickhouse_setting_input_format_allow_errors_num", "0")
                .containsEntry("clickhouse_setting_input_format_allow_errors_ratio", "0")
                .containsEntry("clickhouse_setting_input_format_skip_unknown_fields", "0")
                .containsEntry("clickhouse_setting_optimize_on_insert", "0")
                .containsEntry("clickhouse_setting_max_dynamic_subcolumns_in_json_type_parsing", "64");
        assertThat(s.getQueryId()).startsWith("oht-store-").isNotEqualTo(writer.insertSettings().getQueryId());
    }

    static StoreProperties props(Duration insertTimeout) {
        return new StoreProperties(new StoreProperties.Clickhouse("http://x", "u", "p", "oht", "logs",
                insertTimeout, Duration.ofSeconds(1)));
    }

    static void stubInsert(Client client, org.mockito.stubbing.Answer<?> answer) {
        when(client.insert(anyString(), anyList(), any(DataStreamWriter.class), any(ClickHouseFormat.class), any(InsertSettings.class)))
                .thenAnswer(answer);
    }

    static CompletableFuture<InsertResponse> ok() {
        return CompletableFuture.completedFuture(mock(InsertResponse.class));
    }

    /** interrupt · 취소에도 풀리지 않는 호출(서버가 응답을 붙잡고 client가 취소를 무시하는 상황의 대역). */
    static void awaitIgnoringInterrupts(CountDownLatch release) {
        boolean released = false;
        while (!released) {
            try {
                released = release.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
                // 작업 스레드 interrupt를 무시한다.
            }
        }
    }

    static void awaitTrue(BooleanSupplier condition, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("condition not met within " + timeout);
            }
            Thread.sleep(10);
        }
    }

    static Throwable runOn(String name, Runnable r) throws InterruptedException {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread t = new Thread(() -> {
            try {
                r.run();
            } catch (Throwable e) {
                failure.set(e);
            }
        }, name);
        t.start();
        t.join(10_000);
        assertThat(t.isAlive()).as("caller thread finished").isFalse();
        return failure.get();
    }

    @Test
    @DisplayName("본문 출력 중 막혀도 deadline에 실패한다. 작업이 풀릴 때까지 새 INSERT를 막고 뒤따르는 출력을 취소한다")
    void 직렬화_포함_deadline() throws Exception {
        Client client = mock(Client.class);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger writes = new AtomicInteger();
        stubInsert(client, inv -> {
            inv.getArgument(2, DataStreamWriter.class).onOutput(new OutputStream() {
                public void write(int b) { throw new AssertionError("bulk write expected"); }
                public void write(byte[] b, int off, int len) {
                    writes.incrementAndGet();
                    awaitIgnoringInterrupts(release);
                }
            });
            return ok();
        });
        try (LogWriter w = new LogWriter(client, mapper, props(Duration.ofMillis(200)))) {
            long start = System.nanoTime();
            assertThatThrownBy(() -> w.insertBatch(List.of(event(0, "a".repeat(100_000))))).isExactlyInstanceOf(StoreException.class)
                    .hasMessageContaining("timed out").hasNoCause();
            assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofMillis(1500));
            assertThat(w.availablePermits()).isZero();
            assertThatThrownBy(() -> w.insertBatch(List.of(event(1, "b"))))
                    .isExactlyInstanceOf(StoreException.class).hasMessageContaining("still being released");
            release.countDown();
            awaitTrue(() -> w.outstandingAttempts() == 0, Duration.ofSeconds(5));
            assertThat(writes.get()).isEqualTo(1);
            assertThat(w.availablePermits()).isEqualTo(1);
            verify(client, times(1)).insert(anyString(), anyList(), any(DataStreamWriter.class), any(ClickHouseFormat.class),
                    any(InsertSettings.class));
        } finally {
            release.countDown();
        }
    }

    @Test
    @DisplayName("취소를 무시하는 시도가 남아 있으면 같은 consumer의 재시도는 새 INSERT를 만들지 않고 매번 전송 취소를 다시 요청한다")
    void 반복_timeout_정리() throws Exception {
        Client client = mock(Client.class);
        CountDownLatch release = new CountDownLatch(1);
        List<String> queryIds = new CopyOnWriteArrayList<>();
        stubInsert(client, inv -> {
            queryIds.add(inv.getArgument(4, InsertSettings.class).getQueryId());
            if (queryIds.size() == 1) {
                awaitIgnoringInterrupts(release);
            }
            return ok();
        });
        LogWriter w = new LogWriter(client, mapper, props(Duration.ofMillis(200)));
        try {
            assertThatThrownBy(() -> w.insertBatch(List.of(event(0, "a")))).isExactlyInstanceOf(StoreException.class)
                    .hasMessageContaining("timed out").hasNoCause();
            for (int i = 0; i < 3; i++) {
                assertThatThrownBy(() -> w.insertBatch(List.of(event(0, "a"))))
                        .isExactlyInstanceOf(StoreException.class).hasMessageContaining("still being released");
            }
            assertThat(queryIds).hasSize(1);
            assertThat(w.outstandingAttempts()).isEqualTo(1);
            assertThat(w.availablePermits()).isZero();
            assertThat(w.largestWorkerCount()).isEqualTo(1);
            // 포기할 때 1번 + 재시도 3번
            verify(client, atLeast(4)).cancelTransportRequest(queryIds.getFirst());

            release.countDown();
            awaitTrue(() -> w.outstandingAttempts() == 0, Duration.ofSeconds(5));
            assertThat(w.availablePermits()).isEqualTo(1);
            w.insertBatch(List.of(event(0, "a")));
            assertThat(queryIds).hasSize(2);
            assertThat(w.largestWorkerCount()).isEqualTo(1);
        } finally {
            release.countDown();
            w.close();
        }
    }

    @Test
    @DisplayName("전체 허가 = consumer 수: 교체된 consumer가 남긴 시도도 세고, 새 consumer는 그 시도에 취소를 다시 요청한다")
    void 교체된_consumer() throws Exception {
        Client client = mock(Client.class);
        CountDownLatch release = new CountDownLatch(1);
        List<String> queryIds = new CopyOnWriteArrayList<>();
        stubInsert(client, inv -> {
            queryIds.add(inv.getArgument(4, InsertSettings.class).getQueryId());
            if (queryIds.size() <= 2) {
                awaitIgnoringInterrupts(release);
            }
            return ok();
        });
        LogWriter w = new LogWriter(client, mapper, props(Duration.ofMillis(200)), 2, new SimpleMeterRegistry(),
                Thread::new);
        try {
            // consumer 2개가 각자 시도를 남기고 사라진다.
            for (String name : List.of("old-consumer-1", "old-consumer-2")) {
                Throwable e = runOn(name, () -> w.insertBatch(List.of(event(0, "a"))));
                assertThat(e).isExactlyInstanceOf(StoreException.class).hasMessageContaining("timed out");
            }
            assertThat(w.outstandingAttempts()).isEqualTo(2);
            assertThat(w.availablePermits()).isZero();

            // 교체된 consumer: 허가가 없어 시작하지 않고, 남은 시도 둘에 전송 취소를 다시 요청한다.
            Throwable e = runOn("new-consumer", () -> w.insertBatch(List.of(event(0, "a"))));
            assertThat(e).isExactlyInstanceOf(StoreException.class).hasMessageContaining("capacity exhausted")
                    .hasNoCause();
            assertThat(queryIds).hasSize(2);
            for (String id : queryIds) {
                verify(client, atLeast(2)).cancelTransportRequest(id);
            }
            assertThat(w.largestWorkerCount()).isLessThanOrEqualTo(2);

            release.countDown();
            awaitTrue(() -> w.outstandingAttempts() == 0, Duration.ofSeconds(5));
            assertThat(w.availablePermits()).isEqualTo(2);
            assertThat(runOn("new-consumer", () -> w.insertBatch(List.of(event(0, "a"))))).isNull();
            assertThat(w.availablePermits()).isEqualTo(2);
        } finally {
            release.countDown();
            w.close();
        }
    }

    @Test
    @DisplayName("작업 스레드가 받기 전에 포기한 시도는 실행되지 않고 허가를 정확히 한 번 돌려준다")
    void 대기_중_취소() throws Exception {
        Client client = mock(Client.class);
        stubInsert(client, inv -> ok());
        CountDownLatch gate = new CountDownLatch(1);
        CountDownLatch workerReady = new CountDownLatch(1);
        AtomicInteger created = new AtomicInteger();
        // 작업 스레드가 늦게 뜨는 상황: 시도는 아직 시작 전이다.
        ThreadFactory late = r -> {
            created.incrementAndGet();
            Thread t = new Thread(() -> {
                try {
                    gate.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                workerReady.countDown();
                r.run();
            });
            t.setDaemon(true);
            return t;
        };
        LogWriter w = new LogWriter(client, mapper, props(Duration.ofSeconds(1)), 1, new SimpleMeterRegistry(), late);
        try {
            assertThatThrownBy(() -> w.insertBatch(List.of(event(0, "a")))).isExactlyInstanceOf(StoreException.class)
                    .hasMessageContaining("timed out");
            assertThat(w.availablePermits()).isEqualTo(1);
            assertThat(w.outstandingAttempts()).isZero();

            gate.countDown();
            assertThat(workerReady.await(5, TimeUnit.SECONDS)).isTrue();
            // 늦게 뜬 스레드가 취소된 작업을 건너뛴 뒤에도 허가는 1개(두 번 돌려주지 않는다).
            w.insertBatch(List.of(event(1, "b")));
            assertThat(w.availablePermits()).isEqualTo(1);
            verify(client, times(1)).insert(anyString(), anyList(), any(DataStreamWriter.class), any(ClickHouseFormat.class),
                    any(InsertSettings.class));
            assertThat(created.get()).isEqualTo(1);
        } finally {
            gate.countDown();
            w.close();
        }
    }

    @Test
    @DisplayName("빠른 연속 성공 1000회: 작업 스레드가 다음 작업을 받으러 돌아오기 전에 들어와도 거절하지 않는다")
    void 연속_성공() throws Exception {
        Client client = mock(Client.class);
        stubInsert(client, inv -> ok());
        LogWriter w = new LogWriter(client, mapper, props(Duration.ofSeconds(5)));
        try {
            for (int i = 0; i < 1000; i++) {
                w.insertBatch(List.of(event(i, "a")));
            }
            assertThat(w.availablePermits()).isEqualTo(1);
            assertThat(w.outstandingAttempts()).isZero();
            assertThat(w.largestWorkerCount()).isEqualTo(1);
        } finally {
            w.close();
        }

        // consumer 4개가 동시에
        LogWriter four = new LogWriter(client, mapper, props(Duration.ofSeconds(5)), 4, new SimpleMeterRegistry(),
                Thread::new);
        try {
            List<Thread> threads = new ArrayList<>();
            List<Throwable> failures = new CopyOnWriteArrayList<>();
            for (int c = 0; c < 4; c++) {
                Thread t = new Thread(() -> {
                    try {
                        for (int i = 0; i < 250; i++) {
                            four.insertBatch(List.of(event(i, "a")));
                        }
                    } catch (Throwable e) {
                        failures.add(e);
                    }
                });
                threads.add(t);
                t.start();
            }
            for (Thread t : threads) {
                t.join(30_000);
            }
            assertThat(failures).isEmpty();
            assertThat(four.availablePermits()).isEqualTo(4);
            assertThat(four.largestWorkerCount()).isLessThanOrEqualTo(4);
        } finally {
            four.close();
        }
    }

    @Test
    @DisplayName("close는 여러 번 불러도 되고, 닫힌 뒤 INSERT는 작업 스레드를 만들지 않고 바로 StoreException")
    void 종료_뒤_거절() {
        Client client = mock(Client.class);
        stubInsert(client, inv -> ok());
        LogWriter w = new LogWriter(client, mapper, props(Duration.ofSeconds(1)));
        w.close();
        w.close();
        assertThatThrownBy(() -> w.insertBatch(List.of(event(0, "a")))).isExactlyInstanceOf(StoreException.class)
                .hasMessageContaining("closed").hasNoCause();
        assertThat(w.largestWorkerCount()).isZero();
        assertThat(w.workersTerminated()).isTrue();
        verify(client, never()).insert(anyString(), anyList(), any(DataStreamWriter.class), any(ClickHouseFormat.class),
                any(InsertSettings.class));
    }

    @Test
    @DisplayName("진행 중 close: 기다리던 consumer는 StoreException, 작업 스레드가 정리된 뒤 close가 반환한다")
    void 진행_중_종료() throws Exception {
        Client client = mock(Client.class);
        CountDownLatch started = new CountDownLatch(1);
        stubInsert(client, inv -> {
            started.countDown();
            new CountDownLatch(1).await();
            return ok();
        });
        LogWriter w = new LogWriter(client, mapper, props(Duration.ofSeconds(10)));
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread consumer = new Thread(() -> {
            try {
                w.insertBatch(List.of(event(0, "a")));
            } catch (Throwable e) {
                failure.set(e);
            }
        });
        consumer.start();
        assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
        long start = System.nanoTime();
        w.close();
        consumer.join(5_000);
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(LogWriter.CLOSE_WAIT);
        assertThat(failure.get()).isExactlyInstanceOf(StoreException.class).hasNoCause();
        assertThat(w.workersTerminated()).isTrue();
        assertThat(w.availablePermits()).isEqualTo(1);
    }

    @Test
    @DisplayName("client 예외 · 응답 정리 실패는 원인과 메시지를 붙이지 않은 StoreException")
    void 예외_비노출() {
        Client client = mock(Client.class);
        stubInsert(client, inv -> {
            throw new IllegalStateException(MARKER);
        });
        try (LogWriter w = new LogWriter(client, mapper, props(Duration.ofSeconds(1)))) {
            StoreException e = catchThrowableOfType(StoreException.class,
                    () -> w.insertBatch(List.of(event(0, MARKER))));
            assertThat(e).isExactlyInstanceOf(StoreException.class).hasNoCause()
                    .hasMessageStartingWith("insert failed: IllegalStateException").hasMessageNotContaining(MARKER);
            assertThat(e.getStackTrace()).isEmpty();
        }

        Client closing = mock(Client.class);
        InsertResponse response = mock(InsertResponse.class);
        doAnswer(inv -> {
            throw new IllegalStateException(MARKER);
        }).when(response).close();
        stubInsert(closing, inv -> CompletableFuture.completedFuture(response));
        try (LogWriter w = new LogWriter(closing, mapper, props(Duration.ofSeconds(1)))) {
            assertThatThrownBy(() -> w.insertBatch(List.of(event(0, MARKER)))).isExactlyInstanceOf(StoreException.class)
                    .hasNoCause().hasMessageNotContaining(MARKER);
            verify(response).close();
        }

        Client failing = mock(Client.class);
        stubInsert(failing, inv -> CompletableFuture.failedFuture(new IllegalArgumentException(MARKER)));
        try (LogWriter w = new LogWriter(failing, mapper, props(Duration.ofSeconds(1)))) {
            assertThatThrownBy(() -> w.insertBatch(List.of(event(0, MARKER)))).isExactlyInstanceOf(StoreException.class)
                    .hasNoCause().hasMessageNotContaining(MARKER);
        }
    }

    @Test
    @DisplayName("OPS-806: 비지 않은 시도마다 행 수를 기록하고 시간을 result=ok · failed로 나눠 잰다(빈 배치는 세지 않는다)")
    void 저장_지표() {
        SimpleMeterRegistry meters = new SimpleMeterRegistry();
        Client client = mock(Client.class);
        AtomicInteger calls = new AtomicInteger();
        stubInsert(client, inv -> {
            if (calls.incrementAndGet() == 2) {
                throw new IllegalStateException("synthetic failure");
            }
            return ok();
        });
        try (LogWriter w = new LogWriter(client, mapper, props(Duration.ofSeconds(1)), 1, meters, Thread::new)) {
            w.insertBatch(List.of());
            assertThat(meters.get(LogWriter.BATCH_ROWS_METER).summary().count()).isZero();
            assertThat(meters.get(LogWriter.INSERT_METER).tag("result", "ok").timer().count()).isZero();

            w.insertBatch(List.of(event(0, "a"), event(1, "b"), event(2, "c")));
            assertThatThrownBy(() -> w.insertBatch(List.of(event(3, "d")))).isExactlyInstanceOf(StoreException.class);

            assertThat(meters.get(LogWriter.BATCH_ROWS_METER).summary().count()).isEqualTo(2);
            assertThat(meters.get(LogWriter.BATCH_ROWS_METER).summary().totalAmount()).isEqualTo(4.0);
            assertThat(meters.get(LogWriter.BATCH_ROWS_METER).summary().getId().getBaseUnit()).isNull();
            assertThat(meters.get(LogWriter.INSERT_METER).tag("result", "ok").timer().count()).isEqualTo(1);
            assertThat(meters.get(LogWriter.INSERT_METER).tag("result", "failed").timer().count()).isEqualTo(1);
        }
    }

    @Test
    @DisplayName("OPS-806: 시작 전에 거절된 시도(닫힌 writer)도 행 수를 기록하고 result=failed로 잰다")
    void 거절_지표() {
        SimpleMeterRegistry meters = new SimpleMeterRegistry();
        LogWriter w = new LogWriter(mock(Client.class), mapper, props(Duration.ofSeconds(1)), 1, meters,
                Thread::new);
        w.close();
        assertThatThrownBy(() -> w.insertBatch(List.of(event(0, "a"), event(1, "b"))))
                .isExactlyInstanceOf(StoreException.class).hasMessageContaining("closed");
        assertThat(meters.get(LogWriter.BATCH_ROWS_METER).summary().totalAmount()).isEqualTo(2.0);
        assertThat(meters.get(LogWriter.INSERT_METER).tag("result", "failed").timer().count()).isEqualTo(1);
        assertThat(meters.get(LogWriter.INSERT_METER).tag("result", "ok").timer().count()).isZero();
    }

    @Test
    @DisplayName("기다리던 consumer가 interrupt되면 StoreException을 던지고 interrupt 상태와 취소 요청을 남긴다")
    void interrupt() throws Exception {
        Client client = mock(Client.class);
        CountDownLatch started = new CountDownLatch(1);
        stubInsert(client, inv -> {
            started.countDown();
            new CountDownLatch(1).await();
            return ok();
        });
        try (LogWriter w = new LogWriter(client, mapper, props(Duration.ofSeconds(10)))) {
            AtomicReference<Throwable> failure = new AtomicReference<>();
            AtomicReference<Boolean> interrupted = new AtomicReference<>();
            Thread consumer = new Thread(() -> {
                try {
                    w.insertBatch(List.of(event(0, "a")));
                } catch (Throwable e) {
                    failure.set(e);
                    interrupted.set(Thread.currentThread().isInterrupted());
                }
            });
            consumer.start();
            assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
            consumer.interrupt();
            consumer.join(5_000);
            assertThat(failure.get()).isExactlyInstanceOf(StoreException.class).hasMessageContaining("interrupted");
            assertThat(interrupted.get()).isTrue();
            verify(client, atLeast(1)).cancelTransportRequest(anyString());
            // 작업 스레드 interrupt로 mock 호출이 풀려 허가가 돌아온다.
            awaitTrue(() -> w.availablePermits() == 1, Duration.ofSeconds(5));
        }
    }
}
