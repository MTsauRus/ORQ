package ssafy.a508.logcollector.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static ssafy.a508.logcollector.store.LogWriterTest.awaitTrue;
import static ssafy.a508.logcollector.store.LogWriterTest.event;
import static ssafy.a508.logcollector.store.LogWriterTest.normalEvent;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import com.clickhouse.client.api.Client;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import tools.jackson.databind.json.JsonMapper;

/**
 * 실제 client-v2 0.10.0(저장 전용 설정, {@link StoreWriterConfig#buildInsertClient})을 JVM 안의 가짜 HTTP 서버에 붙여
 * 응답별 판정 · 내부 재시도 0회 · caller deadline을 본다. 응답 본문 · 오류 문구 · 행은 전부 합성이다.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class LogWriterHttpTest {

    static final String MARKER = "synthetic-payload-marker";

    private final JsonMapper mapper = JsonMapper.builder().build();
    private HttpServer server;
    private ExecutorService handlers;
    private final List<String> queries = new CopyOnWriteArrayList<>();
    private final AtomicReference<HttpHandler> respond = new AtomicReference<>();
    private SimpleMeterRegistry meters;
    private Client client;
    private LogWriter writer;

    @BeforeAll
    void startServer() throws Exception {
        server = bind();
        server.createContext("/", exchange -> {
            queries.add(URLDecoder.decode(String.valueOf(exchange.getRequestURI().getRawQuery()),
                    StandardCharsets.UTF_8));
            exchange.getRequestBody().readAllBytes();
            respond.get().handle(exchange);
        });
        // 느린 응답 시험이 다음 요청을 막지 않게 요청마다 스레드를 쓴다.
        handlers = Executors.newCachedThreadPool();
        server.setExecutor(handlers);
        server.start();
    }

    /** Windows에서 loopback listen이 드물게 "Bad address"로 실패해 몇 번 다시 시도한다(시험 환경 문제). */
    static HttpServer bind() throws Exception {
        for (int attempt = 1; ; attempt++) {
            try {
                return HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 16);
            } catch (IOException e) {
                if (attempt == 5) {
                    throw e;
                }
                Thread.sleep(200);
            }
        }
    }

    @AfterAll
    void stopServer() {
        server.stop(0);
        handlers.shutdownNow();
    }

    StoreProperties.Clickhouse clickhouse(int port, Duration insertTimeout, Duration socketTimeout) {
        return new StoreProperties.Clickhouse("http://127.0.0.1:" + port, "u", "p", "oht", "logs",
                insertTimeout, Duration.ofSeconds(1), Duration.ofSeconds(1), socketTimeout);
    }

    @BeforeEach
    void newWriter() {
        queries.clear();
        meters = new SimpleMeterRegistry();
        StoreProperties.Clickhouse ch = clickhouse(server.getAddress().getPort(), Duration.ofSeconds(3),
                Duration.ofMillis(400));
        client = StoreWriterConfig.buildInsertClient(ch);
        writer = new LogWriter(client, mapper, new StoreProperties(ch), 1, meters, Thread::new);
    }

    @AfterEach
    void closeWriter() {
        writer.close();
        client.close();
    }

    void reply(int status, String summary, String code) {
        respond.set(exchange -> {
            if (summary != null) {
                exchange.getResponseHeaders().add("X-ClickHouse-Summary", summary);
            }
            byte[] body = new byte[0];
            if (code != null) {
                exchange.getResponseHeaders().add("X-ClickHouse-Exception-Code", code);
                body = ("Code: " + code + ". DB::Exception: " + MARKER + ". (SYNTHETIC)").getBytes();
            }
            exchange.sendResponseHeaders(status, body.length == 0 ? -1 : body.length);
            if (body.length > 0) {
                exchange.getResponseBody().write(body);
            }
            exchange.close();
        });
    }

    static String summary(long writtenRows) {
        return "{\"read_rows\":\"0\",\"read_bytes\":\"0\",\"written_rows\":\"" + writtenRows
                + "\",\"written_bytes\":\"100\",\"total_rows_to_read\":\"0\",\"result_rows\":\"" + writtenRows
                + "\",\"result_bytes\":\"100\"}";
    }

    double anomalies(String check) {
        var c = meters.find(LogWriter.WRITTEN_ROWS_METER).tag("check", check).counter();
        return c == null ? 0 : c.count();
    }

    @Test
    @DisplayName("완전한 성공 응답 + written_rows 일치: 성공. INSERT 한 번에 JSONEachRow · 성공 기준 설정 4개 · query_id")
    void 성공() {
        reply(200, summary(2), null);
        writer.insertBatch(List.of(event(0, "a"), event(1, "b")));
        assertThat(queries).hasSize(1);
        assertThat(queries.getFirst()).contains("INSERT INTO").contains("JSONEachRow")
                .contains("async_insert=0").contains("input_format_allow_errors_num=0")
                .contains("input_format_allow_errors_ratio=0").contains("input_format_skip_unknown_fields=0")
                .contains("optimize_on_insert=0").contains("max_dynamic_subcolumns_in_json_type_parsing=64")
                .contains("query_id=oht-store-");
        assertThat(anomalies("missing") + anomalies("mismatch")).isZero();
    }

    @Test
    @DisplayName("실제 SDK 요청 SQL에 EPHEMERAL 입력 컬럼 목록을 명시하고 실패 테이블도 별도 목록으로 쓴다")
    void 명시적_입력_컬럼() {
        reply(200, summary(1), null);
        writer.insertBatch(List.of(normalEvent(0), event(1, "synthetic broken raw")));
        assertThat(queries).hasSize(2);
        assertThat(queries.get(0)).containsPattern("INSERT INTO[^()]+\\([^)]*data_input[^)]*raw_input[^)]*shape[^)]*\\)")
                .contains("FORMAT JSONEachRow").doesNotContain("failure_reason");
        assertThat(queries.get(1)).contains("log_failures")
                .containsPattern("INSERT INTO[^()]+\\([^)]*data_json[^)]*raw[^)]*failure_reason[^)]*\\)")
                .doesNotContain("data_input", "raw_input");
        assertThat(anomalies("missing") + anomalies("mismatch")).isZero();
    }

    @Test
    @DisplayName("STO-402: 배치 토큰을 주면 테이블마다 다른 insert_deduplication_token, 안 주면 붙이지 않는다")
    void 중복_토큰() {
        reply(200, summary(1), null);
        writer.insertBatch(List.of(normalEvent(0), event(1, "synthetic broken raw")), "oht-store-abc");
        assertThat(queries).hasSize(2);
        assertThat(queries.get(0)).contains("insert_deduplication_token=oht-store-abc:logs&");
        assertThat(queries.get(1)).contains("insert_deduplication_token=oht-store-abc:log_failures&");

        queries.clear();
        // 실패 행만 있는 배치는 정상 테이블용 settings를 다시 쓰지만 토큰은 실패 테이블 것이어야 한다
        writer.insertBatch(List.of(event(2, "synthetic broken raw")), "oht-store-def");
        assertThat(queries).hasSize(1);
        assertThat(queries.getFirst()).contains("insert_deduplication_token=oht-store-def:log_failures&");

        queries.clear();
        writer.insertBatch(List.of(normalEvent(3)));
        assertThat(queries.getFirst()).doesNotContain("insert_deduplication_token");
    }

    private void useFormat(StoreProperties.Clickhouse.InsertFormat format) {
        writer.close();
        client.close();
        var ch = new StoreProperties.Clickhouse("http://127.0.0.1:" + server.getAddress().getPort(),
                "u", "p", "oht", "logs", Duration.ofSeconds(3), Duration.ofSeconds(1),
                Duration.ofSeconds(1), Duration.ofMillis(400), 268435456L, 2, 3, null, format);
        client = StoreWriterConfig.buildInsertClient(ch);
        writer = new LogWriter(client, mapper, new StoreProperties(ch), 1, meters, Thread::new);
    }

    @ParameterizedTest
    @EnumSource(StoreProperties.Clickhouse.InsertFormat.class)
    void 전송_형식별_정상과_실패_분리(StoreProperties.Clickhouse.InsertFormat format) {
        useFormat(format);
        reply(200, summary(1), null);
        writer.insertBatch(List.of(normalEvent(0), event(1, "broken synthetic raw")));
        String expected = format == StoreProperties.Clickhouse.InsertFormat.ROW_BINARY ? "RowBinary" : "JSONEachRow";
        assertThat(queries).hasSize(2);
        assertThat(queries.getFirst()).contains("FORMAT " + expected, "data_input", "raw_input", "shape");
        assertThat(queries.getLast()).contains("FORMAT " + expected, "log_failures", "failure_reason");
        assertThat(anomalies("missing") + anomalies("mismatch")).isZero();
    }

    @ParameterizedTest
    @EnumSource(StoreProperties.Clickhouse.InsertFormat.class)
    void 전송_형식별_실패와_응답유실은_재시도없이_실패(StoreProperties.Clickhouse.InsertFormat format) {
        useFormat(format);
        reply(500, null, "241");
        assertThatThrownBy(() -> writer.insertBatch(List.of(normalEvent(0))))
                .isExactlyInstanceOf(StoreException.class).hasNoCause().hasMessageContaining("code=241")
                .hasMessageNotContaining(MARKER);
        assertThat(queries).hasSize(1);
        queries.clear();
        respond.set(HttpExchange::close);
        assertThatThrownBy(() -> writer.insertBatch(List.of(normalEvent(0))))
                .isExactlyInstanceOf(StoreException.class).hasNoCause();
        assertThat(queries).hasSize(1);
    }

    @Test
    @DisplayName("성공 응답에 written_rows가 없으면 성공으로 두고 missing만 센다(재시도하지 않는다)")
    void 통계_없음() {
        reply(200, null, null);
        writer.insertBatch(List.of(event(0, "a"), event(1, "b")));
        assertThat(queries).hasSize(1);
        assertThat(anomalies("missing")).isEqualTo(1);
        assertThat(anomalies("mismatch")).isZero();
    }

    @Test
    @DisplayName("성공 응답의 written_rows가 행 수와 다르면 성공으로 두고 mismatch만 센다")
    void 통계_불일치() {
        reply(200, summary(1), null);
        writer.insertBatch(List.of(event(0, "a"), event(1, "b")));
        assertThat(queries).hasSize(1);
        assertThat(anomalies("mismatch")).isEqualTo(1);
        assertThat(anomalies("missing")).isZero();
    }

    @Test
    @DisplayName("서버 오류는 코드만 남긴 StoreException(서버 본문 · 원인 없음). client 내부 재시도 없이 요청 1회")
    void 서버_오류() {
        reply(500, null, "241");
        assertThatThrownBy(() -> writer.insertBatch(List.of(event(0, MARKER))))
                .isExactlyInstanceOf(StoreException.class).hasNoCause()
                .hasMessageContaining("code=241").hasMessageNotContaining(MARKER);
        assertThat(queries).hasSize(1);

        queries.clear();
        reply(503, null, null);
        assertThatThrownBy(() -> writer.insertBatch(List.of(event(0, "a")))).isExactlyInstanceOf(StoreException.class);
        assertThat(queries).hasSize(1);
    }

    @Test
    @DisplayName("응답 없이 연결이 끊기면(응답 유실) StoreException이고 client가 스스로 다시 보내지 않는다")
    void 응답_유실() {
        respond.set(HttpExchange::close);
        assertThatThrownBy(() -> writer.insertBatch(List.of(event(0, "a")))).isExactlyInstanceOf(StoreException.class)
                .hasNoCause();
        assertThat(queries).hasSize(1);
    }

    @Test
    @DisplayName("응답이 socket 비활성 상한보다 늦으면 caller deadline 전에 StoreException")
    void 느린_첫_응답() {
        respond.set(exchange -> {
            try {
                Thread.sleep(1500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            exchange.close();
        });
        long start = System.nanoTime();
        assertThatThrownBy(() -> writer.insertBatch(List.of(event(0, "a")))).isExactlyInstanceOf(StoreException.class);
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofMillis(1400));
        assertThat(queries).hasSize(1);
    }

    /**
     * HTTP 200 뒤 응답 본문이 socket 비활성 상한보다 짧은 간격으로 조금씩 계속 온다. socket timeout으로는 끝나지 않으므로
     * caller deadline이 없으면 응답이 끝날 때까지 기다린다. deadline에 StoreException으로 돌아오고, 전송 취소로 HTTP 교환이
     * 끊겨 작업 스레드가 풀리는지 본다. 반복해도 남는 시도 · 작업 스레드가 쌓이지 않는다.
     */
    @Test
    @DisplayName("성공 응답이 조금씩 계속 오면 insert-timeout에 StoreException, HTTP 교환을 끊고 시도가 쌓이지 않는다")
    void 끝나지_않는_응답() throws Exception {
        AtomicInteger disconnected = new AtomicInteger();
        respond.set(exchange -> {
            exchange.getResponseHeaders().add("X-ClickHouse-Summary", summary(1));
            exchange.sendResponseHeaders(200, 0);
            try (OutputStream out = exchange.getResponseBody()) {
                long end = System.nanoTime() + Duration.ofSeconds(8).toNanos();
                while (System.nanoTime() < end) {
                    out.write(' ');
                    out.flush();
                    Thread.sleep(100);
                }
            } catch (IOException e) {
                disconnected.incrementAndGet();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                exchange.close();
            }
        });
        StoreProperties.Clickhouse ch = clickhouse(server.getAddress().getPort(), Duration.ofSeconds(1),
                Duration.ofMillis(400));
        try (Client streaming = StoreWriterConfig.buildInsertClient(ch);
             LogWriter w = new LogWriter(streaming, mapper, new StoreProperties(ch), 1, meters, Thread::new)) {
            for (int i = 1; i <= 3; i++) {
                long start = System.nanoTime();
                assertThatThrownBy(() -> w.insertBatch(List.of(event(0, "a")))).isExactlyInstanceOf(StoreException.class)
                        .hasNoCause().hasMessageContaining("timed out").hasMessageContaining("cancellation requested");
                assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofMillis(2500));
                awaitTrue(() -> w.outstandingAttempts() == 0, Duration.ofSeconds(3));
                int expected = i;
                awaitTrue(() -> disconnected.get() >= expected, Duration.ofSeconds(3));
            }
            assertThat(queries).hasSize(3);
            assertThat(w.largestWorkerCount()).isEqualTo(1);
            assertThat(anomalies("missing") + anomalies("mismatch")).isZero();
        }
    }

    @Test
    @DisplayName("서버가 없으면(연결 거부) StoreException")
    void 연결_거부() throws Exception {
        int closedPort;
        try (ServerSocket s = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            closedPort = s.getLocalPort();
        }
        StoreProperties.Clickhouse ch = clickhouse(closedPort, Duration.ofSeconds(3), Duration.ofMillis(400));
        try (Client refused = StoreWriterConfig.buildInsertClient(ch);
             LogWriter w = new LogWriter(refused, mapper, new StoreProperties(ch))) {
            assertThatThrownBy(() -> w.insertBatch(List.of(event(0, "a")))).isExactlyInstanceOf(StoreException.class)
                    .hasNoCause();
        }
    }
}
