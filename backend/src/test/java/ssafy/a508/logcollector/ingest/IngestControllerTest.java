package ssafy.a508.logcollector.ingest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyIterable;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import ssafy.a508.logcollector.api.ApiExceptionHandler;
import ssafy.a508.logcollector.pipeline.LogEvent;
import tools.jackson.databind.json.JsonMapper;

/**
 * 수집 API 계약: 사전 검증 4xx와 유입 상한 503은 Kafka 발행 전, 모든 ACK 뒤 200, 발행 실패는 503. 입력은 합성.
 * 상한은 테스트용으로 작게 둔다(전송 2048 · 해제 후 4096 · 동시 2 · 대기 바이트 8192).
 */
class IngestControllerTest {

    private static final Instant NOW = Instant.parse("2030-06-01T00:00:00Z");
    private static final String SOURCE = "/logs/run-a/TEST-0001/MainLogger/MAIN_A/20300101_00_MAIN_A.jsonl";

    private LogPublisher publisher;
    private AdmissionLimiter limiter;
    private SimpleMeterRegistry meters;
    private MockMvc mvc;
    private List<List<LogEvent>> published;

    @BeforeEach
    void setUp() {
        JsonMapper mapper = JsonMapper.builder().build();
        publisher = mock(LogPublisher.class);
        published = new ArrayList<>();
        // 실제 publisher처럼 호출 중에 한 번만 소비한다. 호출 뒤 Iterable을 다시 읽지 않는다.
        doAnswer(call -> {
            Iterable<LogEvent> pending = call.getArgument(0);
            List<LogEvent> events = new ArrayList<>();
            pending.forEach(events::add);
            published.add(events);
            return null;
        }).when(publisher).publishAll(anyIterable());
        meters = new SimpleMeterRegistry();
        IngestProperties props = new IngestProperties("/logs", 2048, 512, Duration.ofSeconds(1), 4096, 2, 8192);
        limiter = new AdmissionLimiter(props.maxConcurrentRequests(), props.maxInFlightBytes(), meters);
        IngestController controller = new IngestController(
                new RequestBodyReader(props.maxBodyBytes(), props.maxInflatedBytes(),
                        List.of(new IdentityBodyDecoder(), new GzipBodyDecoder())), limiter,
                new EnvelopeReader(mapper, new SourcePath(props.sourceRoot()), props.maxRawBytes()),
                new LogEventFactory(new NormalizedLineParser(mapper)), publisher, meters,
                Clock.fixed(NOW, ZoneOffset.UTC));
        mvc = MockMvcBuilders.standaloneSetup(controller).setControllerAdvice(new ApiExceptionHandler()).build();
    }

    private static String twoLines() {
        return EnvelopeReaderTest.envelope(SOURCE, "0",
                "{\\\"time\\\":\\\"2030-01-01T00:00:00.001Z\\\",\\\"lvl\\\":\\\"INFO\\\",\\\"grp\\\":\\\"SEQ\\\",\\\"ev\\\":\\\"합성\\\",\\\"data\\\":{}}")
                + "\n" + EnvelopeReaderTest.envelope(SOURCE, "97", "{broken  \\u00e9") + "\n";
    }

    @Test
    @DisplayName("모든 줄을 발행하고 ACK가 오면 200 accepted=N. 불량 원문도 INVALID로 함께 보낸다")
    void 정상() throws Exception {
        String body = EnvelopeReaderTest.envelope(SOURCE, "0",
                "{\\\"time\\\":\\\"2030-01-01T00:00:00.001Z\\\",\\\"lvl\\\":\\\"INFO\\\",\\\"grp\\\":\\\"SEQ\\\",\\\"ev\\\":\\\"PHASE_SHIFT\\\",\\\"data\\\":{\\\"mth\\\":\\\"m\\\"}}")
                + "\n" + EnvelopeReaderTest.envelope(SOURCE, "97", "{broken") + "\n";

        mvc.perform(post("/api/v1/logs").contentType("application/x-ndjson").content(body))
                .andExpect(status().isOk())
                .andExpect(content().json("{\"accepted\":2}"));

        verify(publisher).publishAll(anyIterable());
        List<LogEvent> events = published.getFirst();
        assertThat(events).extracting(LogEvent::parseStatus).containsExactly("VALID", "INVALID");
        LogEvent ok = events.getFirst();
        assertThat(ok.source()).isEqualTo("run-a/TEST-0001/MainLogger/MAIN_A/20300101_00_MAIN_A.jsonl");
        assertThat(ok.logFamily()).isEqualTo("MainLogger");
        assertThat(ok.logType()).isEqualTo("MAIN_A");
        assertThat(ok.eventTime()).isEqualTo(Instant.parse("2030-01-01T00:00:00.001Z"));
        assertThat(ok.eventTimeSource()).isEqualTo("raw");
        assertThat(ok.receivedAt()).isEqualTo(NOW);
        LogEvent bad = events.get(1);
        assertThat(bad.raw()).isEqualTo("{broken");
        assertThat(bad.eventTime()).isEqualTo(bad.collectedAt());
        assertThat(bad.eventTimeSource()).isEqualTo("collected_at");
        assertThat(bad.offset()).isEqualTo(97);
        assertThat(meters.get("oht.ingest.records").tag("parse_status", "VALID").counter().count()).isEqualTo(1);
        assertThat(meters.get("oht.ingest.records").tag("parse_status", "INVALID").counter().count()).isEqualTo(1);
        assertThat(meters.get("oht.ingest.requests").tag("result", "accepted").counter().count()).isEqualTo(1);
        assertThat(meters.get("oht.ingest.body.bytes").tag("encoding", "identity").summary().totalAmount())
                .isEqualTo(body.getBytes(StandardCharsets.UTF_8).length);
        assertThat(meters.get("oht.ingest.inflated.bytes").tag("encoding", "identity").summary().totalAmount())
                .isEqualTo(body.getBytes(StandardCharsets.UTF_8).length);
    }

    @Test
    @DisplayName("raw 끝의 \\r은 원문 그대로 발행한다. CRLF로 끝난 body여도 raw 내용은 바뀌지 않는다")
    void raw_끝_CR_보존() throws Exception {
        String body = EnvelopeReaderTest.envelope(SOURCE, "0", "synthetic-invalid-line\\r") + "\r\n";

        mvc.perform(post("/api/v1/logs").contentType("application/x-ndjson").content(body))
                .andExpect(status().isOk())
                .andExpect(content().json("{\"accepted\":1}"));

        verify(publisher).publishAll(anyIterable());
        LogEvent event = published.getFirst().getFirst();
        assertThat(event.raw()).isEqualTo("synthetic-invalid-line\r");
        assertThat(event.parseStatus()).isEqualTo("INVALID");
    }

    @Test
    @DisplayName("Kafka 발행이 실패하거나 시간 초과면 503 — 에이전트가 전체를 다시 보낸다")
    void 발행_실패() throws Exception {
        doThrow(new LogPublisher.PublishFailedException("Kafka ACK timeout")).when(publisher).publishAll(anyIterable());
        mvc.perform(post("/api/v1/logs").contentType("application/x-ndjson")
                        .content(EnvelopeReaderTest.envelope(SOURCE, "0", "x")))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.error").value("KAFKA_UNAVAILABLE"));
    }

    @Test
    @DisplayName("깨진 envelope은 400이고 아무것도 발행하지 않는다")
    void 깨진_envelope() throws Exception {
        String body = EnvelopeReaderTest.envelope(SOURCE, "0", "x") + "\n{oops\n";
        mvc.perform(post("/api/v1/logs").contentType("application/x-ndjson").content(body))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("INVALID_ENVELOPE"))
                .andExpect(jsonPath("$.message").value("line 2: malformed envelope JSON"));
        verify(publisher, never()).publishAll(anyIterable());
    }

    @Test
    @DisplayName("body · 원문 상한 초과는 413, 발행하지 않는다")
    void 크기_초과() throws Exception {
        mvc.perform(post("/api/v1/logs").contentType("application/x-ndjson").content("x".repeat(2049)))
                .andExpect(status().isContentTooLarge())
                .andExpect(jsonPath("$.error").value("BODY_TOO_LARGE"));
        mvc.perform(post("/api/v1/logs").contentType("application/x-ndjson")
                        .content(EnvelopeReaderTest.envelope(SOURCE, "0", "y".repeat(513))))
                .andExpect(status().isContentTooLarge())
                .andExpect(jsonPath("$.error").value("RAW_TOO_LARGE"));
        verify(publisher, never()).publishAll(anyIterable());
    }

    @Test
    @DisplayName("NDJSON이 아니거나 gzip 외 압축 body면 415")
    void 형식() throws Exception {
        mvc.perform(post("/api/v1/logs").contentType("application/json").content("[]"))
                .andExpect(status().isUnsupportedMediaType());
        mvc.perform(post("/api/v1/logs").contentType("application/x-ndjson").header("Content-Encoding", "deflate")
                        .content(EnvelopeReaderTest.envelope(SOURCE, "0", "x")))
                .andExpect(status().isUnsupportedMediaType())
                .andExpect(jsonPath("$.error").value("UNSUPPORTED_ENCODING"));
        verify(publisher, never()).publishAll(anyIterable());
    }

    @Test
    @DisplayName("gzip body를 풀어 비압축과 똑같은 이벤트로 발행한다(원문 바이트 그대로). x-gzip도 같다")
    void gzip_정상() throws Exception {
        byte[] plain = twoLines().getBytes(StandardCharsets.UTF_8);

        mvc.perform(post("/api/v1/logs").contentType("application/x-ndjson").content(plain))
                .andExpect(status().isOk()).andExpect(content().json("{\"accepted\":2}"));
        for (String encoding : List.of("gzip", "x-gzip")) {
            mvc.perform(post("/api/v1/logs").contentType("application/x-ndjson").header("Content-Encoding", encoding)
                            .content(RequestBodyReaderTest.gzip(plain)))
                    .andExpect(status().isOk()).andExpect(content().json("{\"accepted\":2}"));
        }

        verify(publisher, times(3)).publishAll(anyIterable());
        List<List<LogEvent>> calls = published;
        assertThat(calls.get(1)).isEqualTo(calls.get(0));
        assertThat(calls.get(2)).isEqualTo(calls.get(0));
        assertThat(calls.get(1).get(1).raw()).isEqualTo("{broken  é");
        assertThat(meters.get("oht.ingest.body.bytes").tag("encoding", "gzip").summary().count()).isEqualTo(2);
        assertThat(limiter.inFlightRequests()).isZero();
        assertThat(limiter.inFlightBytes()).isZero();
    }

    @Test
    @DisplayName("gzip 손상은 400 MALFORMED_ENCODING, 해제 후 상한 초과는 413 INFLATED_TOO_LARGE. 둘 다 발행하지 않는다")
    void gzip_거절() throws Exception {
        mvc.perform(post("/api/v1/logs").contentType("application/x-ndjson").header("Content-Encoding", "gzip")
                        .content(twoLines()))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("MALFORMED_ENCODING"));
        mvc.perform(post("/api/v1/logs").contentType("application/x-ndjson").header("Content-Encoding", "gzip")
                        .content(RequestBodyReaderTest.gzip(new byte[64 * 1024])))
                .andExpect(status().isContentTooLarge())
                .andExpect(jsonPath("$.error").value("INFLATED_TOO_LARGE"));
        verify(publisher, never()).publishAll(anyIterable());
        assertThat(limiter.inFlightRequests()).isZero();
        assertThat(limiter.inFlightBytes()).isZero();
    }

    @Test
    @DisplayName("내용이 정상이어도 gzip 마지막 CRC가 틀리면 Kafka 발행 전에 거절한다")
    void gzip_CRC_발행전_검증() throws Exception {
        byte[] wire = RequestBodyReaderTest.gzip(twoLines().getBytes(StandardCharsets.UTF_8));
        wire[wire.length - 8] ^= 0x5A;
        mvc.perform(post("/api/v1/logs").contentType("application/x-ndjson").header("Content-Encoding", "gzip")
                        .content(wire))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("MALFORMED_ENCODING"));
        verify(publisher, never()).publishAll(anyIterable());
        assertThat(limiter.inFlightRequests()).isZero();
        assertThat(limiter.inFlightBytes()).isZero();
    }

    @Test
    @DisplayName("동시 요청 상한이 차면 503 INGEST_BUSY + Retry-After, 발행하지 않는다. 자리가 나면 다시 받는다")
    void 유입_상한_동시() throws Exception {
        AdmissionLimiter.Permit a = limiter.acquire();
        AdmissionLimiter.Permit b = limiter.acquire();
        mvc.perform(post("/api/v1/logs").contentType("application/x-ndjson").content(twoLines()))
                .andExpect(status().isServiceUnavailable())
                .andExpect(header().string("Retry-After", "2"))
                .andExpect(jsonPath("$.error").value("INGEST_BUSY"));
        verify(publisher, never()).publishAll(anyIterable());

        a.close();
        mvc.perform(post("/api/v1/logs").contentType("application/x-ndjson").content(twoLines()))
                .andExpect(status().isOk());
        b.close();
        assertThat(meters.get("oht.ingest.requests").tag("result", "rejected_busy").counter().count()).isEqualTo(1);
    }

    @Test
    @DisplayName("대기 바이트 상한이 차면 본문을 읽다가 503 INGEST_BUSY. 예약은 남기지 않는다")
    void 유입_상한_바이트() throws Exception {
        AdmissionLimiter.Permit other = limiter.acquire();
        other.ensure(8192 - 100);
        mvc.perform(post("/api/v1/logs").contentType("application/x-ndjson").content(twoLines()))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.error").value("INGEST_BUSY"));
        verify(publisher, never()).publishAll(anyIterable());
        assertThat(limiter.inFlightBytes()).isEqualTo(8192 - 100);
        other.close();
        assertThat(limiter.inFlightBytes()).isZero();
    }

    @Test
    @DisplayName("QA-916: 빈 본문은 400이지만 버려지는 레코드가 없어 rejected_400과 따로 센다")
    void 빈_본문_지표() throws Exception {
        mvc.perform(post("/api/v1/logs").contentType("application/x-ndjson").content("\n"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("EMPTY_BODY"));
        assertThat(meters.get("oht.ingest.requests").tag("result", "empty_body").counter().count()).isEqualTo(1);
        assertThat(meters.find("oht.ingest.requests").tag("result", "rejected_400").counter()).isNull();

        mvc.perform(post("/api/v1/logs").contentType("application/x-ndjson").content("{oops\n"))
                .andExpect(status().isBadRequest());
        assertThat(meters.get("oht.ingest.requests").tag("result", "rejected_400").counter().count()).isEqualTo(1);
    }

    @Test
    @DisplayName("4xx · Kafka 503 경로에서도 자리와 바이트를 반납한다")
    void 실패_경로_반납() throws Exception {
        mvc.perform(post("/api/v1/logs").contentType("application/x-ndjson").content("{oops\n"))
                .andExpect(status().isBadRequest());
        doThrow(new LogPublisher.PublishFailedException("Kafka ACK timeout")).when(publisher).publishAll(anyIterable());
        mvc.perform(post("/api/v1/logs").contentType("application/x-ndjson").content(twoLines()))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.error").value("KAFKA_UNAVAILABLE"));
        assertThat(limiter.inFlightRequests()).isZero();
        assertThat(limiter.inFlightBytes()).isZero();
        assertThat(meters.find("oht.ingest.requests").tag("result", "accepted").counter()).isNull();
        assertThat(meters.find("oht.ingest.records").counter()).isNull();
        assertThat(meters.get("oht.ingest.requests").tag("result", "kafka_unavailable").counter().count()).isEqualTo(1);
    }
}
