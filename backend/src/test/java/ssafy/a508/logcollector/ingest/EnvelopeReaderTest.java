package ssafy.a508.logcollector.ingest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.http.HttpStatus;

import tools.jackson.databind.json.JsonMapper;

/**
 * Fluent Bit 5.1.4 HTTP 출력(json_lines)에서 실제로 관찰한 모양: 키 순서 collected_at · source · offset · raw · device_id,
 * collected_at은 마이크로초 UTC, 비ASCII는 \\uXXXX 이스케이프, Content-Type application/x-ndjson.
 * 값은 전부 지어낸 합성 데이터다.
 */
class EnvelopeReaderTest {

    private final EnvelopeReader reader =
            new EnvelopeReader(JsonMapper.builder().build(), new SourcePath("/logs"), 64);

    private static final String RAW_ESCAPED =
            "{\\\"time\\\":\\\"2030-01-01T00:00:00.001Z\\\",\\\"data\\\":{\\\"mth\\\":\\\"\\ud569\\uc131  x\\\"}}";
    private static final String RAW_DECODED = "{\"time\":\"2030-01-01T00:00:00.001Z\",\"data\":{\"mth\":\"합성  x\"}}";

    @Test
    @DisplayName("Fluent Bit 모양의 NDJSON을 읽고 raw를 원래 줄 그대로 복원한다")
    void 정상() {
        EnvelopeReader wide = new EnvelopeReader(JsonMapper.builder().build(), new SourcePath("/logs"), 1024);
        String body = envelope("/logs/run-a/TEST-0001/SideLogger/SIDEA_20300101_00.jsonl", "0", RAW_ESCAPED) + "\n"
                + envelope("/logs/run-a/TEST-0001/SideLogger/SIDEA_20300101_00.jsonl", "142", "{broken") + "\n";

        List<LogEnvelope> out = wide.read(body.getBytes(StandardCharsets.UTF_8));

        assertThat(out).hasSize(2);
        LogEnvelope first = out.getFirst();
        assertThat(first.deviceId()).isEqualTo("TEST-0001");
        assertThat(first.source()).isEqualTo("run-a/TEST-0001/SideLogger/SIDEA_20300101_00.jsonl");
        assertThat(first.offset()).isZero();
        assertThat(first.collectedAt()).isEqualTo(Instant.parse("2030-01-01T00:00:00.949004Z"));
        assertThat(first.raw()).isEqualTo(RAW_DECODED);
        assertThat(out.get(1).offset()).isEqualTo(142);
        assertThat(out.get(1).raw()).isEqualTo("{broken");
    }

    @Test
    @DisplayName("envelope 줄 구분: CRLF · 빈 줄 · 마지막 줄바꿈 없음도 읽는다. body의 \\r은 raw에 섞이지 않는다")
    void 구분자() {
        String body = envelope("/logs/r/a.jsonl", "0", "x") + "\r\n\r\n   \n" + envelope("/logs/r/a.jsonl", "3", "y")
                + "\r\n" + envelope("/logs/r/a.jsonl", "5", "z");
        List<LogEnvelope> out = reader.read(body.getBytes(StandardCharsets.UTF_8));
        assertThat(out).extracting(LogEnvelope::raw).containsExactly("x", "y", "z");
    }

    @Test
    @DisplayName("raw 문자열 안의 끝 \\r · 공백은 원문 내용이라 지우지 않는다. envelope CRLF 구분과 따로 처리한다")
    void raw_끝_CR_보존() {
        String body = envelope("/logs/r/a.jsonl", "0", "synthetic-invalid-line\\r") + "\r\n"
                + envelope("/logs/r/a.jsonl", "24", "a\\r\\r") + "\n"
                + envelope("/logs/r/a.jsonl", "28", "\\rb \\t") + "\r\n";
        List<LogEnvelope> out = reader.read(body.getBytes(StandardCharsets.UTF_8));
        assertThat(out).extracting(LogEnvelope::raw)
                .containsExactly("synthetic-invalid-line\r", "a\r\r", "\rb \t");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{not json",
            "[1]",
            "{\"collected_at\":\"2030-01-01T00:00:00Z\",\"source\":\"/logs/r/a.jsonl\",\"offset\":0,\"raw\":\"x\"}",
            "{\"collected_at\":\"2030-01-01T00:00:00Z\",\"source\":\"/logs/r/a.jsonl\",\"offset\":0,\"raw\":\"x\",\"device_id\":\"bad id\"}",
            "{\"collected_at\":\"2030-01-01T00:00:00Z\",\"source\":\"/etc/r/a.jsonl\",\"offset\":0,\"raw\":\"x\",\"device_id\":\"T\"}",
            "{\"collected_at\":\"2030-01-01T00:00:00Z\",\"source\":\"/logs/r/../a.jsonl\",\"offset\":0,\"raw\":\"x\",\"device_id\":\"T\"}",
            "{\"collected_at\":\"2030-01-01T00:00:00Z\",\"source\":\"/logs/r/a.jsonl\",\"offset\":-1,\"raw\":\"x\",\"device_id\":\"T\"}",
            "{\"collected_at\":\"2030-01-01T00:00:00Z\",\"source\":\"/logs/r/a.jsonl\",\"offset\":1.5,\"raw\":\"x\",\"device_id\":\"T\"}",
            "{\"collected_at\":\"2030-01-01T00:00:00Z\",\"source\":\"/logs/r/a.jsonl\",\"offset\":\"7\",\"raw\":\"x\",\"device_id\":\"T\"}",
            "{\"collected_at\":\"2030-01-01 00:00:00\",\"source\":\"/logs/r/a.jsonl\",\"offset\":0,\"raw\":\"x\",\"device_id\":\"T\"}",
            "{\"collected_at\":\"2030-01-01T00:00:00Z\",\"source\":\"/logs/r/a.jsonl\",\"offset\":0,\"raw\":5,\"device_id\":\"T\"}",
            "{\"collected_at\":\"2030-01-01T00:00:00Z\",\"source\":\"/logs/r/a.jsonl\",\"offset\":0,\"raw\":\"x\",\"device_id\":\"T\"} {}"})
    @DisplayName("깨진 envelope은 줄 번호와 함께 400. 앞 줄이 정상이어도 요청 전체를 거절한다")
    void 깨진_envelope(String bad) {
        String body = envelope("/logs/r/a.jsonl", "0", "ok") + "\n" + bad + "\n";
        assertThatThrownBy(() -> reader.read(body.getBytes(StandardCharsets.UTF_8)))
                .isInstanceOfSatisfying(IngestRejectedException.class, e -> {
                    assertThat(e.status()).isEqualTo(HttpStatus.BAD_REQUEST);
                    assertThat(e.getMessage()).startsWith("line 2:");
                });
    }

    @Test
    @DisplayName("응답 메시지에 envelope 내용을 넣지 않는다")
    void 메시지에_원문_없음() {
        String body = "{\"secret-looking-token\": [";
        assertThatThrownBy(() -> reader.read(body.getBytes(StandardCharsets.UTF_8)))
                .hasMessageNotContaining("secret-looking-token");
    }

    @Test
    @DisplayName("빈 body는 400")
    void 빈_body() {
        assertThatThrownBy(() -> reader.read("\n \n".getBytes(StandardCharsets.UTF_8)))
                .isInstanceOfSatisfying(IngestRejectedException.class,
                        e -> assertThat(e.status()).isEqualTo(HttpStatus.BAD_REQUEST));
    }

    @Test
    @DisplayName("원문 한 줄 상한(UTF-8 byte)을 넘으면 413. 한글은 3byte로 센다")
    void 원문_상한() {
        String exactly = "가".repeat(21) + "x"; // 63 + 1 = 64 byte
        assertThat(reader.read(envelope("/logs/r/a.jsonl", "0", exactly).getBytes(StandardCharsets.UTF_8))).hasSize(1);
        String over = "가".repeat(22); // 66 byte
        assertThatThrownBy(() -> reader.read(envelope("/logs/r/a.jsonl", "0", over).getBytes(StandardCharsets.UTF_8)))
                .isInstanceOfSatisfying(IngestRejectedException.class,
                        e -> assertThat(e.status()).isEqualTo(HttpStatus.CONTENT_TOO_LARGE));
    }

    static String envelope(String source, String offset, String rawJsonEscaped) {
        return "{\"collected_at\":\"2030-01-01T00:00:00.949004Z\",\"source\":\"" + source + "\",\"offset\":" + offset
                + ",\"raw\":\"" + rawJsonEscaped + "\",\"device_id\":\"TEST-0001\"}";
    }
}
