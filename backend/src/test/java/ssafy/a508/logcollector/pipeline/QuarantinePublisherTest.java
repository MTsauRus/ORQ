package ssafy.a508.logcollector.pipeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import ssafy.a508.logcollector.pipeline.RecordDecoder.DefectReason;

/** 격리 레코드 형식(BUF-303). 브로커에 보내지 않고 만들어진 레코드만 본다. 입력은 합성. */
class QuarantinePublisherTest {

    private static PipelineProperties props(boolean enabled) {
        return new PipelineProperties("oht.logs.v1", 24, (short) 1, 1, Duration.ofDays(7), -1, 1,
                Duration.ofSeconds(1), 4194304, Duration.ZERO, "", LogBatchListenerTest.quarantine(enabled));
    }

    private final Clock clock = Clock.fixed(Instant.parse("2030-01-01T00:00:00Z"), ZoneOffset.UTC);

    private static String header(ProducerRecord<byte[], byte[]> r, String key) {
        return QuarantineHeaders.text(r.headers(), key);
    }

    @Test
    @DisplayName("key · value는 원 바이트 그대로(잘못된 UTF-8 포함), 출처 · 사유 · 재투입 횟수는 헤더. 원 헤더는 보존")
    void 형식() {
        byte[] key = "DEV-0001".getBytes(StandardCharsets.UTF_8);
        byte[] value = {'{', (byte) 0xC3, (byte) 0x28, '}'};
        RecordHeaders original = new RecordHeaders();
        original.add("trace", "t-1".getBytes(StandardCharsets.UTF_8));
        ConsumerRecord<byte[], byte[]> r = new ConsumerRecord<>("oht.logs.v1", 3, 1234L, 1893456000000L,
                TimestampType.CREATE_TIME, key.length, value.length, key, value, original, Optional.empty());

        try (QuarantinePublisher p = new QuarantinePublisher(props(true),
                Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:1"), clock)) {
            ProducerRecord<byte[], byte[]> q = p.toQuarantine(
                    new QuarantinePublisher.Entry(r, new RecordDecoder.Defect(DefectReason.UNSUPPORTED_SCHEMA_VERSION, 2)),
                    clock.instant().toString(), "host/oht-store-0-C-1");

            assertThat(q.topic()).isEqualTo("oht.logs.quarantine.v1");
            assertThat(q.key()).isSameAs(key);
            assertThat(q.value()).isSameAs(value);
            assertThat(q.timestamp()).isNull();
            assertThat(header(q, QuarantineHeaders.REASON)).isEqualTo("UNSUPPORTED_SCHEMA_VERSION");
            assertThat(header(q, QuarantineHeaders.SOURCE_TOPIC)).isEqualTo("oht.logs.v1");
            assertThat(header(q, QuarantineHeaders.SOURCE_PARTITION)).isEqualTo("3");
            assertThat(header(q, QuarantineHeaders.SOURCE_OFFSET)).isEqualTo("1234");
            assertThat(header(q, QuarantineHeaders.SOURCE_TIMESTAMP)).isEqualTo("1893456000000");
            assertThat(header(q, QuarantineHeaders.SCHEMA_VERSION)).isEqualTo("2");
            assertThat(header(q, QuarantineHeaders.QUARANTINED_AT)).isEqualTo("2030-01-01T00:00:00Z");
            assertThat(header(q, QuarantineHeaders.WORKER)).isEqualTo("host/oht-store-0-C-1");
            assertThat(header(q, QuarantineHeaders.REPLAYS)).isEqualTo("0");
            assertThat(header(q, "trace")).isEqualTo("t-1");
        }
    }

    @Test
    @DisplayName("재투입본이 다시 격리되면 재투입 횟수 · 재투입 출처는 옮겨 적고 출처 · 사유는 새 자리로 덮는다")
    void 재격리() {
        RecordHeaders replayed = new RecordHeaders();
        QuarantineHeaders.put(replayed, QuarantineHeaders.REPLAYS, 1);
        QuarantineHeaders.put(replayed, QuarantineHeaders.REPLAYED_FROM, "oht.logs.quarantine.v1-0@7");
        QuarantineHeaders.put(replayed, QuarantineHeaders.SOURCE_OFFSET, 99);
        ConsumerRecord<byte[], byte[]> r = new ConsumerRecord<>("oht.logs.v1", 0, 500L, 0L, TimestampType.CREATE_TIME,
                0, 4, null, "oops".getBytes(StandardCharsets.UTF_8), replayed, Optional.empty());

        try (QuarantinePublisher p = new QuarantinePublisher(props(true),
                Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:1"), clock)) {
            ProducerRecord<byte[], byte[]> q = p.toQuarantine(
                    new QuarantinePublisher.Entry(r, new RecordDecoder.Defect(DefectReason.MALFORMED_JSON, null)),
                    "now", "w");
            assertThat(header(q, QuarantineHeaders.REPLAYS)).isEqualTo("1");
            assertThat(header(q, QuarantineHeaders.REPLAYED_FROM)).isEqualTo("oht.logs.quarantine.v1-0@7");
            assertThat(header(q, QuarantineHeaders.SOURCE_OFFSET)).isEqualTo("500");
            assertThat(header(q, QuarantineHeaders.SCHEMA_VERSION)).isNull();
            assertThat(q.headers().headers(QuarantineHeaders.SOURCE_OFFSET)).hasSize(1);
            assertThat(q.key()).isNull();
        }
    }

    @Test
    @DisplayName("격리가 꺼져 있으면 프로듀서를 만들지 않고, 호출하면 거부한다")
    void 꺼짐() {
        try (QuarantinePublisher p = new QuarantinePublisher(props(false), Map.of(), clock)) {
            assertThat(p.enabled()).isFalse();
            assertThatThrownBy(() -> p.publishAll(List.of())).isInstanceOf(IllegalStateException.class);
        }
    }
}
