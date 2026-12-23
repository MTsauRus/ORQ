package ssafy.a508.logcollector.pipeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import ssafy.a508.logcollector.pipeline.RecordDecoder.DefectReason;
import ssafy.a508.logcollector.store.LogWriter;
import ssafy.a508.logcollector.store.StoreException;
import tools.jackson.databind.json.JsonMapper;

class LogBatchListenerTest {

    static final JsonMapper MAPPER = JsonMapper.builder().build();

    /** application.yaml 기본값과 같은 설정(수집기는 끔). */
    static PipelineProperties properties() {
        return new PipelineProperties("oht.logs.v1", 24, (short) 1, 1, Duration.ofDays(7), -1, 1,
                Duration.ofSeconds(1), 4194304, Duration.ZERO, "", quarantine(false));
    }

    static PipelineProperties.Quarantine quarantine(boolean enabled) {
        return new PipelineProperties.Quarantine(enabled, "oht.logs.quarantine.v1", 1, Duration.ofDays(30),
                Duration.ofSeconds(20), new PipelineProperties.Replay(false, "oht-quarantine-replay-v1"));
    }

    static LogEvent event(long fileOffset) {
        return event("TEST-0001", fileOffset);
    }

    static LogEvent event(String device, long fileOffset) {
        return new LogEvent(1, device, "run-a/" + device + "/SideLogger/SIDEA_20300101_00.jsonl", fileOffset,
                "SideLogger", "SIDEA", Instant.parse("2030-01-01T00:00:01.123456Z"),
                Instant.parse("2030-01-01T00:00:02Z"), Instant.parse("2030-01-01T00:00:00.007Z"), "raw", "INFO",
                "DEV", "NOTES", "{\"mth\":\"합성\"}", "VALID", "", "{\"synthetic\":" + fileOffset + "}");
    }

    static byte[] json(LogEvent e) {
        return MAPPER.writeValueAsBytes(e);
    }

    static ConsumerRecord<byte[], byte[]> record(int partition, long kafkaOffset, byte[] value) {
        return new ConsumerRecord<>("oht.logs.v1", partition, kafkaOffset, "TEST-0001".getBytes(StandardCharsets.UTF_8),
                value);
    }

    private static List<ConsumerRecord<byte[], byte[]>> records(int partition, int n) {
        List<ConsumerRecord<byte[], byte[]>> out = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            out.add(record(partition, 100 + i, json(event(i * 50L))));
        }
        return out;
    }

    private static List<ConsumerRecord<byte[], byte[]>> records(int n) {
        return records(0, n);
    }

    @Nested
    @DisplayName("INSERT 중복 토큰(STO-402)")
    class DedupToken {

        @Test
        @DisplayName("같은 레코드 목록이면 같은 토큰, 순서가 달라도 같은 토큰")
        void 재시도_같은_토큰() {
            List<ConsumerRecord<byte[], byte[]>> batch = new ArrayList<>(records(0, 3));
            batch.addAll(records(2, 2));
            String token = LogBatchListener.dedupToken(batch);

            List<ConsumerRecord<byte[], byte[]>> shuffled = new ArrayList<>(batch);
            java.util.Collections.reverse(shuffled);
            assertThat(LogBatchListener.dedupToken(List.copyOf(batch))).isEqualTo(token);
            assertThat(LogBatchListener.dedupToken(shuffled)).isEqualTo(token);
            assertThat(token).startsWith("oht-store-").hasSize("oht-store-".length() + 64);
        }

        @Test
        @DisplayName("offset · partition · topic · 레코드 수가 하나라도 다르면 다른 토큰")
        void 다른_배치_다른_토큰() {
            String base = LogBatchListener.dedupToken(records(0, 3));
            byte[] value = json(event(0));
            assertThat(LogBatchListener.dedupToken(records(0, 4))).isNotEqualTo(base);
            assertThat(LogBatchListener.dedupToken(records(1, 3))).isNotEqualTo(base);
            assertThat(LogBatchListener.dedupToken(List.of(record(0, 100, value), record(0, 101, value),
                    record(0, 103, value)))).isNotEqualTo(base);
            // 같은 첫/끝 offset이라도 중간이 빠지면 레코드 수가 달라 다른 토큰
            assertThat(LogBatchListener.dedupToken(List.of(record(0, 100, value), record(0, 102, value))))
                    .isNotEqualTo(base);
            assertThat(LogBatchListener.dedupToken(List.of(new ConsumerRecord<>("other.topic", 0, 100L,
                    new byte[0], value), new ConsumerRecord<>("other.topic", 0, 101L, new byte[0], value),
                    new ConsumerRecord<>("other.topic", 0, 102L, new byte[0], value)))).isNotEqualTo(base);
        }

        @Test
        @DisplayName("리스너는 같은 묶음 재시도에 같은 토큰을 넘긴다")
        void 리스너_재시도_같은_토큰() {
            LogWriter writer = mock(LogWriter.class);
            LogBatchListener listener = new LogBatchListener(new RecordDecoder(MAPPER), writer,
                    mock(QuarantinePublisher.class), new PipelineStatus(Clock.systemUTC()), new SimpleMeterRegistry(),
                    properties());
            List<ConsumerRecord<byte[], byte[]>> batch = records(3);
            doThrow(new StoreException("insert failed: simulated")).doNothing().when(writer)
                    .insertBatch(anyList(), anyString());

            assertThatThrownBy(() -> listener.onBatch(batch)).isInstanceOf(StoreException.class);
            listener.onBatch(batch);

            ArgumentCaptor<String> tokens = ArgumentCaptor.forClass(String.class);
            verify(writer, times(2)).insertBatch(anyList(), tokens.capture());
            assertThat(tokens.getAllValues()).containsExactly(LogBatchListener.dedupToken(batch),
                    LogBatchListener.dedupToken(batch));
        }
    }

    @Nested
    @DisplayName("격리 꺼짐")
    class QuarantineOff {

        final LogWriter writer = mock(LogWriter.class);
        final QuarantinePublisher quarantine = mock(QuarantinePublisher.class);
        final PipelineStatus status = new PipelineStatus(Clock.systemUTC());
        final LogBatchListener listener = new LogBatchListener(new RecordDecoder(MAPPER), writer, quarantine, status,
                new SimpleMeterRegistry(), properties());

        @Test
        @DisplayName("poll 묶음 전체를 INSERT 한 번으로 넘긴다. 1건짜리 묶음도 같은 경로")
        @SuppressWarnings("unchecked")
        void 묶음_한번() {
            listener.onBatch(records(3));
            listener.onBatch(records(1));

            ArgumentCaptor<List<LogEvent>> batches = ArgumentCaptor.forClass(List.class);
            verify(writer, times(2)).insertBatch(batches.capture(), anyString());
            assertThat(batches.getAllValues().get(0)).extracting(LogEvent::offset).containsExactly(0L, 50L, 100L);
            assertThat(batches.getAllValues().get(0).getFirst()).isEqualTo(event(0));
            assertThat(batches.getAllValues().get(1)).hasSize(1);
            assertThat(status.snapshot()).containsEntry("recordsStored", 4L).containsEntry("recordsQuarantined", 0L)
                    .containsEntry("lastStoredOffsets", Map.of(0, 100L));
        }

        @Test
        @DisplayName("QA-916: 묶음마다 해독 · 저장 · 전체 시간을 단계별로 센다. 실패한 저장도 걸린 시간은 남긴다")
        void 단계별_시간() {
            SimpleMeterRegistry meters = new SimpleMeterRegistry();
            LogBatchListener timed = new LogBatchListener(new RecordDecoder(MAPPER), writer, quarantine, status, meters,
                    properties());
            timed.onBatch(records(3));
            for (String stage : List.of("decode", "store", "batch")) {
                assertThat(meters.get("oht.pipeline.stage").tag("stage", stage).timer().count()).as(stage).isEqualTo(1);
            }
            assertThat(meters.get("oht.pipeline.stage").tag("stage", "quarantine").timer().count()).isZero();

            doThrow(new StoreException("insert failed: simulated")).when(writer).insertBatch(anyList(), anyString());
            assertThatThrownBy(() -> timed.onBatch(records(2))).isInstanceOf(StoreException.class);
            assertThat(meters.get("oht.pipeline.stage").tag("stage", "store").timer().count()).isEqualTo(2);
            assertThat(meters.get("oht.pipeline.stage").tag("stage", "batch").timer().count()).isEqualTo(2);
        }

        @Test
        @DisplayName("저장 실패는 예외를 그대로 던진다(commit 막음) — 성공으로 기록하지 않는다")
        void 저장_실패() {
            doThrow(new StoreException("insert failed: simulated")).when(writer).insertBatch(anyList(), anyString());
            assertThatThrownBy(() -> listener.onBatch(records(2))).isInstanceOf(StoreException.class);
            assertThat(status.healthy()).isFalse();
            assertThat(status.snapshot()).containsEntry("recordsStored", 0L).containsEntry("consecutiveFailures", 1L)
                    .containsEntry("failingPartitions", List.of(0));
        }

        @Test
        @DisplayName("워커가 여럿일 때: 다른 파티션의 저장 성공은 실패 중인 파티션을 정상으로 바꾸지 않는다")
        void 파티션별_상태() {
            List<ConsumerRecord<byte[], byte[]>> mixed = new ArrayList<>(records(0, 2));
            mixed.addAll(records(3, 1));
            doThrow(new StoreException("insert failed: simulated")).when(writer).insertBatch(anyList(), anyString());
            assertThatThrownBy(() -> listener.onBatch(mixed)).isInstanceOf(StoreException.class);
            assertThat(status.snapshot()).containsEntry("failingPartitions", List.of(0, 3));

            reset(writer);
            listener.onBatch(records(3, 1));
            assertThat(status.healthy()).isFalse();
            assertThat(status.snapshot()).containsEntry("failingPartitions", List.of(0));

            listener.onBatch(records(0, 2));
            assertThat(status.healthy()).isTrue();
            assertThat(status.snapshot()).containsEntry("failingPartitions", List.of())
                    .containsEntry("consecutiveFailures", 0L)
                    .containsEntry("lastStoredOffsets", Map.of(0, 101L, 3, 100L));
        }

        @Test
        @DisplayName("봉투 결함이 하나라도 있으면 저장하지 않고 복구 불가로 멈춘다 — 사유 코드와 위치를 남긴다")
        void 결함이면_멈춤() {
            List<ConsumerRecord<byte[], byte[]>> batch = records(2);
            batch.add(record(0, 102, "{\"schema_version\":2}".getBytes(StandardCharsets.UTF_8)));
            assertThatThrownBy(() -> listener.onBatch(batch)).isInstanceOf(UnrecoverableRecordException.class)
                    .hasMessageContaining("UNSUPPORTED_SCHEMA_VERSION").hasMessageContaining("oht.logs.v1-0@102");
            verifyNoInteractions(writer);
            verify(quarantine, never()).publishAll(anyList());
            assertThat(status.healthy()).isFalse();
        }

        @Test
        @DisplayName("음수 offset 메시지도 결함으로 멈춘다 — 전에는 통과해 ClickHouse가 묶음째 거부하는 독 묶음이 됐다")
        void 음수_offset() {
            List<ConsumerRecord<byte[], byte[]>> batch = records(1);
            batch.add(record(0, 101, json(event(-5))));
            assertThatThrownBy(() -> listener.onBatch(batch)).isInstanceOf(UnrecoverableRecordException.class)
                    .hasMessageContaining("INVALID_OFFSET");
            verifyNoInteractions(writer);
        }
    }

    @Nested
    @DisplayName("격리 켜짐")
    class QuarantineOn {

        final LogWriter writer = mock(LogWriter.class);
        final QuarantinePublisher quarantine = mock(QuarantinePublisher.class);
        final PipelineStatus status = new PipelineStatus(Clock.systemUTC());
        final SimpleMeterRegistry meters = new SimpleMeterRegistry();
        final LogBatchListener listener = new LogBatchListener(new RecordDecoder(MAPPER), writer, quarantine, status,
                meters, properties());

        QuarantineOn() {
            when(quarantine.enabled()).thenReturn(true);
            when(quarantine.topic()).thenReturn("oht.logs.quarantine.v1");
        }

        private List<ConsumerRecord<byte[], byte[]>> mixed() {
            return new ArrayList<>(List.of(
                    record(0, 100, json(event(0))),
                    record(0, 101, "not json".getBytes(StandardCharsets.UTF_8)),
                    record(0, 102, json(event(50))),
                    record(0, 103, "{\"schema_version\":2}".getBytes(StandardCharsets.UTF_8))));
        }

        @Test
        @DisplayName("정상은 INSERT, 결함은 격리. 둘 다 끝나야 반환(= commit)하고 상태에 따로 센다")
        @SuppressWarnings("unchecked")
        void 정상_저장_결함_격리() {
            listener.onBatch(mixed());

            ArgumentCaptor<List<LogEvent>> stored = ArgumentCaptor.forClass(List.class);
            verify(writer).insertBatch(stored.capture(), anyString());
            assertThat(stored.getValue()).extracting(LogEvent::offset).containsExactly(0L, 50L);
            ArgumentCaptor<List<QuarantinePublisher.Entry>> quarantined = ArgumentCaptor.forClass(List.class);
            verify(quarantine).publishAll(quarantined.capture());
            assertThat(quarantined.getValue()).extracting(e -> e.record().offset()).containsExactly(101L, 103L);
            assertThat(quarantined.getValue()).extracting(e -> e.defect().reason())
                    .containsExactly(DefectReason.MALFORMED_JSON, DefectReason.UNSUPPORTED_SCHEMA_VERSION);
            assertThat(status.healthy()).isTrue();
            assertThat(status.snapshot()).containsEntry("recordsStored", 2L).containsEntry("recordsQuarantined", 2L)
                    .containsEntry("lastQuarantineReason", "UNSUPPORTED_SCHEMA_VERSION")
                    .containsEntry("lastStoredOffsets", Map.of(0, 103L));
            assertThat(meters.counter("oht.pipeline.quarantined", "reason", "MALFORMED_JSON").count()).isEqualTo(1);
        }

        @Test
        @DisplayName("묶음이 전부 결함이면 INSERT 없이 격리만 한다")
        void 전부_결함() {
            listener.onBatch(List.of(record(0, 100, null), record(0, 101, json(event(-1)))));
            verifyNoInteractions(writer);
            verify(quarantine).publishAll(anyList());
            assertThat(status.snapshot()).containsEntry("recordsQuarantined", 2L);
        }

        @Test
        @DisplayName("원문 해석 실패(INVALID)는 격리하지 않고 저장한다")
        void 원문_해석_실패는_저장() {
            LogEvent invalid = new LogEvent(1, "TEST-0001", "run-a/TEST-0001/SideLogger/SIDEA_20300101_00.jsonl", 0,
                    "SideLogger", "SIDEA", Instant.parse("2030-01-01T00:00:01Z"), Instant.parse("2030-01-01T00:00:02Z"),
                    Instant.parse("2030-01-01T00:00:01Z"), "collected_at", "", "", "", "", "INVALID", "MALFORMED_JSON",
                    "not a normalized line");
            listener.onBatch(List.of(record(0, 100, json(invalid))));
            verify(writer).insertBatch(eq(List.of(invalid)), anyString());
            verify(quarantine, never()).publishAll(anyList());
        }

        @Test
        @DisplayName("격리 쓰기 실패는 멈춤이 아니라 재시도 대상: 예외로 commit을 막고 실패 중 파티션으로 남긴다. INSERT는 먼저 했다")
        void 격리_실패() {
            doThrow(new QuarantineException("quarantine send failed: TimeoutException")).when(quarantine)
                    .publishAll(anyList());
            assertThatThrownBy(() -> listener.onBatch(mixed())).isInstanceOf(QuarantineException.class);
            verify(writer).insertBatch(anyList(), anyString());
            assertThat(status.healthy()).isFalse();
            assertThat(status.snapshot()).containsEntry("failingPartitions", List.of(0))
                    .containsEntry("recordsQuarantined", 0L).doesNotContainKey("stoppedReason");
        }

        @Test
        @DisplayName("INSERT가 실패하면 격리하지 않는다 — 저장소 장애 재시도마다 같은 결함이 격리 토픽에 쌓이지 않게")
        void 저장_실패면_격리_안함() {
            doThrow(new StoreException("insert failed: simulated")).when(writer).insertBatch(anyList(), anyString());
            assertThatThrownBy(() -> listener.onBatch(mixed())).isInstanceOf(StoreException.class);
            verify(quarantine, never()).publishAll(anyList());
        }
    }
}
