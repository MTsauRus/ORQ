package ssafy.a508.logcollector.ingest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.time.Instant;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import ssafy.a508.logcollector.pipeline.LogEvent;
import tools.jackson.databind.json.JsonMapper;

class LogPublisherTest {
    private static final String TOPIC = "synthetic-ingest";
    private final JsonMapper mapper = JsonMapper.builder().build();
    @SuppressWarnings("unchecked")
    private final KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);

    private LogEvent event(long offset) {
        Instant now = Instant.parse("2030-06-01T00:00:00Z");
        return new LogEventFactory(new NormalizedLineParser(mapper)).create(
                new LogEnvelope("TEST-0001", "run/TEST-0001/MAIN_A/synthetic.jsonl", offset, now,
                        "synthetic-invalid-" + offset), now);
    }

    private LogPublisher publisher(Duration timeout) {
        return new LogPublisher(kafka, mapper, TOPIC, timeout);
    }

    @SuppressWarnings("unchecked")
    private static ProducerRecord<String, String> anyRecord() {
        return any(ProducerRecord.class);
    }

    @Test
    @DisplayName("이벤트는 한 번만 생성·직렬화·발행하며 마지막 ACK까지 기다리고 완료 결과의 본문은 보유하지 않는다")
    void lazy_send_waits_all_acks_and_discards_success_payload() throws Exception {
        List<LogEvent> input = List.of(event(0), event(100));
        AtomicInteger produced = new AtomicInteger();
        AtomicInteger sent = new AtomicInteger();
        AtomicInteger iteratorCalls = new AtomicInteger();
        Iterable<LogEvent> lazy = () -> {
            assertThat(iteratorCalls.incrementAndGet()).isEqualTo(1);
            return new Iterator<>() {
                @Override public boolean hasNext() { return produced.get() < input.size(); }
                @Override public LogEvent next() { return input.get(produced.getAndIncrement()); }
            };
        };
        List<CompletionTrackingFuture> acks = List.of(new CompletionTrackingFuture(), new CompletionTrackingFuture());
        CountDownLatch allSent = new CountDownLatch(input.size());
        CountDownLatch returned = new CountDownLatch(1);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        when(kafka.send(anyRecord())).thenAnswer(call -> {
            int index = sent.getAndIncrement();
            assertThat(produced.get()).isEqualTo(index + 1);
            ProducerRecord<String, String> record = call.getArgument(0);
            assertThat(record.topic()).isEqualTo(TOPIC);
            assertThat(record.key()).isEqualTo("TEST-0001");
            assertThat(mapper.readValue(record.value(), LogEvent.class)).isEqualTo(input.get(index));
            assertThat(record.headers().toArray()).as("원래 토픽에는 요약 헤더를 붙이지 않는다(SRV-215)").isEmpty();
            allSent.countDown();
            return acks.get(index);
        });
        Thread worker = Thread.ofPlatform().daemon().start(() -> {
            try {
                publisher(Duration.ofSeconds(5)).publishAll(lazy);
            } catch (Throwable e) {
                failure.set(e);
            } finally {
                returned.countDown();
            }
        });
        try {
            assertThat(allSent.await(5, TimeUnit.SECONDS)).isTrue();
            acks.get(1).complete(new SendResult<>(new ProducerRecord<>(TOPIC, "key", "synthetic-payload-1"), null));
            assertThat(returned.await(100, TimeUnit.MILLISECONDS)).isFalse();
            acks.get(0).complete(new SendResult<>(new ProducerRecord<>(TOPIC, "key", "synthetic-payload-0"), null));
            assertThat(returned.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(failure.get()).isNull();
            assertThat(sent.get()).isEqualTo(2);
            for (CompletionTrackingFuture ack : acks) {
                assertThat(ack.completionOnly).isNotNull();
                assertThat(ack.completionOnly.join()).isNull();
            }
        } finally {
            worker.interrupt();
            worker.join(5000);
        }
    }

    @Test
    @DisplayName("Kafka ACK 시간 초과는 기존 timeout 예외로 전달한다")
    void ack_timeout() {
        when(kafka.send(anyRecord())).thenReturn(new CompletableFuture<>());
        assertThatThrownBy(() -> publisher(Duration.ofMillis(20)).publishAll(List.of(event(0))))
                .isInstanceOf(LogPublisher.PublishFailedException.class)
                .hasMessage("Kafka ACK timeout after 20 ms");
    }

    @Test
    @DisplayName("비동기 ACK 실패와 동기 발행 실패는 원문 없는 예외 종류만 반환한다")
    void failed_send_is_sanitized() {
        when(kafka.send(anyRecord())).thenReturn(
                CompletableFuture.failedFuture(new IllegalStateException("synthetic-private-payload")));
        assertThatThrownBy(() -> publisher(Duration.ofSeconds(1)).publishAll(List.of(event(0))))
                .isInstanceOf(LogPublisher.PublishFailedException.class)
                .hasMessageContaining("IllegalStateException")
                .hasMessageNotContaining("synthetic-private-payload");
        when(kafka.send(anyRecord())).thenThrow(new IllegalArgumentException("synthetic-private-payload"));
        assertThatThrownBy(() -> publisher(Duration.ofSeconds(1)).publishAll(List.of(event(0))))
                .isInstanceOf(LogPublisher.PublishFailedException.class)
                .hasMessage("Kafka send failed: IllegalArgumentException");
    }

    @Test
    @DisplayName("SRV-207 부분 발행(ACK 실패): 앞 2건이 ACK돼도 3번째 ACK가 실패하면 요청 전체가 실패(503)하고, 재전송은 같은 3건(identity)을 다시 보낸다")
    void partial_publish_fails_whole_request_and_resend_keeps_identity() {
        List<LogEvent> input = List.of(event(0), event(100), event(200));
        List<String> keys = new java.util.ArrayList<>();
        AtomicInteger attempt = new AtomicInteger();
        when(kafka.send(anyRecord())).thenAnswer(call -> {
            ProducerRecord<String, String> record = call.getArgument(0);
            LogEvent sent = mapper.readValue(record.value(), LogEvent.class);
            keys.add(attempt.get() + ":" + record.key() + "|" + sent.source() + "|" + sent.offset());
            // 첫 시도: offset 200만 브로커가 거절(앞 두 건은 이미 기록됨). 둘째 시도(에이전트 재전송): 전부 ACK
            if (attempt.get() == 0 && sent.offset() == 200)
                return CompletableFuture.failedFuture(new IllegalStateException("synthetic broker failure"));
            return CompletableFuture.completedFuture(new SendResult<>(record, null));
        });

        assertThatThrownBy(() -> publisher(Duration.ofSeconds(1)).publishAll(input))
                .as("하나라도 실패하면 200이 아니다 — ApiExceptionHandler가 503 + Retry-After로 바꾼다")
                .isInstanceOf(LogPublisher.PublishFailedException.class)
                .hasMessageContaining("IllegalStateException");
        assertThat(keys).as("실패 전 앞 두 건은 이미 Kafka에 보냈다(물리 중복의 원인)").hasSize(3);

        attempt.set(1);
        publisher(Duration.ofSeconds(1)).publishAll(input);
        List<String> first = keys.subList(0, 3).stream().map(k -> k.substring(2)).toList();
        List<String> resend = keys.subList(3, 6).stream().map(k -> k.substring(2)).toList();
        assertThat(resend).as("재전송은 같은 (device_id, source, offset) — 저장 쪽 FINAL이 논리 1건으로 합친다").isEqualTo(first);
        assertThat(first).containsExactly(
                "TEST-0001|run/TEST-0001/MAIN_A/synthetic.jsonl|0",
                "TEST-0001|run/TEST-0001/MAIN_A/synthetic.jsonl|100",
                "TEST-0001|run/TEST-0001/MAIN_A/synthetic.jsonl|200");
    }

    @Test
    @DisplayName("SRV-207 부분 발행(send 예외): 2번째 send가 바로 예외를 던지면 거기서 멈추고 요청 전체가 실패(503) — 1번째는 이미 보냈다")
    void partial_publish_sync_send_failure_stops_and_fails_request() {
        List<LogEvent> input = List.of(event(0), event(100), event(200));
        AtomicInteger calls = new AtomicInteger();
        when(kafka.send(anyRecord())).thenAnswer(call -> {
            if (calls.incrementAndGet() == 2) throw new IllegalStateException("synthetic buffer full");
            ProducerRecord<String, String> record = call.getArgument(0);
            return CompletableFuture.completedFuture(new SendResult<>(record, null));
        });
        assertThatThrownBy(() -> publisher(Duration.ofSeconds(1)).publishAll(input))
                .isInstanceOf(LogPublisher.PublishFailedException.class)
                .hasMessage("Kafka send failed: IllegalStateException");
        assertThat(calls.get()).as("1번째는 보냈고(물리 중복 원인) 3번째는 보내지 않았다").isEqualTo(2);
    }

    @Test
    @DisplayName("ACK 대기 중 인터럽트는 호출 스레드의 인터럽트 플래그를 복구한다")
    void interrupted_wait_restores_flag() throws Exception {
        CountDownLatch sent = new CountDownLatch(1);
        AtomicBoolean interrupted = new AtomicBoolean();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        when(kafka.send(anyRecord())).thenAnswer(call -> {
            sent.countDown();
            return new CompletableFuture<SendResult<String, String>>();
        });
        Thread worker = Thread.ofPlatform().daemon().start(() -> {
            try {
                publisher(Duration.ofSeconds(5)).publishAll(List.of(event(0)));
            } catch (Throwable e) {
                failure.set(e);
                interrupted.set(Thread.currentThread().isInterrupted());
            }
        });
        try {
            assertThat(sent.await(5, TimeUnit.SECONDS)).isTrue();
            worker.interrupt();
            worker.join(5000);
            assertThat(worker.isAlive()).isFalse();
            assertThat(interrupted).isTrue();
            assertThat(failure.get()).isInstanceOf(LogPublisher.PublishFailedException.class)
                    .hasMessage("interrupted while waiting for Kafka ACK");
        } finally {
            worker.interrupt();
            worker.join(5000);
        }
    }

    @Test
    @DisplayName("SRV-215 복사: 원래 토픽 send 뒤 같은 직렬화 문자열을 복사하고, 복사 실패는 요청을 실패시키지 않는다")
    void live_tap_reuses_payload_and_never_fails_request() {
        Instant t = Instant.parse("2030-06-01T00:00:00Z");
        LogEvent positional = new LogEvent(LogEvent.SCHEMA_VERSION, "TEST-0001", "run/TEST-0001/SideLogger/SIDEA.jsonl", 1,
                "normalized", "SIDEA", t, t, t, LogEvent.TIME_FROM_RAW, "INFO", "COM", "UNIT_REPORT", "{\"at_point\":1}",
                "VALID", null, "synthetic-1");
        List<String> mainValues = new java.util.ArrayList<>();
        when(kafka.send(anyRecord())).thenAnswer(call -> {
            ProducerRecord<String, String> r = call.getArgument(0);
            mainValues.add(r.value());
            return CompletableFuture.completedFuture((SendResult<String, String>) null);
        });
        org.apache.kafka.clients.producer.MockProducer<String, String> live =
                new org.apache.kafka.clients.producer.MockProducer<>(true, null,
                        new org.apache.kafka.common.serialization.StringSerializer(),
                        new org.apache.kafka.common.serialization.StringSerializer());
        LiveTap tap = new LiveTap(live, "oht.live.v1", mapper, new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
        new LogPublisher(kafka, mapper, TOPIC, Duration.ofSeconds(5), tap).publishAll(List.of(positional, event(2)));

        assertThat(mainValues).hasSize(2);
        assertThat(live.history()).hasSize(2); // 위치 줄 복사 + 수신 요약 1건
        assertThat(live.history().getFirst().value()).isSameAs(mainValues.getFirst());
        assertThat(live.history().getLast().key()).isEqualTo("TEST-0001");

        live.sendException = new org.apache.kafka.common.KafkaException("synthetic");
        new LogPublisher(kafka, mapper, TOPIC, Duration.ofSeconds(5), tap).publishAll(List.of(positional, event(3)));
        assertThat(mainValues).hasSize(4);
    }

    /** 보유하는 완료 신호가 SendResult 대신 null인지 확인한다. 테스트 입력은 모두 합성이다. */
    private static final class CompletionTrackingFuture extends CompletableFuture<SendResult<String, String>> {
        private CompletableFuture<?> completionOnly;

        @Override
        public <U> CompletableFuture<U> thenApply(Function<? super SendResult<String, String>, ? extends U> fn) {
            CompletableFuture<U> next = super.thenApply(fn);
            completionOnly = next;
            return next;
        }
    }
}
