package ssafy.a508.logcollector.ingest;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;

import ssafy.a508.logcollector.pipeline.LogEvent;
import tools.jackson.databind.ObjectMapper;

/**
 * 요청 하나의 이벤트를 전부 Kafka에 보내고, 모든 ACK(acks=all)가 올 때까지 기다린다.
 * 하나라도 실패 · 시간 초과면 {@link PublishFailedException} — 호출자는 503을 돌려주고 에이전트가 전체를 다시 보낸다.
 * 일부는 이미 기록됐을 수 있으므로 중복은 저장 쪽(FINAL)에서 논리적으로 지운다.
 *
 * <p>위치 전용 토픽 복사({@link LiveTap}, SRV-215)는 원래 토픽 send 직후에 같은 직렬화 문자열로 넘긴다. 복사는 ACK를 기다리지 않고
 * 실패해도 이 요청을 실패시키지 않는다.
 */
public class LogPublisher {

    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper mapper;
    private final String topic;
    private final Duration timeout;
    private final LiveTap tap;

    public LogPublisher(KafkaTemplate<String, String> kafka, ObjectMapper mapper, String topic, Duration timeout) {
        this(kafka, mapper, topic, timeout, LiveTap.off());
    }

    public LogPublisher(KafkaTemplate<String, String> kafka, ObjectMapper mapper, String topic, Duration timeout,
                        LiveTap tap) {
        this.kafka = kafka;
        this.mapper = mapper;
        this.topic = topic;
        this.timeout = timeout;
        this.tap = tap;
    }

    /** events는 한 번만 순회한다. 생성·직렬화·발행을 한 건씩 진행한다. */
    public void publishAll(Iterable<LogEvent> events) {
        List<CompletableFuture<Void>> acks = new ArrayList<>();
        LiveTap.Request copy = tap.begin();
        try {
            for (LogEvent e : events) {
                // SendResult는 ProducerRecord와 직렬화 문자열을 포함한다. 성공한 요청 본문을
                // 마지막 ACK까지 붙잡지 않도록 대기 목록에는 결과 없는 완료 신호만 남긴다.
                // 원래 토픽에는 요약 헤더를 붙이지 않는다 — 실시간 위치는 복사 토픽(헤더 있음)만 읽는다(SRV-215).
                String json = mapper.writeValueAsString(e);
                ProducerRecord<String, String> record = new ProducerRecord<>(topic, e.deviceId(), json);
                acks.add(kafka.send(record).thenApply(result -> null));
                copy.offer(e, json);
            }
            copy.finish();
            CompletableFuture.allOf(acks.toArray(CompletableFuture[]::new))
                    .get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            throw new PublishFailedException("Kafka ACK timeout after " + timeout.toMillis() + " ms");
        } catch (ExecutionException e) {
            throw new PublishFailedException("Kafka send failed: " + describe(e.getCause()));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new PublishFailedException("interrupted while waiting for Kafka ACK");
        } catch (RuntimeException e) {
            throw new PublishFailedException("Kafka send failed: " + describe(e));
        }
    }

    /** 예외 메시지 대신 클래스 이름만 남긴다(메시지에 레코드 내용이 섞일 가능성을 닫는다). */
    static String describe(Throwable t) {
        StringBuilder sb = new StringBuilder();
        for (int depth = 0; t != null && depth < 4; depth++, t = t.getCause()) {
            if (!sb.isEmpty()) {
                sb.append(" <- ");
            }
            sb.append(t.getClass().getSimpleName());
        }
        return sb.toString();
    }

    public static class PublishFailedException extends RuntimeException {
        public PublishFailedException(String message) {
            super(message);
        }
    }
}
