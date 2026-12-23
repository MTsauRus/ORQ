package ssafy.a508.logcollector.pipeline;

import static ssafy.a508.logcollector.pipeline.QuarantineHeaders.put;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;

/**
 * 봉투 결함 레코드를 격리 토픽에 쓰고 모든 ACK를 기다린다(BUF-303). 원 레코드의 key · value는 바이트 그대로 옮기고,
 * 출처 · 사유는 헤더({@link QuarantineHeaders})에 붙인다.
 *
 * <p>ACK가 하나라도 없으면 {@link QuarantineException} — 저장 워커는 그 묶음을 commit하지 않고 다시 시도한다.
 *
 * <p>프로듀서는 수집 서버와 같은 설정(acks=all · 멱등 · 시간 제한)을 물려받고 직렬화만 바이트로 바꾼다. Spring 빈으로
 * 노출하지 않는다: ProducerFactory · KafkaTemplate 빈을 하나 더 두면 Boot 자동 설정(수집 서버의 문자열 KafkaTemplate)이 물러난다.
 */
public class QuarantinePublisher implements AutoCloseable {

    private final boolean enabled;
    private final String topic;
    private final Duration timeout;
    private final Clock clock;
    private final String host;
    private final DefaultKafkaProducerFactory<byte[], byte[]> factory;
    private final KafkaTemplate<byte[], byte[]> template;

    /** @param producerConfig Boot가 만든 프로듀서 설정(spring.kafka.producer.*) */
    public QuarantinePublisher(PipelineProperties props, Map<String, Object> producerConfig, Clock clock) {
        this.enabled = props.quarantine().enabled();
        this.topic = props.quarantine().topic();
        this.timeout = props.quarantine().publishTimeout();
        this.clock = clock;
        this.host = hostName();
        if (enabled) {
            Map<String, Object> c = new HashMap<>(producerConfig);
            c.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
            c.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
            c.put(ProducerConfig.CLIENT_ID_CONFIG, "oht-quarantine");
            c.put(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, props.quarantineMaxMessageBytes());
            this.factory = new DefaultKafkaProducerFactory<>(c);
            this.template = new KafkaTemplate<>(factory);
        } else {
            this.factory = null;
            this.template = null;
        }
    }

    public boolean enabled() {
        return enabled;
    }

    public String topic() {
        return topic;
    }

    /** 격리할 레코드 하나와 그 사유. */
    public record Entry(ConsumerRecord<byte[], byte[]> record, RecordDecoder.Defect defect) {
    }

    public void publishAll(List<Entry> entries) {
        if (!enabled) {
            throw new IllegalStateException("quarantine is disabled (oht.pipeline.quarantine.enabled=false)");
        }
        String at = clock.instant().toString();
        String worker = host + "/" + Thread.currentThread().getName();
        List<CompletableFuture<?>> acks = new ArrayList<>(entries.size());
        try {
            for (Entry e : entries) {
                CompletableFuture<?> ack = template.send(toQuarantine(e, at, worker));
                // 토픽이 없으면 send()가 max.block.ms씩 막힌다. 이미 실패한 게 보이면 나머지는 보내지 않는다.
                if (ack.isCompletedExceptionally()) {
                    ack.get();
                }
                acks.add(ack);
            }
            CompletableFuture.allOf(acks.toArray(CompletableFuture[]::new))
                    .get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            throw new QuarantineException("quarantine ACK timeout after " + timeout.toMillis() + " ms");
        } catch (ExecutionException e) {
            throw new QuarantineException("quarantine send failed: " + QueueMonitor.describe(e.getCause()));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new QuarantineException("interrupted while waiting for quarantine ACK");
        } catch (RuntimeException e) {
            throw new QuarantineException("quarantine send failed: " + QueueMonitor.describe(e));
        }
    }

    ProducerRecord<byte[], byte[]> toQuarantine(Entry e, String at, String worker) {
        ConsumerRecord<byte[], byte[]> r = e.record();
        RecordHeaders headers = new RecordHeaders();
        for (Header h : r.headers()) {
            if (!QuarantineHeaders.SET_ON_QUARANTINE.contains(h.key())) {
                headers.add(h);
            }
        }
        put(headers, QuarantineHeaders.REASON, e.defect().reason());
        put(headers, QuarantineHeaders.SOURCE_TOPIC, r.topic());
        put(headers, QuarantineHeaders.SOURCE_PARTITION, r.partition());
        put(headers, QuarantineHeaders.SOURCE_OFFSET, r.offset());
        put(headers, QuarantineHeaders.SOURCE_TIMESTAMP, r.timestamp());
        if (e.defect().schemaVersion() != null) {
            put(headers, QuarantineHeaders.SCHEMA_VERSION, e.defect().schemaVersion());
        }
        put(headers, QuarantineHeaders.QUARANTINED_AT, at);
        put(headers, QuarantineHeaders.WORKER, worker);
        if (headers.lastHeader(QuarantineHeaders.REPLAYS) == null) {
            put(headers, QuarantineHeaders.REPLAYS, 0);
        }
        // 시각은 비워 둔다: 프로듀서가 지금 시각을 찍어 격리 보존이 "격리된 때"부터 계산된다.
        return new ProducerRecord<>(topic, null, null, r.key(), r.value(), headers);
    }

    @Override
    public void close() {
        if (factory != null) {
            factory.destroy();
        }
    }

    private static String hostName() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException e) {
            return "unknown-host";
        }
    }
}
