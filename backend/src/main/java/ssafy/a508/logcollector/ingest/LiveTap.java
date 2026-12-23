package ssafy.a508.logcollector.ingest;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import tools.jackson.databind.ObjectMapper;

import ssafy.a508.logcollector.live.LiveNormalizer;
import ssafy.a508.logcollector.pipeline.LogEvent;

/**
 * 위치 전용 토픽 복사(SRV-215, 결정 0028). 실시간 위치 api가 원래 토픽 전체를 받지 않도록, ingest가 요청마다 화면에 필요한 것만
 * 작은 토픽에 한 부 더 쓴다.
 *
 * <ul>
 *   <li>위치 관련 줄({@link LiveNormalizer#isPositional}): 원래 토픽과 같은 키 · 값(직렬화 문자열 재사용).</li>
 *   <li>DSH-524 상태 신호(MAIN 상태 변경 · 알람, {@link LiveNormalizer#isStatusSignal})도 위치 줄과 같이 그대로 복사한다.</li>
 *   <li>나머지 줄: 요청이 끝날 때 차량마다 1건의 <b>수신 요약</b> — 그 요청에서 발생 시각이 가장 늦은 줄의 봉투에서 원문 · data ·
 *       오류 문구를 비운 것. api는 보통 봉투처럼 열어 위치와 무관한 줄로 처리한다(heard · 마지막 수신 시각). DSH-524: data 에는 그
 *       요청에서 요약된 줄 수와 ERROR · FATAL 줄 수({@code {"heard_lines":N,"heard_errors":E}}) — api 의 오류 비율 판정용.</li>
 * </ul>
 *
 * <p>best-effort다. ACK를 기다리지 않고, 실패는 세기만 하며 예외를 수집 요청으로 던지지 않는다. 수집 서버의 200 조건은 원래 토픽
 * ACK뿐이다. 프로듀서를 따로 두어(버퍼 · 대기 분리) 작은 토픽의 문제가 원래 토픽 send를 막지 않게 한다. Spring 빈으로 노출하지 않는
 * 이유는 {@code QuarantinePublisher}와 같다(KafkaTemplate 빈을 하나 더 두면 Boot 자동 설정이 물러난다).
 */
public class LiveTap implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(LiveTap.class);
    private static final long WARN_EVERY_MS = 60_000;

    private final Producer<String, String> producer;
    private final String topic;
    private final ObjectMapper mapper;
    private final Counter eventSent;
    private final Counter eventFailed;
    private final Counter heardSent;
    private final Counter heardFailed;
    private final AtomicLong lastWarnMs = new AtomicLong(Long.MIN_VALUE);
    private volatile boolean warmedUp;
    private volatile boolean closed;

    /** 시험 · {@link #create}용. @param producer null이면 꺼짐 */
    public LiveTap(Producer<String, String> producer, String topic, ObjectMapper mapper, MeterRegistry meters) {
        this.producer = producer;
        this.topic = topic;
        this.mapper = mapper;
        this.eventSent = counter(meters, "event", "sent");
        this.eventFailed = counter(meters, "event", "failed");
        this.heardSent = counter(meters, "heard", "sent");
        this.heardFailed = counter(meters, "heard", "failed");
    }

    public static LiveTap off() {
        return new LiveTap(null, null, null, null);
    }

    /**
     * 설정대로 만든다. 꺼져 있으면 {@link #off()}.
     *
     * @param pipelineTopic  원래 토픽. 복사 토픽과 같으면 같은 토픽에 두 번 쓰게 되므로 시작하지 않는다
     * @param producerConfig Boot가 만든 프로듀서 설정(spring.kafka.producer.*) — acks · 멱등 · zstd를 물려받는다
     */
    public static LiveTap create(LiveTapProperties props, String pipelineTopic, Map<String, Object> producerConfig,
                                 ObjectMapper mapper, MeterRegistry meters) {
        if (!props.enabled()) {
            return off();
        }
        if (props.topic().equals(pipelineTopic)) {
            throw new IllegalStateException("oht.live.tap.topic must differ from oht.pipeline.topic: " + pipelineTopic);
        }
        Map<String, Object> c = new HashMap<>(producerConfig);
        c.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        c.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        c.put(ProducerConfig.CLIENT_ID_CONFIG, "oht-live-tap");
        c.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, props.maxBlock().toMillis());
        LiveTap tap = new LiveTap(new KafkaProducer<>(c), props.topic(), mapper, meters);
        tap.warmUp(Duration.ofSeconds(60));
        return tap;
    }

    /**
     * {@code max.block.ms}가 0이면 토픽 메타데이터가 오기 전의 레코드는 버려진다. 시작할 때 따로 받아 두어 첫 요청의 복사가
     * 빠지지 않게 한다. 실패해도 복사는 동작한다(첫 send가 메타데이터를 다시 요청한다).
     */
    private void warmUp(Duration max) {
        Thread t = new Thread(() -> {
            long deadline = System.currentTimeMillis() + max.toMillis();
            while (!closed && System.currentTimeMillis() < deadline) {
                try {
                    int partitions = producer.partitionsFor(topic).size();
                    warmedUp = true;
                    log.info("live tap ready: {} ({} partitions)", topic, partitions);
                    return;
                } catch (RuntimeException e) {
                    try {
                        Thread.sleep(200);
                    } catch (InterruptedException ie) {
                        return;
                    }
                }
            }
            if (!closed) {
                log.warn("live tap: no metadata for {} within {}; copies may be dropped until it appears", topic, max);
            }
        }, "live-tap-warmup");
        t.setDaemon(true);
        t.start();
    }

    /** 시작 때 토픽 메타데이터를 받았는가(시험 · 진단용). */
    public boolean warmedUp() {
        return warmedUp;
    }

    public boolean enabled() {
        return producer != null;
    }

    /** 수집 요청 하나의 복사를 시작한다. 한 스레드에서 {@link Request#offer}를 줄마다, 끝에 {@link Request#finish}를 한 번 부른다. */
    public Request begin() {
        return producer == null ? Request.NONE : new Batch();
    }

    /** 수집 요청 하나의 복사. 어떤 메서드도 예외를 던지지 않는다. */
    public interface Request {

        Request NONE = new Request() {
            @Override
            public void offer(LogEvent e, String json) {
            }

            @Override
            public void finish() {
            }
        };

        /** @param json 원래 토픽에 보낸 직렬화 문자열(위치 관련 줄은 그대로 보낸다) */
        void offer(LogEvent e, String json);

        /** 수신 요약을 보낸다. */
        void finish();
    }

    private final class Batch implements Request {

        /** 장비별로 지금까지 본 위치와 무관한 줄 중 발생 시각이 가장 늦은 것(같으면 나중 줄)과 그런 줄 수(전체 · ERROR). */
        private final Map<String, Kept> latest = new HashMap<>();

        @Override
        public void offer(LogEvent e, String json) {
            if (LiveNormalizer.isLiveCopied(e.eventGroup(), e.eventName())) {
                send(e, json, eventSent, eventFailed);
            } else {
                Kept k = latest.get(e.deviceId());
                if (k == null) {
                    k = new Kept(e);
                    latest.put(e.deviceId(), k);
                } else if (!e.eventTime().isBefore(k.event.eventTime())) {
                    k.event = e;
                }
                k.lines++;
                if (LiveNormalizer.isErrorLevel(e.level())) {
                    k.errors++;
                }
            }
        }

        @Override
        public void finish() {
            for (Kept k : latest.values()) {
                String json;
                try {
                    json = mapper.writeValueAsString(summary(k.event, k.lines, k.errors));
                } catch (RuntimeException ex) {
                    failed(heardFailed, ex);
                    continue;
                }
                send(k.event, json, heardSent, heardFailed);
            }
            latest.clear();
        }
    }

    private static final class Kept {
        LogEvent event;
        int lines;
        int errors;

        Kept(LogEvent event) {
            this.event = event;
        }
    }

    /**
     * 수신 요약 봉투: identity · 시각 · 종류는 그대로, 원문은 빈 문자열(봉투 검사가 허용), 오류 문구는 비우고, data 는 그 요청에서
     * 요약된 줄 수 · ERROR 줄 수(Rust {@code live_tap::Summary} 와 같은 문자열).
     */
    static LogEvent summary(LogEvent e, int lines, int errors) {
        return new LogEvent(e.schemaVersion(), e.deviceId(), e.source(), e.offset(), e.logFamily(), e.logType(),
                e.collectedAt(), e.receivedAt(), e.eventTime(), e.eventTimeSource(), e.level(), e.eventGroup(),
                e.eventName(), "{\"heard_lines\":" + lines + ",\"heard_errors\":" + errors + "}", e.parseStatus(), null, "");
    }

    private void send(LogEvent e, String json, Counter sent, Counter failed) {
        try {
            producer.send(new ProducerRecord<>(topic, e.deviceId(), json),
                    (metadata, ex) -> {
                        if (ex == null) {
                            sent.increment();
                        } else {
                            failed(failed, ex);
                        }
                    });
        } catch (RuntimeException ex) {
            failed(failed, ex);
        }
    }

    private void failed(Counter failed, Exception ex) {
        failed.increment();
        long now = System.currentTimeMillis();
        long last = lastWarnMs.get();
        if ((last == Long.MIN_VALUE || now - last >= WARN_EVERY_MS) && lastWarnMs.compareAndSet(last, now)) {
            log.warn("live tap copy to {} failed ({}); dropping — ingest is not affected", topic,
                    LogPublisher.describe(ex));
        }
    }

    private static Counter counter(MeterRegistry meters, String kind, String result) {
        return meters == null ? null
                : Counter.builder("oht.live.tap.records").tag("kind", kind).tag("result", result)
                        .description("위치 전용 토픽 복사(SRV-215)").register(meters);
    }

    @Override
    public void close() {
        closed = true;
        if (producer != null) {
            producer.close(Duration.ofSeconds(5));
        }
    }
}
