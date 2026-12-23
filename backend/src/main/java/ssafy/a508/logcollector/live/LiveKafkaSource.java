package ssafy.a508.logcollector.live;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.LongAdder;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

import ssafy.a508.logcollector.pipeline.LogEvent;
import ssafy.a508.logcollector.pipeline.RecordDecoder;

/**
 * 라이브 소비자(§6-2). 저장 그룹({@code oht-store-v1})과 무관하게 <b>그룹 없이 전체 파티션을 assign</b>하고 offset을 commit하지 않는다.
 * 저장 워커의 파티션 배정 · commit · lag에 영향을 주지 않는다(브로커가 토픽을 한 번 더 내보낼 뿐).
 *
 * <p>시작할 때 {@code offsetsForTimes(지금 − replay)}로 각 파티션 위치를 잡아 최근 replay만큼을 다시 읽어 상태를 세운 뒤(§6-6),
 * 그 시점의 끝 offset을 모두 지나면 허브를 READY로 바꾼다. 브로커가 없거나 끊기면 1 → 10초 간격으로 다시 붙는다.
 * api 단독 프로필은 Spring Kafka 자동 구성을 제외하므로 {@link KafkaConsumer}를 직접 만든다.
 */
public final class LiveKafkaSource implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(LiveKafkaSource.class);

    private final LiveProperties props;
    private final LiveHub hub;
    private final RecordDecoder decoder;
    private final Clock clock;
    private volatile boolean running;
    private volatile KafkaConsumer<byte[], byte[]> consumer;
    private Thread thread;
    /** 봉투 결함 수(소비자 스레드가 세고 health가 읽는다). */
    private final LongAdder defects = new LongAdder();
    private volatile String lastError;

    public LiveKafkaSource(LiveProperties props, LiveHub hub, RecordDecoder decoder, Clock clock) {
        this.props = props;
        this.hub = hub;
        this.decoder = decoder;
        this.clock = clock;
    }

    @Override
    public void start() {
        if (!props.enabled() || running) {
            return;
        }
        running = true;
        thread = new Thread(this::run, "live-kafka");
        thread.setDaemon(true);
        thread.start();
    }

    @Override
    public void stop() {
        running = false;
        KafkaConsumer<byte[], byte[]> c = consumer;
        if (c != null) {
            c.wakeup();
        }
        if (thread != null) {
            thread.interrupt();
            try {
                thread.join(5_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    /** 소비자를 모두 만든 뒤(허브 포함) 시작하고, 종료는 먼저. */
    @Override
    public int getPhase() {
        return Integer.MAX_VALUE - 1000;
    }

    public long defects() {
        return defects.sum();
    }

    public String lastError() {
        return lastError;
    }

    private void run() {
        long backoffMs = 1_000;
        boolean ready = false;
        while (running) {
            try (KafkaConsumer<byte[], byte[]> c = new KafkaConsumer<>(consumerConfig())) {
                consumer = c;
                Map<TopicPartition, Long> endAtStart = assignAndSeek(c);
                // 재생할 것이 없으면 바로 준비 완료
                if (!ready && caughtUp(c, endAtStart)) {
                    ready = true;
                    hub.markReady();
                }
                backoffMs = 1_000;
                while (running) {
                    ConsumerRecords<byte[], byte[]> records = c.poll(props.pollTimeout());
                    hub.sourceHealthy(true);
                    if (!records.isEmpty()) {
                        hub.offer(decode(records));
                    }
                    if (!ready && caughtUp(c, endAtStart)) {
                        ready = true;
                        hub.markReady();
                    }
                }
            } catch (WakeupException | InterruptedException e) {
                if (running) {
                    log.warn("live consumer interrupted while running; restarting");
                } else {
                    break;
                }
            } catch (RuntimeException e) {
                lastError = e.getClass().getSimpleName();
                hub.sourceHealthy(false);
                log.warn("live consumer failed ({}); retrying in {} ms", e.toString(), backoffMs);
                try {
                    Thread.sleep(backoffMs);
                } catch (InterruptedException ie) {
                    break;
                }
                backoffMs = Math.min(backoffMs * 2, 10_000);
            } finally {
                consumer = null;
            }
        }
        log.info("live consumer stopped");
    }

    private Map<String, Object> consumerConfig() {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, props.bootstrapServers());
        cfg.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        cfg.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        cfg.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        cfg.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, props.maxPollRecords());
        cfg.put(ConsumerConfig.CLIENT_ID_CONFIG, "oht-live-" + hub.streamId());
        // 토픽은 쓰는 쪽(ingest)이 설정과 함께 만든다. 소비자가 먼저 붙어도 기본 설정으로 자동 생성되지 않게 한다.
        cfg.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false);
        // 그룹 없음(assign). group.id를 두지 않는다.
        return cfg;
    }

    /** 전체 파티션을 assign하고 재생 시작 위치로 seek한다. 돌려주는 값은 그 시점의 끝 offset(따라잡기 판정용). */
    private Map<TopicPartition, Long> assignAndSeek(KafkaConsumer<byte[], byte[]> c) {
        List<PartitionInfo> infos = c.partitionsFor(props.topic());
        if (infos == null || infos.isEmpty()) {
            throw new IllegalStateException("topic has no partitions yet: " + props.topic());
        }
        List<TopicPartition> tps = new ArrayList<>(infos.size());
        for (PartitionInfo p : infos) {
            tps.add(new TopicPartition(p.topic(), p.partition()));
        }
        c.assign(tps);
        Map<TopicPartition, Long> ends = c.endOffsets(tps);
        if (props.replay().isZero()) {
            c.seekToEnd(tps);
        } else {
            long from = clock.millis() - props.replay().toMillis();
            Map<TopicPartition, Long> query = new HashMap<>();
            for (TopicPartition tp : tps) {
                query.put(tp, from);
            }
            Map<TopicPartition, OffsetAndTimestamp> found = c.offsetsForTimes(query);
            for (TopicPartition tp : tps) {
                OffsetAndTimestamp o = found.get(tp);
                if (o != null) {
                    c.seek(tp, o.offset());
                } else {
                    // 그 시각 뒤 레코드가 없는 파티션은 끝에서
                    c.seek(tp, ends.getOrDefault(tp, 0L));
                }
            }
        }
        long behind = 0;
        for (TopicPartition tp : tps) {
            behind += Math.max(0, ends.getOrDefault(tp, 0L) - c.position(tp));
        }
        log.info("live consumer assigned {} partitions of {}; replay={} records behind={}", tps.size(), props.topic(),
                props.replay(), behind);
        return ends;
    }

    private static boolean caughtUp(KafkaConsumer<byte[], byte[]> c, Map<TopicPartition, Long> endAtStart) {
        for (Map.Entry<TopicPartition, Long> e : endAtStart.entrySet()) {
            if (c.position(e.getKey()) < e.getValue()) {
                return false;
            }
        }
        return true;
    }

    private List<LogEvent> decode(ConsumerRecords<byte[], byte[]> records) {
        List<LogEvent> out = new ArrayList<>(records.count());
        for (ConsumerRecord<byte[], byte[]> r : records) {
            LogEvent e = decodeOrCount(r.value(), decoder, defects);
            if (e != null) {
                out.add(e);
            }
        }
        return out;
    }

    /** 봉투를 해석한다. 결함이면 세고 null. */
    static LogEvent decodeOrCount(byte[] value, RecordDecoder decoder, LongAdder defects) {
        return switch (decoder.decode(value)) {
            case RecordDecoder.Valid v -> v.event();
            case RecordDecoder.Defect d -> {
                defects.increment();
                yield null;
            }
        };
    }

    static Duration none() {
        return Duration.ZERO;
    }
}
