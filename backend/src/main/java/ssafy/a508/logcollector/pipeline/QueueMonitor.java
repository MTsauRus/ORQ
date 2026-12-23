package ssafy.a508.logcollector.pipeline;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.ToDoubleFunction;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.TimeGauge;

import ssafy.a508.logcollector.role.StoreRole;

/**
 * Kafka 완충 상태를 {@code monitor-interval}마다 표본으로 읽는다(BUF-302). 저장 워커 안에서 세지 않고 Kafka에 남은
 * 사실(파티션별 시작 · 끝 · commit 위치, ISR, 그룹 구성원, commit 위치에 있는 레코드의 시각)만 본다. 그래서 워커가
 * 멈췄거나 다른 프로세스로 나뉘어도 같은 값을 낸다. health · metrics는 마지막 표본을 읽기만 한다.
 *
 * <ul>
 *   <li>lag = 끝 − max(commit, 시작). 최장 미처리 시간 = 지금 − commit 위치 레코드의 Kafka 시각(프로듀서 시각).</li>
 *   <li>보존 만료 유실: commit &lt; 시작이면 [commit, 시작)은 저장되기 전에 지워졌다. 파티션별로 어디까지 셌는지
 *       기억해 같은 범위를 두 번 세지 않는다. 이후 워커는 시작 위치부터 이어 읽으므로(auto-offset-reset=earliest)
 *       여기서 세지 않으면 드러나지 않는다. 기억은 메모리에만 있어서, 워커가 그 파티션에서 다음 레코드를 저장해
 *       commit이 지나가기 전에 재시작하면 같은 범위를 다시 센다(유실이 해소되지 않았다는 뜻이라 그대로 둔다).</li>
 *   <li>격리(BUF-303, 켜져 있을 때만): 격리 토픽의 시작 · 끝과 재투입 그룹의 commit 위치로 남은 건수 · 미해결 건수.
 *       격리 토픽을 읽지 못해도 원 토픽 표본은 그대로 낸다.</li>
 * </ul>
 *
 * Kafka 클라이언트는 표본 스레드 하나만 쓴다(KafkaConsumer는 스레드 안전하지 않다).
 */
@Component
@StoreRole
public class QueueMonitor implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(QueueMonitor.class);
    private static final long CALL_TIMEOUT_MS = 5_000;
    private static final Duration PROBE_TIMEOUT = Duration.ofSeconds(2);

    private final PipelineProperties props;
    private final String groupId;
    private final Clock clock;
    private final Map<String, Object> adminConfig;
    private final Map<String, Object> probeConfig;
    /** 파티션별 "이 offset 전까지는 보존 만료 유실로 이미 셌다"(exclusive). 표본 스레드만 쓴다. */
    private final Map<Integer, Long> lostCountedUntil = new HashMap<>();
    private final AtomicLong retentionLost = new AtomicLong();
    private volatile QueueSnapshot latest;
    private volatile boolean running;
    private ScheduledExecutorService executor;
    private Admin admin;
    private KafkaConsumer<byte[], byte[]> probe;

    QueueMonitor(PipelineProperties props, KafkaProperties kafka, Clock clock, MeterRegistry meters) {
        this.props = props;
        this.groupId = kafka.getConsumer().getGroupId();
        this.clock = clock;
        this.adminConfig = new HashMap<>(kafka.buildAdminProperties());
        adminConfig.put(AdminClientConfig.CLIENT_ID_CONFIG, "oht-queue-monitor");
        adminConfig.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 3_000);
        adminConfig.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, (int) CALL_TIMEOUT_MS);
        this.probeConfig = probeConfig(kafka);
        this.latest = QueueSnapshot.notSampled(props.topic(), groupId);
        registerMeters(meters);
    }

    /** 그룹에 들어가지 않는(assign만 하는) 읽기 전용 컨슈머. commit하지 않으므로 저장 워커의 진행 위치를 건드리지 않는다. */
    private static Map<String, Object> probeConfig(KafkaProperties kafka) {
        Map<String, Object> c = new HashMap<>(kafka.buildConsumerProperties());
        c.remove(ConsumerConfig.GROUP_ID_CONFIG);
        c.remove(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG);
        c.put(ConsumerConfig.CLIENT_ID_CONFIG, "oht-queue-monitor-probe");
        c.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        c.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        c.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        c.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        // 파티션마다 첫 레코드 하나만 필요하다. 한도보다 큰 묶음도 하나는 받아 온다.
        c.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, 64 * 1024);
        c.put(ConsumerConfig.FETCH_MAX_BYTES_CONFIG, 1024 * 1024);
        return c;
    }

    private void registerMeters(MeterRegistry meters) {
        gauge(meters, "oht.queue.lag", "records not yet stored (committed), all partitions", s -> s.lag());
        gauge(meters, "oht.queue.lag.max", "largest per-partition lag", s -> s.maxPartitionLag());
        gauge(meters, "oht.queue.partitions.under.min.isr", "partitions that reject writes (ISR < min ISR)",
                s -> s.underMinIsrPartitions());
        gauge(meters, "oht.queue.partitions.under.replicated", "partitions with ISR < replicas",
                s -> s.underReplicatedPartitions());
        gauge(meters, "oht.queue.partitions.offline", "partitions without a leader", s -> s.offlinePartitions());
        gauge(meters, "oht.queue.consumers", "members of the store consumer group", s -> s.consumers().size());
        TimeGauge.builder("oht.queue.oldest.unprocessed", this, TimeUnit.SECONDS,
                        m -> !m.latest.valid() ? Double.NaN
                                : m.latest.oldestUnprocessedSeconds() == null ? 0 : m.latest.oldestUnprocessedSeconds())
                .description("age of the oldest record not yet stored").register(meters);
        FunctionCounter.builder("oht.queue.retention.lost", retentionLost, AtomicLong::doubleValue)
                .description("records deleted by retention before they were stored").register(meters);
        if (props.quarantine().enabled()) {
            gauge(meters, "oht.queue.quarantine.unresolved", "quarantined records not yet replayed (upper bound)",
                    s -> s.quarantine() == null || s.quarantine().error() != null ? Double.NaN
                            : s.quarantine().unresolved());
        }
    }

    private void gauge(MeterRegistry meters, String name, String description, ToDoubleFunction<QueueSnapshot> value) {
        Gauge.builder(name, this, m -> m.latest.valid() ? value.applyAsDouble(m.latest) : Double.NaN)
                .description(description).register(meters);
    }

    public QueueSnapshot snapshot() {
        return latest;
    }

    public boolean enabled() {
        return !props.monitorInterval().isZero();
    }

    /** 지금 표본을 하나 더 읽고 기다린다(테스트 · 측정용). 표본 스레드에서 실행한다. */
    public QueueSnapshot refresh() throws Exception {
        if (executor == null) {
            throw new IllegalStateException("queue monitor is not running (oht.pipeline.monitor-interval=0?)");
        }
        executor.submit(this::sampleQuietly).get(30, TimeUnit.SECONDS);
        return latest;
    }

    @Override
    public void start() {
        running = true;
        if (!enabled()) {
            log.info("queue monitor disabled (oht.pipeline.monitor-interval=0)");
            return;
        }
        admin = Admin.create(adminConfig);
        probe = new KafkaConsumer<>(probeConfig);
        executor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "oht-queue-monitor");
            t.setDaemon(true);
            return t;
        });
        executor.scheduleWithFixedDelay(this::sampleQuietly, 0, props.monitorInterval().toMillis(),
                TimeUnit.MILLISECONDS);
    }

    @Override
    public void stop() {
        running = false;
        if (executor == null) {
            return;
        }
        probe.wakeup();
        executor.shutdownNow();
        try {
            if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
                log.warn("queue monitor did not stop within 10s");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        probe.close();
        admin.close(Duration.ofSeconds(2));
        executor = null;
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    private void sampleQuietly() {
        try {
            QueueSnapshot s = sample();
            if (latest.error() != null) {
                log.info("queue monitor recovered");
            }
            latest = s;
        } catch (WakeupException e) {
            // 종료 중
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            String reason = describe(e);
            if (latest.error() == null) {
                log.warn("queue monitor sample failed: {}", reason);
            }
            latest = latest.withError(reason);
        }
    }

    QueueSnapshot sample() throws Exception {
        String topic = props.topic();
        TopicDescription description = get(admin.describeTopics(List.of(topic)).allTopicNames()).get(topic);
        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topic);
        Config config = get(admin.describeConfigs(List.of(resource)).all()).get(resource);
        int minIsr = (int) number(config, TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, 1);
        long retentionMs = number(config, TopicConfig.RETENTION_MS_CONFIG, -1);
        long retentionBytes = number(config, TopicConfig.RETENTION_BYTES_CONFIG, -1);

        List<TopicPartition> tps = description.partitions().stream()
                .map(p -> new TopicPartition(topic, p.partition())).toList();
        Map<TopicPartition, Long> starts = offsets(tps, OffsetSpec.earliest());
        Map<TopicPartition, Long> ends = offsets(tps, OffsetSpec.latest());
        Map<TopicPartition, OffsetAndMetadata> committed = committedOffsets(groupId);
        List<QueueSnapshot.Member> members = members(topic);

        Map<TopicPartition, Long> unprocessedFrom = new HashMap<>();
        for (TopicPartition tp : tps) {
            long start = starts.get(tp);
            long end = ends.get(tp);
            OffsetAndMetadata c = committed.get(tp);
            if (c != null) {
                countRetentionLoss(tp, c.offset(), start, end);
            }
            long from = c == null ? start : Math.max(c.offset(), start);
            if (end > from) {
                unprocessedFrom.put(tp, from);
            }
        }
        Map<TopicPartition, Long> firstTimestamps = firstTimestamps(unprocessedFrom);
        long nowMs = clock.instant().toEpochMilli();

        List<QueueSnapshot.PartitionState> states = new ArrayList<>(tps.size());
        long lag = 0;
        long maxLag = 0;
        Double oldest = null;
        int unknown = 0;
        int replication = 0;
        int underReplicated = 0;
        int underMinIsr = 0;
        int offline = 0;
        for (TopicPartitionInfo p : description.partitions()) {
            TopicPartition tp = new TopicPartition(topic, p.partition());
            long start = starts.get(tp);
            long end = ends.get(tp);
            OffsetAndMetadata c = committed.get(tp);
            long partitionLag = unprocessedFrom.containsKey(tp) ? end - unprocessedFrom.get(tp) : 0;
            Double age = null;
            if (partitionLag > 0) {
                Long ts = firstTimestamps.get(tp);
                if (ts == null) {
                    unknown++;
                } else {
                    age = Math.max(0, nowMs - ts) / 1000.0;
                    oldest = oldest == null ? age : Math.max(oldest, age);
                }
            }
            lag += partitionLag;
            maxLag = Math.max(maxLag, partitionLag);
            replication = Math.max(replication, p.replicas().size());
            underReplicated += p.isr().size() < p.replicas().size() ? 1 : 0;
            // 브로커는 min ISR을 복제 수로 낮춰 적용한다(복제 1 · min ISR 2여도 쓰기를 받는다). 같은 규칙으로 센다.
            underMinIsr += p.isr().size() < Math.min(minIsr, p.replicas().size()) ? 1 : 0;
            offline += isOffline(p.leader()) ? 1 : 0;
            states.add(new QueueSnapshot.PartitionState(p.partition(), start, end, c == null ? null : c.offset(),
                    partitionLag, p.replicas().size(), p.isr().size(), age));
        }
        QueueSnapshot.QuarantineState quarantine = props.quarantine().enabled() ? sampleQuarantine() : null;
        return new QueueSnapshot(Instant.ofEpochMilli(nowMs), null, topic, groupId, tps.size(), replication, minIsr,
                retentionMs, retentionBytes, lag, maxLag, oldest, unknown, underReplicated, underMinIsr, offline,
                retentionLost.get(), members, states, quarantine);
    }

    /**
     * 격리 토픽 표본. 미해결 = 끝 − max(재투입 commit, 시작). 격리 토픽이 없거나(삭제됨) 읽지 못하면 error만 채운다 —
     * 원 토픽 표본까지 실패로 만들지 않는다.
     */
    private QueueSnapshot.QuarantineState sampleQuarantine() {
        PipelineProperties.Quarantine q = props.quarantine();
        String replayGroup = q.replay().group();
        try {
            TopicDescription d = get(admin.describeTopics(List.of(q.topic())).allTopicNames()).get(q.topic());
            List<TopicPartition> tps = d.partitions().stream()
                    .map(p -> new TopicPartition(q.topic(), p.partition())).toList();
            Map<TopicPartition, Long> starts = offsets(tps, OffsetSpec.earliest());
            Map<TopicPartition, Long> ends = offsets(tps, OffsetSpec.latest());
            Map<TopicPartition, OffsetAndMetadata> replayedUntil = committedOffsets(replayGroup);
            long records = 0;
            long replayed = 0;
            long unresolved = 0;
            for (TopicPartition tp : tps) {
                long start = starts.get(tp);
                long end = ends.get(tp);
                OffsetAndMetadata c = replayedUntil.get(tp);
                long done = c == null ? start : Math.min(Math.max(c.offset(), start), end);
                records += end - start;
                replayed += done - start;
                unresolved += end - done;
            }
            return new QueueSnapshot.QuarantineState(q.topic(), replayGroup, records, replayed, unresolved, null);
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return new QueueSnapshot.QuarantineState(q.topic(), replayGroup, 0, 0, 0, describe(e));
        }
    }

    private void countRetentionLoss(TopicPartition tp, long commit, long start, long end) {
        Long counted = lostCountedUntil.get(tp.partition());
        if (counted != null && end < counted) {
            // 토픽을 지우고 다시 만들어 offset이 처음부터 다시 시작했다.
            lostCountedUntil.remove(tp.partition());
            counted = null;
        }
        long from = counted == null ? commit : Math.max(commit, counted);
        if (start > from) {
            long n = start - from;
            retentionLost.addAndGet(n);
            lostCountedUntil.put(tp.partition(), start);
            log.error("retention deleted {} record(s) of {} at offsets [{}, {}) before they were stored",
                    n, tp, from, start);
        }
    }

    /** 파티션별로 주어진 offset부터 첫 레코드 하나의 Kafka 시각(ms). 시간 안에 못 읽은 파티션은 빠진다. */
    private Map<TopicPartition, Long> firstTimestamps(Map<TopicPartition, Long> from) {
        if (from.isEmpty()) {
            return Map.of();
        }
        Map<TopicPartition, Long> ts = new HashMap<>();
        probe.assign(from.keySet());
        from.forEach(probe::seek);
        long deadline = System.nanoTime() + PROBE_TIMEOUT.toNanos();
        try {
            while (ts.size() < from.size() && System.nanoTime() < deadline) {
                ConsumerRecords<byte[], byte[]> records = probe.poll(Duration.ofMillis(100));
                for (TopicPartition tp : records.partitions()) {
                    if (ts.putIfAbsent(tp, records.records(tp).getFirst().timestamp()) == null) {
                        probe.pause(List.of(tp));
                    }
                }
            }
        } finally {
            probe.assign(List.of());
        }
        return ts;
    }

    private Map<TopicPartition, Long> offsets(List<TopicPartition> tps, OffsetSpec spec) throws Exception {
        Map<TopicPartition, OffsetSpec> request = new HashMap<>();
        tps.forEach(tp -> request.put(tp, spec));
        Map<TopicPartition, Long> out = new HashMap<>();
        get(admin.listOffsets(request).all()).forEach((tp, info) -> out.put(tp, info.offset()));
        return out;
    }

    private Map<TopicPartition, OffsetAndMetadata> committedOffsets(String group) throws Exception {
        try {
            Map<TopicPartition, OffsetAndMetadata> m =
                    get(admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata());
            Map<TopicPartition, OffsetAndMetadata> out = new HashMap<>();
            m.forEach((tp, c) -> {
                if (c != null) {
                    out.put(tp, c);
                }
            });
            return out;
        } catch (ExecutionException e) {
            if (e.getCause() instanceof GroupIdNotFoundException) {
                return Map.of();
            }
            throw e;
        }
    }

    private List<QueueSnapshot.Member> members(String topic) throws Exception {
        ConsumerGroupDescription group;
        try {
            group = get(admin.describeConsumerGroups(List.of(groupId)).all()).get(groupId);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof GroupIdNotFoundException) {
                return List.of();
            }
            throw e;
        }
        return group.members().stream()
                .map(m -> new QueueSnapshot.Member(m.clientId(), m.host(), m.assignment().topicPartitions().stream()
                        .filter(tp -> tp.topic().equals(topic)).map(TopicPartition::partition).sorted().toList()))
                .sorted(Comparator.comparing(QueueSnapshot.Member::clientId))
                .toList();
    }

    private static <T> T get(KafkaFuture<T> future) throws Exception {
        return future.get(CALL_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }

    private static long number(Config config, String name, long fallback) {
        ConfigEntry e = config.get(name);
        if (e == null || e.value() == null) {
            return fallback;
        }
        return Long.parseLong(e.value());
    }

    private static boolean isOffline(Node leader) {
        return leader == null || leader.isEmpty();
    }

    /** 예외 메시지 대신 종류만 남긴다(health · 로그로 나간다). */
    static String describe(Throwable t) {
        if (t instanceof ExecutionException && t.getCause() != null) {
            t = t.getCause();
        }
        if (t instanceof TimeoutException) {
            return "TimeoutException(" + CALL_TIMEOUT_MS + "ms)";
        }
        StringBuilder sb = new StringBuilder();
        for (int depth = 0; t != null && depth < 3; depth++, t = t.getCause()) {
            if (!sb.isEmpty()) {
                sb.append(" <- ");
            }
            sb.append(t.getClass().getSimpleName());
        }
        return sb.toString();
    }
}
