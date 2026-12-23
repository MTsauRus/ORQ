package ssafy.a508.logcollector.pipeline;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;

/**
 * 격리 토픽의 레코드를 원 토픽으로 다시 보낸다(BUF-303 재투입). 같은 backend jar를 프로필 {@value #PROFILE}로 한 번
 * 실행하면 이 일만 하고 끝난다(웹 서버 · 저장 워커 · 상태 수집기를 켜지 않는다).
 *
 * <ol>
 *   <li>시작할 때 격리 토픽의 끝 위치를 찍어 둔다. 그 뒤에 새로 격리되는 것은 이번 실행에서 다루지 않는다.</li>
 *   <li>재투입 그룹({@code replay.group})의 commit 위치부터 읽는다. commit 위치 앞 = 이미 재투입함(C-QUAR-6의 REPROCESSED).</li>
 *   <li>같은 출처(원 토픽 · 파티션 · offset)는 한 번만 보낸다. 격리 쓰기 재시도로 생긴 중복을 거른다.</li>
 *   <li>원 토픽에 원래 key · value 그대로 보낸다(key가 같으니 원래 파티션으로 간다). {@code oht.q.replays}를 1 올린다.</li>
 *   <li>보낸 것의 ACK를 모두 받은 뒤에 재투입 그룹에 commit한다. 중간에 죽으면 다음 실행이 다시 보낸다(원 토픽 중복 →
 *       저장에서 접힘).</li>
 * </ol>
 *
 * 다시 보낸 레코드가 여전히 결함이면 저장 워커가 다시 격리한다(재투입 횟수가 늘어난 채로). 저장 워커를 고친 뒤 실행해야 한다.
 * 출력은 건수뿐이다(원문 내용 없음). 동시에 두 개를 실행하지 않는다.
 */
public class QuarantineReplayer {

    public static final String PROFILE = "quarantine-replay";
    private static final Logger log = LoggerFactory.getLogger(QuarantineReplayer.class);
    private static final Duration CALL_TIMEOUT = Duration.ofSeconds(30);
    private static final Duration POLL = Duration.ofMillis(500);
    /** 읽을 것이 남았는데 이만큼 연속으로 빈 poll이면 멈춘다(보존 만료로 지워지는 중 등). */
    private static final int MAX_EMPTY_POLLS = 60;

    private final PipelineProperties props;
    private final Map<String, Object> consumerConfig;
    private final Map<String, Object> producerConfig;

    public QuarantineReplayer(PipelineProperties props, KafkaProperties kafka) {
        this.props = props;
        Map<String, Object> c = new HashMap<>(kafka.buildConsumerProperties());
        c.remove(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG);
        c.put(ConsumerConfig.GROUP_ID_CONFIG, props.quarantine().replay().group());
        c.put(ConsumerConfig.CLIENT_ID_CONFIG, "oht-quarantine-replay");
        c.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        c.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        c.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        c.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        c.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, props.quarantineMaxMessageBytes());
        this.consumerConfig = c;
        Map<String, Object> p = new HashMap<>(kafka.buildProducerProperties());
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        p.put(ProducerConfig.CLIENT_ID_CONFIG, "oht-quarantine-replay");
        p.put(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, props.quarantineMaxMessageBytes());
        this.producerConfig = p;
    }

    /**
     * @param dryRun true면 세기만 하고 보내지도 commit하지도 않는다
     */
    public Result replay(boolean dryRun) throws Exception {
        String quarantineTopic = props.quarantine().topic();
        Counts counts = new Counts();
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(consumerConfig);
             KafkaProducer<byte[], byte[]> producer = dryRun ? null : new KafkaProducer<>(producerConfig)) {
            List<PartitionInfo> infos = consumer.partitionsFor(quarantineTopic, CALL_TIMEOUT);
            if (infos == null || infos.isEmpty()) {
                throw new IllegalStateException("quarantine topic " + quarantineTopic + " not found");
            }
            List<TopicPartition> tps = infos.stream().map(i -> new TopicPartition(quarantineTopic, i.partition()))
                    .sorted(Comparator.comparingInt(TopicPartition::partition)).toList();
            consumer.assign(tps);
            Map<TopicPartition, Long> ends = consumer.endOffsets(tps, CALL_TIMEOUT);
            Map<TopicPartition, Long> starts = consumer.beginningOffsets(tps, CALL_TIMEOUT);
            Map<TopicPartition, OffsetAndMetadata> committed = consumer.committed(new HashSet<>(tps), CALL_TIMEOUT);
            Map<TopicPartition, Long> next = new HashMap<>();
            for (TopicPartition tp : tps) {
                OffsetAndMetadata c = committed.get(tp);
                long start = starts.get(tp);
                if (c != null && c.offset() < start) {
                    // 재투입하기 전에 격리 보존이 지나 지워졌다 = 유실. 따로 센다.
                    counts.expiredBeforeReplay += start - c.offset();
                }
                long from = c == null ? start : Math.max(c.offset(), start);
                consumer.seek(tp, from);
                if (from >= ends.get(tp)) {
                    consumer.pause(List.of(tp));
                }
                next.put(tp, from);
                counts.from.put(tp.partition(), from);
                counts.to.put(tp.partition(), ends.get(tp));
            }

            Set<String> seen = new HashSet<>();
            int emptyPolls = 0;
            while (tps.stream().anyMatch(tp -> next.get(tp) < ends.get(tp))) {
                ConsumerRecords<byte[], byte[]> polled = consumer.poll(POLL);
                if (polled.isEmpty()) {
                    if (++emptyPolls > MAX_EMPTY_POLLS) {
                        throw new IllegalStateException("quarantine replay stalled before reaching the end offsets");
                    }
                    continue;
                }
                emptyPolls = 0;
                List<Future<RecordMetadata>> acks = new ArrayList<>();
                Map<TopicPartition, OffsetAndMetadata> commit = new HashMap<>();
                for (TopicPartition tp : polled.partitions()) {
                    long end = ends.get(tp);
                    for (ConsumerRecord<byte[], byte[]> r : polled.records(tp)) {
                        if (r.offset() >= end) {
                            break;
                        }
                        ProducerRecord<byte[], byte[]> out = handle(r, counts, seen);
                        if (out != null && producer != null) {
                            acks.add(producer.send(out));
                        }
                    }
                    long position = Math.min(consumer.position(tp, CALL_TIMEOUT), end);
                    next.put(tp, position);
                    commit.put(tp, new OffsetAndMetadata(position));
                    if (position >= end) {
                        consumer.pause(List.of(tp));
                    }
                }
                if (producer != null) {
                    for (Future<RecordMetadata> ack : acks) {
                        ack.get(CALL_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                    }
                    consumer.commitSync(commit, CALL_TIMEOUT);
                }
            }
        }
        Result result = counts.result(dryRun);
        log.info("quarantine replay {}: {}", dryRun ? "dry-run" : "done", result);
        return result;
    }

    /** @return 원 토픽으로 보낼 레코드. 보내지 않을 것(중복 · 출처 없음)은 null */
    private ProducerRecord<byte[], byte[]> handle(ConsumerRecord<byte[], byte[]> r, Counts counts, Set<String> seen) {
        Headers h = r.headers();
        counts.read++;
        String reason = QuarantineHeaders.text(h, QuarantineHeaders.REASON);
        counts.byReason.merge(reason == null ? "UNKNOWN" : reason, 1L, Long::sum);
        long replays = QuarantineHeaders.number(h, QuarantineHeaders.REPLAYS, 0);
        counts.byReplays.merge(replays, 1L, Long::sum);

        String sourceTopic = QuarantineHeaders.text(h, QuarantineHeaders.SOURCE_TOPIC);
        long sourcePartition = QuarantineHeaders.number(h, QuarantineHeaders.SOURCE_PARTITION, -1);
        long sourceOffset = QuarantineHeaders.number(h, QuarantineHeaders.SOURCE_OFFSET, -1);
        if (sourceTopic == null || sourcePartition < 0 || sourceOffset < 0) {
            counts.skippedNoSource++;
            return null;
        }
        // 헤더만 보고 아무 토픽에나 쓰지 않는다. 원 토픽 하나로만 되돌린다.
        if (!sourceTopic.equals(props.topic())) {
            counts.skippedForeignTopic++;
            return null;
        }
        if (!seen.add(sourceTopic + "-" + sourcePartition + "@" + sourceOffset)) {
            counts.duplicates++;
            return null;
        }
        counts.replayed++;
        RecordHeaders out = new RecordHeaders();
        for (Header header : h) {
            if (!QuarantineHeaders.SET_ON_QUARANTINE.contains(header.key())
                    && !header.key().equals(QuarantineHeaders.REPLAYED_FROM)) {
                out.add(header);
            }
        }
        QuarantineHeaders.put(out, QuarantineHeaders.REPLAYS, replays + 1);
        QuarantineHeaders.put(out, QuarantineHeaders.REPLAYED_FROM, r.topic() + "-" + r.partition() + "@" + r.offset());
        return new ProducerRecord<>(sourceTopic, null, null, r.key(), r.value(), out);
    }

    /**
     * 재투입 결과(건수만).
     *
     * @param read                 읽은 격리 레코드 수
     * @param replayed             원 토픽으로 보낸 수(dry-run이면 보낼 수)
     * @param duplicates           같은 출처가 이미 나와 건너뛴 수(격리 쓰기 재시도로 생긴 중복)
     * @param skippedNoSource      출처 헤더가 없어 건너뛴 수(우리가 만든 격리 레코드가 아님)
     * @param skippedForeignTopic  출처가 원 토픽이 아니어서 건너뛴 수
     * @param expiredBeforeReplay  재투입하기 전에 격리 보존이 지나 지워진 수(= 유실)
     * @param byReason             사유별 읽은 수
     * @param byReplays            재투입 횟수별 읽은 수
     * @param fromOffsets          파티션별 시작 위치
     * @param toOffsets            파티션별 끝 위치(시작할 때 찍어 둔 값)
     */
    public record Result(boolean dryRun, long read, long replayed, long duplicates, long skippedNoSource,
                         long skippedForeignTopic, long expiredBeforeReplay, Map<String, Long> byReason,
                         Map<Long, Long> byReplays, Map<Integer, Long> fromOffsets, Map<Integer, Long> toOffsets) {
    }

    private static final class Counts {
        long read;
        long replayed;
        long duplicates;
        long skippedNoSource;
        long skippedForeignTopic;
        long expiredBeforeReplay;
        final Map<String, Long> byReason = new TreeMap<>();
        final Map<Long, Long> byReplays = new TreeMap<>();
        final Map<Integer, Long> from = new TreeMap<>();
        final Map<Integer, Long> to = new TreeMap<>();

        Result result(boolean dryRun) {
            return new Result(dryRun, read, replayed, duplicates, skippedNoSource, skippedForeignTopic,
                    expiredBeforeReplay, byReason, byReplays, from, to);
        }
    }
}
