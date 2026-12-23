package ssafy.a508.logcollector.pipeline;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

/** JVM 안 Kafka 시험의 공용 도우미(BUF-303). 읽기 전용 · commit하지 않는다(Joiner 제외 — 그것도 commit하지 않는다). */
final class KafkaTestSupport {

    private KafkaTestSupport() {
    }

    private static Admin admin(String bootstrap) {
        return Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap));
    }

    /** 그룹이 commit한 위치(파티션 → offset). commit 없는 파티션은 빠진다. */
    static Map<Integer, Long> committed(String bootstrap, String group, String topic) {
        try (Admin admin = admin(bootstrap)) {
            Map<Integer, Long> out = new TreeMap<>();
            admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get().forEach((tp, c) -> {
                if (c != null && tp.topic().equals(topic)) {
                    out.put(tp.partition(), c.offset());
                }
            });
            return out;
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    /** 파티션 → 끝 위치(다음에 기록될 offset). */
    static Map<Integer, Long> ends(String bootstrap, String topic) {
        try (Admin admin = admin(bootstrap)) {
            int partitions = admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic).partitions().size();
            Map<TopicPartition, OffsetSpec> request = new HashMap<>();
            for (int p = 0; p < partitions; p++) {
                request.put(new TopicPartition(topic, p), OffsetSpec.latest());
            }
            Map<Integer, Long> out = new TreeMap<>();
            admin.listOffsets(request).all().get().forEach((tp, info) -> out.put(tp.partition(), info.offset()));
            return out;
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    /** 끝 위치가 0이 아닌 파티션의 commit이 모두 끝 위치와 같다. */
    static boolean committedToEnd(String bootstrap, String group, String topic) {
        Map<Integer, Long> ends = ends(bootstrap, topic);
        Map<Integer, Long> committed = committed(bootstrap, group, topic);
        return ends.entrySet().stream().allMatch(e -> e.getValue() == 0
                || e.getValue().equals(committed.get(e.getKey())));
    }

    /** 토픽 전체를 처음부터 끝까지 읽는다(그룹 없이 assign). */
    static List<ConsumerRecord<byte[], byte[]>> readAll(String bootstrap, String topic) {
        Map<Integer, Long> ends = ends(bootstrap, topic);
        try (KafkaConsumer<byte[], byte[]> c = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false))) {
            List<TopicPartition> tps = ends.keySet().stream().map(p -> new TopicPartition(topic, p)).toList();
            c.assign(tps);
            c.seekToBeginning(tps);
            List<ConsumerRecord<byte[], byte[]>> out = new ArrayList<>();
            long total = ends.values().stream().mapToLong(Long::longValue).sum();
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (out.size() < total && System.nanoTime() < deadline) {
                c.poll(Duration.ofMillis(200)).forEach(out::add);
            }
            out.sort((a, b) -> a.partition() != b.partition() ? Integer.compare(a.partition(), b.partition())
                    : Long.compare(a.offset(), b.offset()));
            return out;
        }
    }

    /**
     * 같은 그룹에 잠깐 들어왔다 나가는 일꾼(규모 조정 · 다른 인스턴스 재시작 흉내). 파티션을 받아 가고 레코드를 읽지만
     * 처리 · commit하지 않는다. close하면 그룹을 떠나 파티션을 돌려준다.
     */
    static final class Joiner implements AutoCloseable {

        private final KafkaConsumer<byte[], byte[]> consumer;
        private final Thread thread;
        private final AtomicInteger assigned = new AtomicInteger();
        private volatile boolean running = true;

        Joiner(String bootstrap, String group, String topic) {
            this.consumer = new KafkaConsumer<>(Map.of(
                    ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                    ConsumerConfig.GROUP_ID_CONFIG, group,
                    ConsumerConfig.CLIENT_ID_CONFIG, "test-joiner",
                    ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
                    ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
                    ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false));
            this.thread = new Thread(() -> {
                consumer.subscribe(List.of(topic), new ConsumerRebalanceListener() {
                    @Override
                    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                        assigned.addAndGet(-partitions.size());
                    }

                    @Override
                    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                        assigned.addAndGet(partitions.size());
                    }
                });
                try {
                    while (running) {
                        consumer.poll(Duration.ofMillis(100));
                    }
                } catch (WakeupException e) {
                    // close
                } finally {
                    consumer.close();
                }
            }, "test-joiner");
            thread.start();
        }

        int assigned() {
            return assigned.get();
        }

        @Override
        public void close() throws InterruptedException {
            running = false;
            consumer.wakeup();
            thread.join(30_000);
        }
    }
}
