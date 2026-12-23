package ssafy.a508.logcollector.pipeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.verifyNoInteractions;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import ssafy.a508.logcollector.store.LogWriter;
import ssafy.a508.logcollector.store.StoreException;

import tools.jackson.databind.ObjectMapper;

/**
 * JVM 안 Kafka(KRaft)로 offset commit 시점을 확인한다. ClickHouse 대신 LogWriter를 바꿔 끼운다. 레코드는 합성.
 */
class PipelineCommitTest {

    static final String TOPIC = "oht.logs.v1";
    static final String GROUP = "oht-store-v1";

    @Nested
    @SpringBootTest(properties = {
            "spring.profiles.active=store",
            "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
            "oht.pipeline.retry-interval=200ms",
            "oht.pipeline.partitions=1"})
    @EmbeddedKafka(partitions = 1, topics = TOPIC)
    @DirtiesContext
    @DisplayName("저장 실패")
    class StoreFailure {

        @MockitoBean
        LogWriter writer;
        @Autowired
        KafkaTemplate<String, String> kafka;
        @Autowired
        ObjectMapper mapper;
        @Autowired
        EmbeddedKafkaBroker broker;
        @Autowired
        PipelineStatus status;

        static final int FAILURES = 14;

        @Test
        @DisplayName("저장이 실패하는 동안 offset을 commit하지 않고 같은 레코드를 다시 시도하며, 성공한 뒤에만 commit한다")
        void 성공_뒤에만_commit() throws Exception {
            AtomicInteger calls = new AtomicInteger();
            List<Long> storedOffsets = new CopyOnWriteArrayList<>();
            List<Long> failedOffsets = new CopyOnWriteArrayList<>();
            doAnswer(inv -> {
                List<LogEvent> events = inv.getArgument(0);
                // Spring Kafka 기본 처리기는 10회 시도 뒤 건너뛰고 commit한다. 그보다 많이 실패시켜 차이를 드러낸다.
                if (calls.incrementAndGet() <= FAILURES) {
                    events.forEach(e -> failedOffsets.add(e.offset()));
                    throw new StoreException("insert failed: simulated");
                }
                events.forEach(e -> storedOffsets.add(e.offset()));
                return null;
            }).when(writer).insertBatch(anyList(), anyString());

            for (long fileOffset = 0; fileOffset < 3; fileOffset++) {
                kafka.send(TOPIC, "TEST-0001", mapper.writeValueAsString(LogBatchListenerTest.event(fileOffset)));
            }
            kafka.flush();

            await(() -> calls.get() >= FAILURES - 1, "retries");
            // 실패가 이어지는 동안: 아무것도 저장되지 않았고 commit도 없다(건너뛰기 없음).
            assertThat(storedOffsets).isEmpty();
            assertThat(committed()).isNull();
            assertThat(status.healthy()).isFalse();

            await(() -> storedOffsets.size() >= 3 && committed() != null && committed().offset() == 3, "commit");
            assertThat(storedOffsets).containsExactlyInAnyOrder(0L, 1L, 2L);
            assertThat(failedOffsets).contains(0L);
            assertThat(status.healthy()).isTrue();
        }

        OffsetAndMetadata committed() {
            try (AdminClient admin = AdminClient.create(Map.of(
                    AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString()))) {
                return admin.listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata().get()
                        .get(new TopicPartition(TOPIC, 0));
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }
    }

    @Nested
    @SpringBootTest(properties = {
            "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
            "oht.pipeline.retry-interval=200ms",
            "oht.pipeline.partitions=1"})
    @EmbeddedKafka(partitions = 1, topics = TOPIC)
    @DirtiesContext
    @DisplayName("저장은 됐는데 결과를 못 받음")
    class ResultLost {

        @MockitoBean
        LogWriter writer;
        @Autowired
        KafkaTemplate<String, String> kafka;
        @Autowired
        ObjectMapper mapper;
        @Autowired
        EmbeddedKafkaBroker broker;

        @Test
        @DisplayName("INSERT가 실제로 됐어도 응답이 실패(시간 초과)면 다시 넣고 commit한다 — 물리 중복은 생기고 유실은 없다")
        void 다시_넣는다() throws Exception {
            AtomicInteger calls = new AtomicInteger();
            List<Long> inserted = new CopyOnWriteArrayList<>();
            doAnswer(inv -> {
                List<LogEvent> events = inv.getArgument(0);
                events.forEach(e -> inserted.add(e.offset()));
                if (calls.incrementAndGet() == 1) {
                    throw new StoreException("insert timed out after 30000 ms");
                }
                return null;
            }).when(writer).insertBatch(anyList(), anyString());

            for (long fileOffset = 0; fileOffset < 3; fileOffset++) {
                kafka.send(TOPIC, "TEST-0001", mapper.writeValueAsString(LogBatchListenerTest.event(fileOffset)));
            }
            kafka.flush();

            String bootstrap = broker.getBrokersAsString();
            await(() -> KafkaTestSupport.committed(bootstrap, GROUP, TOPIC).getOrDefault(0, 0L) == 3, "commit");
            assertThat(inserted).containsAll(List.of(0L, 1L, 2L));
            // 첫 묶음은 두 번 들어갔다(물리 중복). 저장 쪽 키(device_id, source, offset)로 조회에서는 1건이다.
            assertThat(inserted.size()).isGreaterThan(3);
        }
    }

    @Nested
    @SpringBootTest(properties = {
            "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
            "oht.pipeline.retry-interval=200ms",
            "oht.pipeline.partitions=4",
            "oht.pipeline.concurrency=1"})
    @EmbeddedKafka
    @DirtiesContext
    @DisplayName("재시도 중 재배정")
    class RebalanceDuringRetry {

        @MockitoBean
        LogWriter writer;
        @Autowired
        KafkaTemplate<String, String> kafka;
        @Autowired
        ObjectMapper mapper;
        @Autowired
        EmbeddedKafkaBroker broker;
        @Autowired
        KafkaListenerEndpointRegistry registry;

        void send(long from, int n) {
            for (long i = from; i < from + n; i++) {
                String device = "DEV-%02d".formatted(i % 10);
                kafka.send(TOPIC, device, mapper.writeValueAsString(LogBatchListenerTest.event(device, i)));
            }
            kafka.flush();
        }

        @Test
        @DisplayName("저장이 막혀 재시도하는 동안 같은 그룹에 일꾼이 들어왔다 나가도, 끝나고 보면 건너뛴 레코드가 없고 commit은 끝 위치다")
        void 건너뜀_없음() throws Exception {
            AtomicBoolean storeDown = new AtomicBoolean(true);
            AtomicInteger failures = new AtomicInteger();
            Set<Long> stored = ConcurrentHashMap.newKeySet();
            doAnswer(inv -> {
                List<LogEvent> events = inv.getArgument(0);
                if (storeDown.get()) {
                    failures.incrementAndGet();
                    throw new StoreException("insert failed: simulated");
                }
                events.forEach(e -> stored.add(e.offset()));
                return null;
            }).when(writer).insertBatch(anyList(), anyString());

            String bootstrap = broker.getBrokersAsString();
            MessageListenerContainer container = registry.getListenerContainer(LogBatchListener.LISTENER_ID);
            await(() -> assigned(container) == 4, "one worker owns 4 partitions");
            send(0, 40);
            await(() -> failures.get() >= 3, "worker retrying the first batch");

            try (KafkaTestSupport.Joiner joiner = new KafkaTestSupport.Joiner(bootstrap, GROUP, TOPIC)) {
                await(() -> joiner.assigned() > 0 && assigned(container) < 4, "rebalance: partitions split");
                // 재시도 중에 들어온 레코드. 재배정으로 새로 받은 파티션 것을 재시도 중 poll이 몰래 가져가 버리면 유실이다.
                send(40, 20);
                Thread.sleep(1_000);
            }
            await(() -> assigned(container) == 4, "rebalance: partitions back to the worker");
            send(60, 20);
            Thread.sleep(1_000);
            assertThat(stored).as("nothing stored while the store is down").isEmpty();
            assertThat(KafkaTestSupport.committed(bootstrap, GROUP, TOPIC)).as("no commit while failing").isEmpty();

            storeDown.set(false);
            await(() -> stored.size() == 80 && KafkaTestSupport.committedToEnd(bootstrap, GROUP, TOPIC),
                    "all stored and committed to the end");
            assertThat(stored).containsExactlyInAnyOrderElementsOf(LongStream.range(0, 80).boxed().toList());
            assertThat(KafkaTestSupport.committed(bootstrap, GROUP, TOPIC))
                    .isEqualTo(KafkaTestSupport.ends(bootstrap, TOPIC).entrySet().stream()
                            .filter(e -> e.getValue() > 0)
                            .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue)));
        }

        static int assigned(MessageListenerContainer container) {
            return container.getAssignedPartitions() == null ? 0 : container.getAssignedPartitions().size();
        }
    }

    @Nested
    @SpringBootTest(properties = {
            "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
            "oht.pipeline.retry-interval=200ms",
            "oht.pipeline.partitions=1",
            // 기본값에 기대지 않는다: 환경 변수 OHT_PIPELINE_QUARANTINE_ENABLED=true로 돌려도 이 경로를 검사한다.
            "oht.pipeline.quarantine.enabled=false"})
    @EmbeddedKafka(partitions = 1, topics = TOPIC)
    @DirtiesContext
    @DisplayName("해석할 수 없는 레코드(격리 꺼짐)")
    class Unrecoverable {

        @MockitoBean
        LogWriter writer;
        @Autowired
        KafkaTemplate<String, String> kafka;
        @Autowired
        KafkaListenerEndpointRegistry registry;
        @Autowired
        PipelineStatus status;

        @Test
        @DisplayName("건너뛰지 않는다: 저장 워커를 멈추고 commit하지 않으며 상태에 사유를 남긴다")
        void 멈춤() throws Exception {
            kafka.send(TOPIC, "TEST-0001", "not a schema v1 message");
            kafka.flush();

            await(() -> !registry.getListenerContainer(LogBatchListener.LISTENER_ID).isRunning(), "container stop");
            assertThat(status.healthy()).isFalse();
            assertThat(status.snapshot().get("stoppedReason")).asString().contains(TOPIC + "-0@0")
                    .contains("MALFORMED_JSON");
            verifyNoInteractions(writer);
        }
    }

    static void await(BooleanSupplier condition, String what) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting for " + what);
            }
            Thread.sleep(100);
        }
    }
}
