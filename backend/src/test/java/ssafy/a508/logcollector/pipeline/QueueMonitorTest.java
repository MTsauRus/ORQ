package ssafy.a508.logcollector.pipeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static ssafy.a508.logcollector.pipeline.PipelineCommitTest.await;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.Status;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import ssafy.a508.logcollector.store.LogWriter;
import ssafy.a508.logcollector.store.StoreException;
import tools.jackson.databind.ObjectMapper;

/**
 * JVM 안 Kafka(KRaft)로 큐 상태 수집기를 확인한다. 토픽은 서버가 설정값으로 만든다. 레코드는 합성.
 * 표본은 자동 주기(1시간)를 기다리지 않고 {@link QueueMonitor#refresh()}로 바로 읽는다.
 */
class QueueMonitorTest {

    static final String TOPIC = "oht.logs.v1";
    static final String GROUP = "oht-store-v1";

    @Nested
    @SpringBootTest(properties = {
            "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
            "oht.pipeline.partitions=4",
            "oht.pipeline.concurrency=2",
            "oht.pipeline.retry-interval=200ms",
            "oht.pipeline.monitor-interval=1h"})
    @EmbeddedKafka
    @DirtiesContext
    @DisplayName("적체 · 분담")
    class Backlog {

        @MockitoBean
        LogWriter writer;
        @Autowired
        KafkaTemplate<String, String> kafka;
        @Autowired
        ObjectMapper mapper;
        @Autowired
        QueueMonitor monitor;
        @Autowired
        QueueHealthIndicator health;
        @Autowired
        PipelineStatus status;

        @Test
        @DisplayName("저장이 막힌 동안 lag와 최장 미처리 시간이 보이고, 워커 2명이 파티션 4개를 2개씩 나눠 맡는다. 풀리면 0으로 돌아온다")
        void 적체와_복구() throws Exception {
            AtomicBoolean storeDown = new AtomicBoolean(true);
            doAnswer(inv -> {
                if (storeDown.get()) {
                    throw new StoreException("insert failed: simulated");
                }
                return null;
            }).when(writer).insertBatch(anyList(), anyString());

            await(() -> members(refresh()) == 2 && refresh().consumers().stream()
                    .allMatch(m -> m.partitions().size() == 2), "2 consumers x 2 partitions");
            QueueSnapshot assigned = refresh();
            assertThat(assigned.partitions()).isEqualTo(4);
            assertThat(assigned.consumers()).flatExtracting(QueueSnapshot.Member::partitions)
                    .containsExactlyInAnyOrder(0, 1, 2, 3);

            for (int device = 1; device <= 20; device++) {
                String id = "TEST-%04d".formatted(device);
                kafka.send(TOPIC, id, mapper.writeValueAsString(LogBatchListenerTest.event(device)));
            }
            kafka.flush();
            Thread.sleep(1200);

            QueueSnapshot blocked = refresh();
            assertThat(blocked.lag()).isEqualTo(20);
            assertThat(blocked.partitionStates()).extracting(QueueSnapshot.PartitionState::committed).containsOnlyNulls();
            assertThat(blocked.partitionStates().stream().mapToLong(QueueSnapshot.PartitionState::end).sum())
                    .isEqualTo(20);
            assertThat(blocked.oldestUnprocessedSeconds()).isGreaterThanOrEqualTo(1.0);
            assertThat(blocked.oldestUnknownPartitions()).isZero();
            assertThat(blocked.retentionLostRecords()).isZero();
            assertThat(status.healthy()).isFalse();
            Health h = health.health(true);
            assertThat(h.getStatus()).isEqualTo(Status.UP);
            assertThat(h.getDetails()).containsEntry("lag", 20L).containsKey("retentionHeadroomSeconds");

            storeDown.set(false);
            await(() -> refresh().lag() == 0, "backlog drained");
            QueueSnapshot drained = refresh();
            assertThat(drained.oldestUnprocessedSeconds()).isNull();
            assertThat(drained.partitionStates()).allMatch(p -> p.committed() != null && p.committed() == p.end());
            assertThat(status.healthy()).isTrue();
        }

        QueueSnapshot refresh() {
            try {
                return monitor.refresh();
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }

        static int members(QueueSnapshot s) {
            return s.consumers().size();
        }
    }

    @Nested
    @SpringBootTest(properties = {
            "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
            "spring.kafka.listener.auto-startup=false",
            "oht.pipeline.partitions=2",
            "oht.pipeline.monitor-interval=1h"})
    @EmbeddedKafka
    @DirtiesContext
    @DisplayName("보존 만료 유실")
    class RetentionLoss {

        @Autowired
        KafkaTemplate<String, String> kafka;
        @Autowired
        EmbeddedKafkaBroker broker;
        @Autowired
        QueueMonitor monitor;
        @Autowired
        QueueHealthIndicator health;

        @Test
        @DisplayName("commit 위치보다 앞이 지워지면 지워진 미처리 범위를 한 번씩만 세고 health를 DOWN으로 둔다")
        void 지워진_미처리_범위() throws Exception {
            TopicPartition p0 = new TopicPartition(TOPIC, 0);
            for (int i = 0; i < 10; i++) {
                kafka.send(TOPIC, 0, "TEST-0001", "{\"synthetic\":" + i + "}");
            }
            kafka.flush();

            try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                    broker.getBrokersAsString()))) {
                // 저장 워커가 3까지 저장했다고 치고, 보존 만료가 7 전까지 지운 상황을 만든다(deleteRecords = 보존 삭제와 같은 효과).
                admin.alterConsumerGroupOffsets(GROUP, Map.of(p0, new OffsetAndMetadata(3))).all().get();
                admin.deleteRecords(Map.of(p0, RecordsToDelete.beforeOffset(7))).all().get();

                QueueSnapshot first = monitor.refresh();
                QueueSnapshot.PartitionState s0 = first.partitionStates().getFirst();
                assertThat(s0.start()).isEqualTo(7);
                assertThat(s0.committed()).isEqualTo(3);
                assertThat(s0.lag()).isEqualTo(3);
                assertThat(first.retentionLostRecords()).isEqualTo(4);
                assertThat(first.oldestUnprocessedSeconds()).isNotNull();
                assertThat(health.health(true).getStatus()).isEqualTo(Status.DOWN);

                // 같은 상태를 다시 읽어도 더 세지 않는다.
                assertThat(monitor.refresh().retentionLostRecords()).isEqualTo(4);

                admin.deleteRecords(Map.of(p0, RecordsToDelete.beforeOffset(9))).all().get();
                QueueSnapshot more = monitor.refresh();
                assertThat(more.retentionLostRecords()).isEqualTo(6);
                assertThat(more.lag()).isEqualTo(1);
            }
        }

        @Test
        @DisplayName("토픽에 실제로 적용된 설정(파티션 · 복제 · min ISR · 보존 1일)을 읽어 온다")
        void 실제_토픽_설정() throws Exception {
            QueueSnapshot s = monitor.refresh();
            assertThat(s.partitions()).isEqualTo(2);
            assertThat(s.replicationFactor()).isEqualTo(1);
            assertThat(s.minInsyncReplicas()).isEqualTo(1);
            // BUF-313 · 결정 0040: application.yaml 기본 보존 7일 → 1일
            assertThat(s.retentionMs()).isEqualTo(24 * 60 * 60 * 1000L);
            assertThat(s.retentionBytes()).isEqualTo(-1);
            assertThat(s.consumers()).isEqualTo(List.of());
        }
    }
}
