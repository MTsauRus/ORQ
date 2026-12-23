package ssafy.a508.logcollector.ingest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;
import static ssafy.a508.logcollector.ingest.KafkaAcceptanceTest.ingest;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.test.KafkaClusterTestKit;
import org.apache.kafka.common.test.TestKitNodes;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.context.WebApplicationContext;

import ssafy.a508.logcollector.pipeline.QueueMonitor;
import ssafy.a508.logcollector.pipeline.QueueSnapshot;

/**
 * BUF-302 "ISR 부족 시 200 금지"를 JVM 안 Kafka 브로커 3대 · 컨트롤러 1대로 확인한다. 입력은 합성.
 *
 * <p>컨트롤러를 브로커와 분리한다: @EmbeddedKafka(count = 3)는 노드마다 브로커+컨트롤러(combined)라 브로커 2대를 끄면
 * 투표 과반도 잃어 ISR 축소가 기록되지 않는다(노트북에서 5번 중 3번 실패). 분리하면 브로커를 꺼도 컨트롤러가
 * 제어 종료를 승인하고 ISR을 줄인다(운영 권장 구성과 같다, 아키텍처 §3.3).
 *
 * <p>브로커 3개를 띄우느라 무거워 기본 build에서 빼고 {@code ./gradlew kafkaClusterTest}로 돌린다.
 */
@Tag("kafka-cluster")
@SpringBootTest(properties = {
        "spring.kafka.listener.auto-startup=false",
        "spring.kafka.producer.properties.max.block.ms=2000",
        "spring.kafka.producer.properties.request.timeout.ms=1000",
        "spring.kafka.producer.properties.delivery.timeout.ms=3000",
        "oht.ingest.publish-timeout=10s",
        // 3브로커 시험 후보 구성. 토픽은 서버가 이 설정으로 만든다.
        "oht.pipeline.partitions=1",
        "oht.pipeline.replication-factor=3",
        "oht.pipeline.min-insync-replicas=2",
        "oht.pipeline.monitor-interval=1h"})
@DirtiesContext
@DisplayName("브로커 3 · 복제 3 · min ISR 2 (컨트롤러 분리)")
class KafkaClusterAcceptanceTest {

    static KafkaClusterTestKit cluster;

    @DynamicPropertySource
    static void kafka(DynamicPropertyRegistry registry) throws Exception {
        cluster = new KafkaClusterTestKit.Builder(new TestKitNodes.Builder()
                .setCombined(false)
                .setNumControllerNodes(1)
                .setNumBrokerNodes(3)
                .build()).build();
        cluster.format();
        cluster.startup();
        cluster.waitForReadyBrokers();
        registry.add("spring.kafka.bootstrap-servers", cluster::bootstrapServers);
    }

    @AfterAll
    static void stopCluster() throws Exception {
        if (cluster != null) {
            cluster.close();
        }
    }

    @Autowired
    WebApplicationContext context;
    @Autowired
    QueueMonitor monitor;

    @Test
    @DisplayName("브로커 1대 중단은 200, 2대 중단은 503이고 ISR 부족 확정 뒤에는 추가 기록이 없다")
    void 브로커_정지() throws Exception {
        QueueSnapshot all = monitor.refresh();
        assertThat(all.replicationFactor()).isEqualTo(3);
        assertThat(all.minInsyncReplicas()).isEqualTo(2);
        TopicPartition tp = new TopicPartition(all.topic(), 0);
        try (Admin bootstrap = admin(cluster.bootstrapServers())) {
            var leader = describe(bootstrap, tp.topic()).partitions().getFirst().leader();
            List<Integer> followers = cluster.brokers().keySet().stream()
                    .filter(id -> id != leader.id()).sorted().toList();

            // 리더를 살려 두고 팔로워만 중단한다. 장애 전에 생존 브로커 연결을 확보한다.
            try (Admin observer = admin(leader.host() + ":" + leader.port())) {
                assertThat(describe(observer, tp.topic()).partitions().getFirst().leader()).isEqualTo(leader);
                ingest(context, 0).andExpect(status().isOk()).andExpect(jsonPath("$.accepted").value(1));

                cluster.brokers().get(followers.getFirst()).shutdown();
                awaitIsr(observer, tp, leader.id(), 2);
                var one = describe(observer, tp.topic()).partitions().getFirst();
                assertThat(one.replicas()).hasSize(3);
                assertThat(one.isr()).hasSize(2);
                ingest(context, 100).andExpect(status().isOk());
                assertThat(endOffset(observer, tp)).as("정상 승인한 2건의 복제 확정 위치").isEqualTo(2);

                cluster.brokers().get(followers.getLast()).shutdown();
                // ISR 반영 전이어도 ACK를 못 받으면 성공 응답을 주면 안 된다.
                ingest(context, 200).andExpect(status().isServiceUnavailable())
                        .andExpect(jsonPath("$.error").value("KAFKA_UNAVAILABLE"));

                // ACK 실패만으로 미기록을 단정하지 않는다. ISR 부족 확정 후의 별도 요청을 검사한다.
                // 그룹 코디네이터까지 필요한 QueueMonitor 전체 표본은 장애 중 성공을 보장할 수 없다.
                awaitIsr(observer, tp, leader.id(), 1);
                long before = endOffset(observer, tp);
                assertThat(before).isGreaterThanOrEqualTo(2);
                ingest(context, 300).andExpect(status().isServiceUnavailable())
                        .andExpect(jsonPath("$.error").value("KAFKA_UNAVAILABLE"));
                assertThat(endOffset(observer, tp)).as("ISR 부족 확정 후 거절한 요청은 추가되지 않는다").isEqualTo(before);
            }
        }
    }

    private static Admin admin(String servers) {
        return Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, servers,
                AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 3_000,
                AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 5_000));
    }

    private static TopicDescription describe(Admin admin, String topic) throws Exception {
        return admin.describeTopics(List.of(topic)).allTopicNames().get(5, TimeUnit.SECONDS).get(topic);
    }

    private static long endOffset(Admin admin, TopicPartition tp) throws Exception {
        return admin.listOffsets(Map.of(tp, OffsetSpec.latest())).all().get(5, TimeUnit.SECONDS).get(tp).offset();
    }

    private static void awaitIsr(Admin admin, TopicPartition tp, int leader, int expected) throws Exception {
        long started = System.nanoTime();
        long deadline = started + Duration.ofSeconds(60).toNanos();
        String last = "미조회";
        do {
            try {
                var state = describe(admin, tp.topic()).partitions().getFirst();
                last = state.toString();
                if (state.leader().id() == leader && state.isr().size() == expected) {
                    System.out.printf("ISR %d 확인: %d ms%n", expected,
                            Duration.ofNanos(System.nanoTime() - started).toMillis());
                    return;
                }
            } catch (ExecutionException | TimeoutException e) {
                last = e.toString();
            }
            Thread.sleep(200);
        } while (System.nanoTime() < deadline);
        throw new AssertionError("timed out waiting for ISR " + expected + "; last=" + last);
    }
}
