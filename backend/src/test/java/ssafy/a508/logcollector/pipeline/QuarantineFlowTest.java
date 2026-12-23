package ssafy.a508.logcollector.pipeline;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static ssafy.a508.logcollector.pipeline.PipelineCommitTest.GROUP;
import static ssafy.a508.logcollector.pipeline.PipelineCommitTest.TOPIC;
import static ssafy.a508.logcollector.pipeline.PipelineCommitTest.await;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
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
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import ssafy.a508.logcollector.pipeline.RecordDecoder.DefectReason;
import ssafy.a508.logcollector.store.LogWriter;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * JVM 안 Kafka로 봉투 결함 격리(BUF-303)의 commit 경계와 재투입을 확인한다. ClickHouse 대신 LogWriter를 바꿔 끼운다.
 * 레코드 · 결함 메시지는 전부 합성.
 */
class QuarantineFlowTest {

    static final String QUARANTINE = "oht.logs.quarantine.v1";

    static String header(ConsumerRecord<byte[], byte[]> r, String key) {
        return QuarantineHeaders.text(r.headers(), key);
    }

    /** 정상 v1 메시지의 schema_version만 2로 바꾼 것(v2 생산자가 먼저 배포된 상황). */
    static String v2(ObjectMapper mapper, long fileOffset) {
        ObjectNode n = mapper.valueToTree(LogBatchListenerTest.event(fileOffset));
        return mapper.writeValueAsString(n.put("schema_version", 2));
    }

    @Nested
    @SpringBootTest(properties = {
            "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
            "oht.pipeline.retry-interval=200ms",
            "oht.pipeline.partitions=1",
            "oht.pipeline.monitor-interval=1h",
            "oht.pipeline.quarantine.enabled=true"})
    @EmbeddedKafka
    @DirtiesContext
    @DisplayName("격리 성공")
    class Quarantined {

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
        @Autowired
        QueueMonitor monitor;
        @Autowired
        PipelineHealthIndicator pipelineHealth;

        @Test
        @DisplayName("결함 3종이 섞여도 파티션이 막히지 않는다: 정상은 저장, 결함은 원본 그대로 출처와 함께 격리, commit은 끝까지")
        void 격리하고_진행() throws Exception {
            List<Long> stored = new CopyOnWriteArrayList<>();
            doAnswer(inv -> {
                List<LogEvent> events = inv.getArgument(0);
                events.forEach(e -> stored.add(e.offset()));
                return null;
            }).when(writer).insertBatch(anyList(), anyString());

            String negative = mapper.writeValueAsString(LogBatchListenerTest.event(-5));
            List<String> values = List.of(
                    mapper.writeValueAsString(LogBatchListenerTest.event(0)),
                    "not json",
                    mapper.writeValueAsString(LogBatchListenerTest.event(50)),
                    v2(mapper, 100),
                    negative,
                    mapper.writeValueAsString(LogBatchListenerTest.event(150)));
            values.forEach(v -> kafka.send(TOPIC, "TEST-0001", v));
            kafka.flush();

            String bootstrap = broker.getBrokersAsString();
            await(() -> KafkaTestSupport.committed(bootstrap, GROUP, TOPIC).getOrDefault(0, 0L) == 6, "commit to end");
            assertThat(stored).containsExactly(0L, 50L, 150L);

            List<ConsumerRecord<byte[], byte[]>> q = KafkaTestSupport.readAll(bootstrap, QUARANTINE);
            assertThat(q).hasSize(3);
            assertThat(q).extracting(r -> header(r, QuarantineHeaders.REASON))
                    .containsExactly("MALFORMED_JSON", "UNSUPPORTED_SCHEMA_VERSION", "INVALID_OFFSET");
            assertThat(q).extracting(r -> header(r, QuarantineHeaders.SOURCE_OFFSET)).containsExactly("1", "3", "4");
            assertThat(q).extracting(r -> new String(r.value(), UTF_8))
                    .containsExactly(values.get(1), values.get(3), values.get(4));
            assertThat(q).extracting(r -> new String(r.key(), UTF_8)).containsOnly("TEST-0001");

            assertThat(status.healthy()).isTrue();
            assertThat(status.snapshot()).containsEntry("recordsStored", 3L).containsEntry("recordsQuarantined", 3L);
            assertThat(pipelineHealth.health(true).getStatus()).isEqualTo(Status.UP);
            QueueSnapshot.QuarantineState state = monitor.refresh().quarantine();
            assertThat(state.records()).isEqualTo(3);
            assertThat(state.unresolved()).isEqualTo(3);
            assertThat(state.error()).isNull();
        }
    }

    @Nested
    @SpringBootTest(properties = {
            "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
            "oht.pipeline.retry-interval=200ms",
            "oht.pipeline.partitions=1",
            "oht.pipeline.monitor-interval=1h",
            "oht.pipeline.quarantine.enabled=true",
            "oht.pipeline.quarantine.publish-timeout=5s"})
    @EmbeddedKafka
    @DirtiesContext
    @DisplayName("격리 ACK 실패")
    class AckFailure {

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
        @Autowired
        PipelineHealthIndicator pipelineHealth;
        @Autowired
        PipelineProperties props;

        /**
         * 격리 토픽의 메시지 상한을 바꾼다. 아주 작게 하면 브로커가 격리 쓰기를 거부한다(RECORD_TOO_LARGE) — 원 토픽은 그대로.
         * 토픽을 지우는 방법은 쓰지 않는다: Windows에서는 브로커가 파티션 폴더 이름을 못 바꿔 로그 디렉터리 전체를 고장 처리한다.
         */
        void quarantineMaxMessageBytes(Admin admin, int bytes) throws Exception {
            ConfigResource topic = new ConfigResource(ConfigResource.Type.TOPIC, QUARANTINE);
            admin.incrementalAlterConfigs(Map.of(topic, List.of(new AlterConfigOp(
                    new ConfigEntry(TopicConfig.MAX_MESSAGE_BYTES_CONFIG, String.valueOf(bytes)),
                    AlterConfigOp.OpType.SET)))).all().get();
            await(() -> String.valueOf(bytes).equals(maxMessageBytes(admin, topic)), "quarantine max.message.bytes");
            Thread.sleep(500);
        }

        String maxMessageBytes(Admin admin, ConfigResource topic) {
            try {
                return admin.describeConfigs(List.of(topic)).all().get().get(topic)
                        .get(TopicConfig.MAX_MESSAGE_BYTES_CONFIG).value();
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }

        @Test
        @DisplayName("격리 토픽이 쓰기를 거부하는 동안 commit하지 않고 재시도한다(INSERT는 매번 다시 함). 풀리면 격리하고 commit한다")
        void ACK_없으면_commit_없음() throws Exception {
            List<Long> inserted = new CopyOnWriteArrayList<>();
            doAnswer(inv -> {
                List<LogEvent> events = inv.getArgument(0);
                events.forEach(e -> inserted.add(e.offset()));
                return null;
            }).when(writer).insertBatch(anyList(), anyString());

            String bootstrap = broker.getBrokersAsString();
            try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap))) {
                quarantineMaxMessageBytes(admin, 64);

                kafka.send(TOPIC, "TEST-0001", mapper.writeValueAsString(LogBatchListenerTest.event(0)));
                kafka.send(TOPIC, "TEST-0001", "not json");
                kafka.send(TOPIC, "TEST-0001", mapper.writeValueAsString(LogBatchListenerTest.event(50)));
                kafka.flush();

                await(() -> String.valueOf(status.snapshot().get("lastFailure")).contains("quarantine")
                        && inserted.size() >= 4, "quarantine failing and retried");
                assertThat(KafkaTestSupport.committed(bootstrap, GROUP, TOPIC)).as("no commit").isEmpty();
                assertThat(KafkaTestSupport.ends(bootstrap, QUARANTINE)).containsEntry(0, 0L);
                assertThat(status.healthy()).isFalse();
                Health h = pipelineHealth.health(true);
                assertThat(h.getStatus()).isEqualTo(Status.DOWN);
                assertThat(h.getDetails()).containsEntry("failingPartitions", List.of(0));

                quarantineMaxMessageBytes(admin, props.quarantineMaxMessageBytes());
            }
            await(() -> KafkaTestSupport.committed(bootstrap, GROUP, TOPIC).getOrDefault(0, 0L) == 3, "commit");
            List<ConsumerRecord<byte[], byte[]>> q = KafkaTestSupport.readAll(bootstrap, QUARANTINE);
            assertThat(q).hasSize(1);
            assertThat(header(q.getFirst(), QuarantineHeaders.SOURCE_OFFSET)).isEqualTo("1");
            // 격리가 실패할 때마다 같은 묶음을 다시 INSERT했다(물리 중복). 저장된 identity는 두 개뿐이다.
            assertThat(inserted).containsOnly(0L, 50L);
            assertThat(status.healthy()).isTrue();
        }
    }

    @Nested
    @SpringBootTest(properties = {
            "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
            "oht.pipeline.retry-interval=200ms",
            "oht.pipeline.partitions=1",
            "oht.pipeline.monitor-interval=1h",
            "oht.pipeline.quarantine.enabled=true"})
    @EmbeddedKafka
    @DirtiesContext
    @DisplayName("재투입")
    class Replay {

        @MockitoBean
        LogWriter writer;
        @MockitoSpyBean
        RecordDecoder decoder;
        @Autowired
        KafkaTemplate<String, String> kafka;
        @Autowired
        ObjectMapper mapper;
        @Autowired
        EmbeddedKafkaBroker broker;
        @Autowired
        QuarantineReplayer replayer;
        @Autowired
        QueueMonitor monitor;

        @Test
        @DisplayName("저장 워커를 고친 뒤 재투입하면 원 토픽 같은 파티션으로 돌아가 저장되고, 기대 identity = 저장 + 격리 미해결 + lag")
        void 재투입_뒤_대조() throws Exception {
            // "옛 저장 워커": TEST-NEW 장비 메시지를 읽지 못한다고 본다. v2 읽기(SRV-202)가 아직 없어 Spy로 흉내 낸다.
            AtomicBoolean oldWorker = new AtomicBoolean(true);
            doAnswer(inv -> {
                byte[] v = inv.getArgument(0);
                if (oldWorker.get() && v != null && new String(v, UTF_8).contains("\"device_id\":\"TEST-NEW\"")) {
                    return new RecordDecoder.Defect(DefectReason.UNSUPPORTED_SCHEMA_VERSION, 2);
                }
                return inv.callRealMethod();
            }).when(decoder).decode(any());
            Set<String> stored = ConcurrentHashMap.newKeySet();
            doAnswer(inv -> {
                List<LogEvent> events = inv.getArgument(0);
                events.forEach(e -> stored.add(e.deviceId() + "@" + e.offset()));
                return null;
            }).when(writer).insertBatch(anyList(), anyString());

            Set<String> expected = Set.of("TEST-0001@0", "TEST-NEW@0", "TEST-0001@50", "TEST-NEW@50", "TEST-0001@100");
            for (String id : List.of("TEST-0001@0", "TEST-NEW@0", "TEST-0001@50", "TEST-NEW@50", "TEST-0001@100")) {
                String[] p = id.split("@");
                kafka.send(TOPIC, p[0], mapper.writeValueAsString(LogBatchListenerTest.event(p[0], Long.parseLong(p[1]))));
            }
            kafka.flush();

            String bootstrap = broker.getBrokersAsString();
            await(() -> KafkaTestSupport.committed(bootstrap, GROUP, TOPIC).getOrDefault(0, 0L) == 5, "first pass");
            assertThat(stored).containsExactlyInAnyOrder("TEST-0001@0", "TEST-0001@50", "TEST-0001@100");
            List<ConsumerRecord<byte[], byte[]>> quarantined = KafkaTestSupport.readAll(bootstrap, QUARANTINE);
            assertThat(quarantined).hasSize(2);

            // 격리 쓰기 재시도로 생기는 중복을 흉내: 첫 격리 레코드를 같은 헤더로 한 번 더 쓴다.
            ConsumerRecord<byte[], byte[]> first = quarantined.getFirst();
            try (KafkaProducer<byte[], byte[]> p = new KafkaProducer<>(Map.of(
                    ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                    ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
                    ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class))) {
                p.send(new ProducerRecord<>(QUARANTINE, null, null, first.key(), first.value(), first.headers())).get();
            }
            QueueSnapshot.QuarantineState before = monitor.refresh().quarantine();
            assertThat(before.records()).isEqualTo(3);
            assertThat(before.unresolved()).isEqualTo(3);

            // 미리 보기: 세기만 한다.
            QuarantineReplayer.Result dry = replayer.replay(true);
            assertThat(dry.read()).isEqualTo(3);
            assertThat(dry.replayed()).isEqualTo(2);
            assertThat(dry.duplicates()).isEqualTo(1);
            assertThat(dry.byReason()).containsEntry("UNSUPPORTED_SCHEMA_VERSION", 3L);
            assertThat(KafkaTestSupport.ends(bootstrap, TOPIC)).containsEntry(0, 5L);
            assertThat(monitor.refresh().quarantine().unresolved()).isEqualTo(3);

            // 저장 워커를 고쳐 배포한 뒤 재투입.
            oldWorker.set(false);
            QuarantineReplayer.Result run = replayer.replay(false);
            assertThat(run.replayed()).isEqualTo(2);
            assertThat(run.duplicates()).isEqualTo(1);

            await(() -> stored.size() == 5
                    && KafkaTestSupport.committed(bootstrap, GROUP, TOPIC).getOrDefault(0, 0L) == 7, "replayed stored");
            // 대조: 기대 identity 5 = 저장 5 + 격리 미해결 0 + lag 0
            assertThat(stored).containsExactlyInAnyOrderElementsOf(expected);
            QueueSnapshot after = monitor.refresh();
            assertThat(after.quarantine().unresolved()).isZero();
            assertThat(after.quarantine().replayed()).isEqualTo(3);
            assertThat(after.lag()).isZero();

            List<ConsumerRecord<byte[], byte[]>> main = KafkaTestSupport.readAll(bootstrap, TOPIC);
            assertThat(main.subList(5, 7)).extracting(r -> new String(r.key(), UTF_8)).containsOnly("TEST-NEW");
            assertThat(main.subList(5, 7)).extracting(r -> header(r, QuarantineHeaders.REPLAYS)).containsOnly("1");
            assertThat(main.subList(5, 7)).extracting(r -> header(r, QuarantineHeaders.REPLAYED_FROM))
                    .containsExactly(QUARANTINE + "-0@0", QUARANTINE + "-0@1");

            // 다시 실행해도 새로 보낼 것이 없다.
            assertThat(replayer.replay(false).read()).isZero();
        }
    }
}
