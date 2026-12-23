package ssafy.a508.logcollector.live;

import static org.assertj.core.api.Assertions.assertThat;
import static ssafy.a508.logcollector.live.LiveTestEvents.status;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import ssafy.a508.logcollector.pipeline.LogEvent;
import ssafy.a508.logcollector.pipeline.RecordDecoder;

/**
 * JVM 안 Kafka(KRaft)로 라이브 소비자를 확인한다: 그룹 없이 읽어 commit하지 않음, 시작 시 replay 시간 전 레코드는 건너뜀,
 * 따라잡은 뒤 READY, 재전송 중복은 1건만, 실시간 레코드는 Delta로. 레코드는 합성.
 */
class LiveKafkaSourceTest {

    static final String TOPIC = "oht.logs.v1";
    static final String V = "OHT-0001";
    static EmbeddedKafkaKraftBroker broker;
    static final ObjectMapper mapper = JsonMapper.builder().build();

    @BeforeAll
    static void startBroker() {
        broker = new EmbeddedKafkaKraftBroker(1, 2, TOPIC);
        broker.afterPropertiesSet();
    }

    @AfterAll
    static void stopBroker() {
        broker.destroy();
    }

    static final class Sub implements LiveSubscriber {
        final List<LiveFrame> frames = new CopyOnWriteArrayList<>();
        volatile String closed;

        @Override
        public boolean offer(LiveFrame frame) {
            frames.add(frame);
            return true;
        }

        @Override
        public void closeByServer(String reason) {
            closed = reason;
        }

        List<JsonNode> deltas() {
            return frames.stream().filter(f -> f.event().equals("delta")).map(f -> mapper.readTree(f.json())).toList();
        }
    }

    @Test
    @DisplayName("replay 전 레코드 제외 · 재생 뒤 READY · 재전송 중복 1건 · 실시간 Delta · commit 없음")
    void 소비() throws Exception {
        LiveProperties props = new LiveProperties(true, TOPIC, broker.getBrokersAsString(), Duration.ofMinutes(1),
                Duration.ofMillis(50), Duration.ofHours(1), 32, 4, 256, Duration.ofSeconds(2), Duration.ofMinutes(5), 8, 128,
                Duration.ofMillis(200), 2000, 64);
        long now = System.currentTimeMillis();
        try (KafkaProducer<String, String> p = producer()) {
            // 10분 전 레코드(replay 1분 밖) — 상태에 들어오면 안 된다
            send(p, now - Duration.ofMinutes(10).toMillis(), status("OHT-0009", 1, now - 600_000, 1, 2, 10, 10));
            send(p, now, status(V, 1, now, 1, 2, 500, 1000));
            send(p, now, status(V, 2, now + 1, 1, 2, 400, 1000));
            send(p, now, status(V, 2, now + 1, 1, 2, 400, 1000)); // 재전송
            send(p, now, status(V, 3, now + 2, 1, 2, 300, 1000));
            p.flush();
        }

        LiveHub hub = new LiveHub(new LiveState(new LiveNormalizer(mapper), props), props, mapper, Clock.systemUTC(), null);
        LiveKafkaSource source = new LiveKafkaSource(props, hub, new RecordDecoder(mapper), Clock.systemUTC());
        try {
            source.start();
            Awaitility.await().atMost(30, TimeUnit.SECONDS).until(() -> hub.source() == LiveHub.Source.READY);
            hub.drain();
            assertThat(hub.streamSeq()).as("재생 중에는 Delta를 내지 않는다").isZero();

            Map<String, Object> snap = hub.snapshot();
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> vehicles = (List<Map<String, Object>>) snap.get("vehicles");
            assertThat(vehicles).hasSize(1);
            assertThat(vehicles.getFirst()).containsEntry("deviceId", V).containsEntry("seq", 3L);

            Sub sub = new Sub();
            hub.subscribe(sub);
            try (KafkaProducer<String, String> p = producer()) {
                send(p, now, status(V, 4, now + 3, 1, 2, 200, 1000));
                send(p, now, status(V, 4, now + 3, 1, 2, 200, 1000)); // 재전송
                send(p, now, status("OHT-0002", 1, now + 3, 7, 8, 200, 1000));
                p.flush();
            }
            Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> sub.deltas().stream()
                    .mapToInt(d -> d.get("events").size()).sum() >= 2);
            List<JsonNode> events = sub.deltas().stream().flatMap(d -> {
                List<JsonNode> l = new java.util.ArrayList<>();
                d.get("events").forEach(l::add);
                return l.stream();
            }).toList();
            assertThat(events).hasSize(2);
            assertThat(events.stream().filter(e -> e.get("deviceId").asString().equals(V)).findFirst().orElseThrow()
                    .get("seq").asLong()).isEqualTo(4);
            assertThat(events.stream().filter(e -> e.get("deviceId").asString().equals("OHT-0002")).findFirst().orElseThrow()
                    .get("seq").asLong()).isEqualTo(1);
            assertThat(hub.snapshot()).containsEntry("streamSeq", hub.streamSeq());
            assertThat(source.defects()).isZero();
        } finally {
            source.stop();
            hub.close();
        }
        // 그룹 없이 읽었으므로 어떤 그룹도 commit이 없다
        assertThat(KafkaGroups.groupCount(broker.getBrokersAsString())).isZero();
    }

    private static KafkaProducer<String, String> producer() {
        return new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class));
    }

    private static void send(KafkaProducer<String, String> p, long timestamp, LogEvent e) throws Exception {
        p.send(new ProducerRecord<>(TOPIC, null, timestamp, e.deviceId(), mapper.writeValueAsString(e))).get();
    }

    /** 브로커에 등록된 컨슈머 그룹 수(assign 소비자는 그룹을 만들지 않는다). */
    static final class KafkaGroups {
        static int groupCount(String bootstrap) throws Exception {
            try (org.apache.kafka.clients.admin.Admin admin = org.apache.kafka.clients.admin.Admin.create(
                    Map.of(org.apache.kafka.clients.admin.AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap))) {
                return admin.listGroups().all().get().size();
            }
        }
    }
}
