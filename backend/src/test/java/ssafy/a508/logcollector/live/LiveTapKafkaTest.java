package ssafy.a508.logcollector.live;

import static org.assertj.core.api.Assertions.assertThat;
import static ssafy.a508.logcollector.live.LiveTestEvents.status;
import static ssafy.a508.logcollector.live.LiveTestEvents.unrelated;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import ssafy.a508.logcollector.ingest.LiveTap;
import ssafy.a508.logcollector.ingest.LiveTapProperties;
import ssafy.a508.logcollector.pipeline.LogEvent;
import ssafy.a508.logcollector.pipeline.RecordDecoder;

/**
 * JVM 안 Kafka(KRaft)로 SRV-215 전 경로를 확인한다: ingest 복사({@link LiveTap}, 실제 프로듀서 · max.block 0) → 위치 전용 토픽 →
 * 라이브 소비자 → 허브 Snapshot. 레코드는 합성.
 */
class LiveTapKafkaTest {

    static final String LIVE_TOPIC = "oht.live.v1";
    static final String V = "OHT-0001";
    static EmbeddedKafkaKraftBroker broker;
    static final ObjectMapper mapper = JsonMapper.builder().build();

    @BeforeAll
    static void startBroker() {
        broker = new EmbeddedKafkaKraftBroker(1, 2, LIVE_TOPIC);
        broker.afterPropertiesSet();
    }

    @AfterAll
    static void stopBroker() {
        broker.destroy();
    }

    @Test
    @DisplayName("복사 → 위치 전용 토픽 → 소비자: 위치 상태와 마지막 수신 시각(무관한 줄의 최댓값)이 Snapshot에 들어간다")
    void 전_경로() throws Exception {
        SimpleMeterRegistry meters = new SimpleMeterRegistry();
        LiveTap tap = LiveTap.create(new LiveTapProperties(true, LIVE_TOPIC, 2, Duration.ofMinutes(30), Duration.ofMinutes(5),
                Duration.ZERO), "oht.logs.v1", Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString()),
                mapper, meters);
        long now = System.currentTimeMillis();
        try {
            Awaitility.await().atMost(30, TimeUnit.SECONDS).until(tap::warmedUp);
            LiveTap.Request r = tap.begin();
            for (LogEvent e : List.of(status(V, 1, now, 5, 6, 500, 1000), unrelated(V, 2, now + 10),
                    unrelated(V, 3, now + 900), unrelated(V, 4, now + 20))) {
                r.offer(e, mapper.writeValueAsString(e));
            }
            r.finish();
        } finally {
            tap.close(); // flush
        }
        assertThat(meters.counter("oht.live.tap.records", "kind", "event", "result", "sent").count()).isEqualTo(1);
        assertThat(meters.counter("oht.live.tap.records", "kind", "heard", "result", "sent").count()).isEqualTo(1);

        LiveProperties props = new LiveProperties(true, LIVE_TOPIC, broker.getBrokersAsString(), Duration.ofMinutes(1),
                Duration.ofMillis(50), Duration.ofHours(1), 32, 4, 256, Duration.ofSeconds(2), Duration.ofMinutes(5), 8, 128,
                Duration.ofMillis(200), 2000, 64);
        LiveHub hub = new LiveHub(new LiveState(new LiveNormalizer(mapper), props), props, mapper, Clock.systemUTC(), null);
        LiveKafkaSource source = new LiveKafkaSource(props, hub, new RecordDecoder(mapper), Clock.systemUTC());
        try {
            source.start();
            Awaitility.await().atMost(30, TimeUnit.SECONDS).until(() -> hub.source() == LiveHub.Source.READY);
            hub.drain();
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> vehicles = (List<Map<String, Object>>) hub.snapshot().get("vehicles");
            assertThat(vehicles).hasSize(1);
            Map<String, Object> v = vehicles.getFirst();
            assertThat(v).containsEntry("deviceId", V).containsEntry("lastEventTime", now + 900);
            assertThat(String.valueOf(v.get("events"))).contains("curNode=5");
            assertThat(source.defects()).isZero();
        } finally {
            source.stop();
            hub.close();
        }
    }
}
