package ssafy.a508.logcollector.pipeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

class StoreWorkerConfigTest {

    private static PipelineProperties props(Duration retention, boolean enabled, Duration quarantineRetention) {
        return new PipelineProperties("oht.logs.v1", 24, (short) 1, 1, retention, -1, 1, Duration.ofSeconds(1),
                4194304, Duration.ZERO, "",
                new PipelineProperties.Quarantine(enabled, "oht.logs.quarantine.v1", 1, quarantineRetention,
                        Duration.ofSeconds(20), new PipelineProperties.Replay(false, "oht-quarantine-replay-v1")));
    }

    @Test
    @DisplayName("격리 켬: 격리 보존이 원 토픽 보존보다 짧으면 저장 역할이 시작을 거부한다(재투입 전에 지워지면 유실)")
    void 보존_짧음() {
        assertThatThrownBy(() -> new StoreWorkerConfig().quarantineTopic(
                props(Duration.ofDays(7), true, Duration.ofDays(1))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("oht.pipeline.quarantine.retention");
        assertThatThrownBy(() -> new StoreWorkerConfig().quarantineTopic(
                props(Duration.ofDays(60), true, Duration.ofDays(30))))
                .hasMessageContaining("oht.pipeline.retention (PT1440H)");
    }

    @Test
    @DisplayName("격리 켬: 보존이 같거나 길면 받는다. 꺼짐이면 격리 토픽을 만들지 않으므로 보존을 따지지 않는다")
    void 보존_허용() {
        assertThat(new StoreWorkerConfig().quarantineTopic(props(Duration.ofDays(7), true, Duration.ofDays(7))))
                .isNotNull();
        assertThat(new StoreWorkerConfig().quarantineTopic(props(Duration.ofDays(60), false, Duration.ofDays(30))))
                .isNotNull();
    }

    @Test
    @DisplayName("QA-916: 워커 수와 poll 최대 레코드 수를 게이지로 낸다. 설정이 없으면 Kafka 기본값 500")
    void 설정값_지표() {
        KafkaProperties kafka = new KafkaProperties();
        SimpleMeterRegistry meters = new SimpleMeterRegistry();
        new StoreWorkerConfig().pipelineSettingsMetrics(props(Duration.ofDays(7), false, Duration.ofDays(30)), kafka)
                .bindTo(meters);
        assertThat(meters.get("oht.pipeline.workers").gauge().value()).isEqualTo(1.0);
        assertThat(meters.get("oht.pipeline.max.poll.records").gauge().value()).isEqualTo(500.0);

        kafka.getConsumer().setMaxPollRecords(2000);
        SimpleMeterRegistry tuned = new SimpleMeterRegistry();
        new StoreWorkerConfig().pipelineSettingsMetrics(props(Duration.ofDays(7), false, Duration.ofDays(30)), kafka)
                .bindTo(tuned);
        assertThat(tuned.get("oht.pipeline.max.poll.records").gauge().value()).isEqualTo(2000.0);
    }
}
