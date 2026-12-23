package ssafy.a508.logcollector.pipeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class PipelinePropertiesTest {

    private static PipelineProperties of(int partitions, int replicas, int minIsr, Duration retention,
                                         long retentionBytes, int concurrency) {
        return of(partitions, replicas, minIsr, retention, retentionBytes, concurrency,
                LogBatchListenerTest.quarantine(false));
    }

    private static PipelineProperties of(int partitions, int replicas, int minIsr, Duration retention,
                                         long retentionBytes, int concurrency, PipelineProperties.Quarantine q) {
        return new PipelineProperties("oht.logs.v1", partitions, (short) replicas, minIsr, retention, retentionBytes,
                concurrency, Duration.ofSeconds(2), 4194304, Duration.ofSeconds(5), "", q);
    }

    private static PipelineProperties.Quarantine quarantine(String topic, int partitions, Duration retention) {
        return new PipelineProperties.Quarantine(true, topic, partitions, retention, Duration.ofSeconds(20),
                new PipelineProperties.Replay(false, "oht-quarantine-replay-v1"));
    }

    @Test
    @DisplayName("기본 구성(파티션 24 · 복제 1 · min ISR 1)과 3브로커 시험 구성(복제 3 · min ISR 2)은 받는다")
    void 허용() {
        assertThat(of(24, 1, 1, Duration.ofDays(7), -1, 1).partitions()).isEqualTo(24);
        assertThat(of(24, 3, 2, Duration.ofDays(7), 10L << 30, 4).minInsyncReplicas()).isEqualTo(2);
    }

    @Test
    @DisplayName("min ISR가 복제 수보다 크면 시작을 거부한다 — 브로커가 조용히 복제 수로 낮춰 적용해 의도한 내구성이 안 나온다")
    void min_isr_초과() {
        assertThatThrownBy(() -> of(24, 1, 2, Duration.ofDays(7), -1, 1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("oht.pipeline.min-insync-replicas");
    }

    @Test
    @DisplayName("파티션 · 동시성 0, 보존 0, 바이트 한도 0은 거부한다")
    void 범위_밖() {
        assertThatThrownBy(() -> of(0, 1, 1, Duration.ofDays(7), -1, 1)).hasMessageContaining("partitions");
        assertThatThrownBy(() -> of(24, 1, 1, Duration.ofDays(7), -1, 0)).hasMessageContaining("concurrency");
        assertThatThrownBy(() -> of(24, 1, 1, Duration.ZERO, -1, 1)).hasMessageContaining("retention");
        assertThatThrownBy(() -> of(24, 1, 1, Duration.ofDays(7), 0, 1)).hasMessageContaining("retention-bytes");
    }

    @Test
    @DisplayName("격리: 원 토픽과 같은 이름 · 파티션 0이면 거부. 상한은 헤더 여유만큼 크다")
    void 격리() {
        PipelineProperties ok = of(24, 1, 1, Duration.ofDays(7), -1, 1,
                quarantine("oht.logs.quarantine.v1", 1, Duration.ofDays(30)));
        assertThat(ok.quarantineMaxMessageBytes()).isEqualTo(4194304 + 64 * 1024);

        assertThatThrownBy(() -> of(24, 1, 1, Duration.ofDays(7), -1, 1,
                quarantine("oht.logs.v1", 1, Duration.ofDays(30))))
                .hasMessageContaining("oht.pipeline.quarantine.topic");
        assertThatThrownBy(() -> quarantine("oht.logs.quarantine.v1", 0, Duration.ofDays(30)))
                .hasMessageContaining("oht.pipeline.quarantine.partitions");
    }

    @Test
    @DisplayName("격리 보존 < 원 토픽 보존은 여기서 거부하지 않는다 — 수신 역할도 이 설정을 읽으므로, 검사는 격리 토픽을 만드는 저장 역할이 한다")
    void 격리_보존은_저장_역할이_검사() {
        assertThat(of(24, 1, 1, Duration.ofDays(60), -1, 1,
                quarantine("oht.logs.quarantine.v1", 1, Duration.ofDays(30))).retention())
                .isEqualTo(Duration.ofDays(60));
    }
}
