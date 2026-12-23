package ssafy.a508.logcollector.pipeline;

import java.time.Clock;
import java.time.Duration;

import org.springframework.boot.health.contributor.AbstractHealthIndicator;
import org.springframework.boot.health.contributor.Health;
import org.springframework.stereotype.Component;

import ssafy.a508.logcollector.role.StoreRole;

/**
 * {@code /actuator/health}의 queue 항목 — Kafka 완충 상태({@link QueueMonitor}의 마지막 표본).
 *
 * <p>DOWN: 표본 실패 · 오래된 표본, 대표 없는 파티션, ISR이 min ISR보다 적은 파티션(수신이 503이 된다),
 * 보존 만료로 저장 전에 지워진 레코드(이 프로세스가 시작한 뒤 1건이라도). lag가 쌓인 것만으로는 DOWN이 아니다 —
 * 저장이 멈춘 동안 받아 두는 것이 완충의 역할이다. 저장 쪽 상태는 pipeline 항목.
 *
 * <p>격리(BUF-303)가 켜져 있으면 quarantine 항목(남은 건수 · 미해결 건수)을 붙인다. 격리 건수가 있어도 DOWN이 아니다 —
 * 잃은 것이 아니라 보관 중이다. 경보는 metrics(oht.queue.quarantine.unresolved)로 건다.
 */
@Component("queue")
@StoreRole
class QueueHealthIndicator extends AbstractHealthIndicator {

    private final QueueMonitor monitor;
    private final PipelineProperties props;
    private final Clock clock;

    QueueHealthIndicator(QueueMonitor monitor, PipelineProperties props, Clock clock) {
        this.monitor = monitor;
        this.props = props;
        this.clock = clock;
    }

    @Override
    protected void doHealthCheck(Health.Builder builder) {
        if (!monitor.enabled()) {
            builder.unknown().withDetail("monitor", "disabled (oht.pipeline.monitor-interval=0)");
            return;
        }
        QueueSnapshot s = monitor.snapshot();
        builder.withDetail("topic", s.topic()).withDetail("groupId", s.groupId());
        if (s.sampledAt() == null) {
            if (s.error() != null) {
                builder.down().withDetail("error", s.error());
            } else {
                builder.unknown().withDetail("monitor", "not sampled yet");
            }
            return;
        }
        builder.withDetail("partitions", s.partitions())
                .withDetail("replicationFactor", s.replicationFactor())
                .withDetail("minInsyncReplicas", s.minInsyncReplicas())
                .withDetail("retentionMs", s.retentionMs())
                .withDetail("retentionBytes", s.retentionBytes())
                .withDetail("lag", s.lag())
                .withDetail("maxPartitionLag", s.maxPartitionLag());
        if (s.oldestUnprocessedSeconds() != null) {
            builder.withDetail("oldestUnprocessedSeconds", s.oldestUnprocessedSeconds());
            if (s.retentionMs() > 0) {
                // 이만큼 더 저장이 밀리면 보존 한도로 지워지기 시작한다(세그먼트 단위 삭제라 실제로는 조금 더 남는다).
                builder.withDetail("retentionHeadroomSeconds", s.retentionMs() / 1000.0 - s.oldestUnprocessedSeconds());
            }
        }
        if (s.oldestUnknownPartitions() > 0) {
            builder.withDetail("oldestUnknownPartitions", s.oldestUnknownPartitions());
        }
        builder.withDetail("underReplicatedPartitions", s.underReplicatedPartitions())
                .withDetail("underMinIsrPartitions", s.underMinIsrPartitions())
                .withDetail("offlinePartitions", s.offlinePartitions())
                .withDetail("retentionLostRecords", s.retentionLostRecords())
                .withDetail("consumers", s.consumers())
                .withDetail("partitionStates", s.partitionStates())
                .withDetail("sampledAt", s.sampledAt());
        if (s.quarantine() != null) {
            builder.withDetail("quarantine", s.quarantine());
        }

        Duration age = Duration.between(s.sampledAt(), clock.instant());
        boolean stale = age.compareTo(props.monitorInterval().multipliedBy(3).plusSeconds(10)) > 0;
        if (s.error() != null) {
            builder.withDetail("error", s.error());
        }
        if (stale) {
            builder.withDetail("staleSeconds", age.toSeconds());
        }
        boolean down = s.error() != null || stale || s.offlinePartitions() > 0 || s.underMinIsrPartitions() > 0
                || s.retentionLostRecords() > 0;
        if (down) {
            builder.down();
        } else {
            builder.up();
        }
    }
}
