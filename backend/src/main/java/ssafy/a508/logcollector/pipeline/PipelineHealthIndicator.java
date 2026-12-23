package ssafy.a508.logcollector.pipeline;

import java.util.List;
import java.util.Map;

import org.springframework.boot.health.contributor.AbstractHealthIndicator;
import org.springframework.boot.health.contributor.Health;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.stereotype.Component;

import ssafy.a508.logcollector.role.StoreRole;

/**
 * {@code /actuator/health}의 pipeline 항목. 이 인스턴스의 저장 워커가 돌고 있는지, 실패 중인 파티션이 있는지,
 * 지금 어느 파티션을 맡고 있는지를 보여 준다. Kafka 쪽 적체(lag · 최장 미처리 시간)는 {@link QueueHealthIndicator}.
 * 격리(BUF-303)가 켜져 있는지와 격리 토픽 이름도 보인다. 격리 쓰기 실패는 저장 실패처럼 "실패 중 파티션"으로 DOWN이다.
 */
@Component("pipeline")
@StoreRole
class PipelineHealthIndicator extends AbstractHealthIndicator {

    private final PipelineStatus status;
    private final KafkaListenerEndpointRegistry registry;
    private final PipelineProperties props;

    PipelineHealthIndicator(PipelineStatus status, KafkaListenerEndpointRegistry registry, PipelineProperties props) {
        this.status = status;
        this.registry = registry;
        this.props = props;
    }

    @Override
    protected void doHealthCheck(Health.Builder builder) {
        MessageListenerContainer container = registry.getListenerContainer(LogBatchListener.LISTENER_ID);
        boolean running = container != null && container.isRunning();
        boolean autoStartup = container != null && container.isAutoStartup();
        List<Integer> assigned = container == null || container.getAssignedPartitions() == null ? List.of()
                : container.getAssignedPartitions().stream().map(tp -> tp.partition()).sorted().toList();
        builder.withDetails(status.snapshot())
                .withDetail("listenerRunning", running)
                .withDetail("concurrency", props.concurrency())
                .withDetail("assignedPartitions", assigned)
                .withDetail("quarantine", Map.of("enabled", props.quarantine().enabled(),
                        "topic", props.quarantine().topic()));
        if (status.healthy() && (running || !autoStartup)) {
            builder.up();
        } else {
            builder.down();
        }
    }
}
