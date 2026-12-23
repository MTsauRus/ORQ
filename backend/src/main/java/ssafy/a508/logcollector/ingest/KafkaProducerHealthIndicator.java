package ssafy.a508.logcollector.ingest;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.boot.health.contributor.AbstractHealthIndicator;
import org.springframework.boot.health.contributor.Health;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Component;

import ssafy.a508.logcollector.pipeline.PipelineProperties;
import ssafy.a508.logcollector.role.IngestRole;

/** readiness용 토픽 메타데이터 검사. 실제 발행 ACK나 ClickHouse 저장 성공을 대신하지 않는다. */
@Component("kafkaProducer")
@IngestRole
class KafkaProducerHealthIndicator extends AbstractHealthIndicator implements DisposableBean {

    private final AdminClient admin;
    private final String topic;

    KafkaProducerHealthIndicator(KafkaAdmin kafkaAdmin, PipelineProperties properties) {
        Map<String, Object> config = new HashMap<>(kafkaAdmin.getConfigurationProperties());
        config.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 2000);
        config.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 2000);
        admin = AdminClient.create(config);
        topic = properties.topic();
    }

    @Override
    protected void doHealthCheck(Health.Builder builder) {
        try {
            var metadata = admin.describeTopics(List.of(topic)).allTopicNames().get(2, TimeUnit.SECONDS).get(topic);
            boolean ready = !metadata.partitions().isEmpty()
                    && metadata.partitions().stream().allMatch(p -> p.leader() != null && p.leader().id() >= 0);
            builder.status(ready ? "UP" : "DOWN").withDetail("topic", topic);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            builder.down().withDetail("error", "InterruptedException");
        } catch (Exception e) {
            builder.down().withDetail("error", e.getClass().getSimpleName());
        }
    }

    @Override
    public void destroy() {
        admin.close(Duration.ofSeconds(1));
    }
}
