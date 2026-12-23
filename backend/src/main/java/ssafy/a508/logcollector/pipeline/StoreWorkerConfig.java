package ssafy.a508.logcollector.pipeline;

import java.time.Clock;
import java.util.Map;

import org.apache.kafka.common.config.TopicConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.binder.MeterBinder;

import ssafy.a508.logcollector.role.StoreRole;

import tools.jackson.databind.ObjectMapper;

/**
 * 저장 워커만 쓰는 빈(BUF-303): 격리 토픽 · 메시지 해독기 · 격리 발행기 · 재투입기. store 역할(또는 all)에서만 등록한다(SRV-208).
 * 격리 토픽에 쓰고 읽는 것은 저장 워커뿐이라 토픽도 여기서 만든다: 수신 역할이 쓰지도 않는 토픽의 설정을 맞추지 않게 한다
 * (modify-topic-configs가 켜져 있어 두 역할의 격리 설정이 다르면 재시작할 때마다 설정이 바뀐다).
 */
@Configuration(proxyBeanMethods = false)
@StoreRole
class StoreWorkerConfig {

    private static final Logger log = LoggerFactory.getLogger(StoreWorkerConfig.class);

    /**
     * 격리 토픽. 격리가 켜져 있을 때만 만든다(꺼져 있으면 빈 목록). 복제 수 · min ISR은 원 토픽과 같다: 격리 ACK도
     * 원 토픽 ACK만큼 내구성이 있어야 원래 자리를 commit할 수 있다. 메시지 상한은 헤더 여유만큼 크다.
     * 격리 보존이 원 토픽 보존보다 짧으면 시작을 거부한다: 재투입하기 전에 격리 레코드가 먼저 지워지면 유실이다(C-QUAR-7).
     */
    @Bean
    KafkaAdmin.NewTopics quarantineTopic(PipelineProperties props) {
        PipelineProperties.Quarantine q = props.quarantine();
        if (!q.enabled()) {
            return new KafkaAdmin.NewTopics();
        }
        if (q.retention().compareTo(props.retention()) < 0) {
            throw new IllegalStateException("oht.pipeline.quarantine.retention (" + q.retention()
                    + ") must be >= oht.pipeline.retention (" + props.retention() + ")");
        }
        return new KafkaAdmin.NewTopics(TopicBuilder.name(q.topic())
                .partitions(q.partitions())
                .replicas(props.replicationFactor())
                .configs(Map.of(
                        TopicConfig.MAX_MESSAGE_BYTES_CONFIG, String.valueOf(props.quarantineMaxMessageBytes()),
                        TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, String.valueOf(props.minInsyncReplicas()),
                        TopicConfig.RETENTION_MS_CONFIG, String.valueOf(q.retention().toMillis()),
                        TopicConfig.RETENTION_BYTES_CONFIG, "-1",
                        TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, "false"))
                .build());
    }

    /**
     * QA-916: 저장 워커 수와 poll 한 번에 가져오는 최대 레코드 수(설정값). 대시보드가 "배치가 상한에 붙었다",
     * "워커 하나가 파티션 몇 개를 맡는다"를 선으로 보여 준다. 설정이 없으면 Kafka 기본값 500이다.
     */
    @Bean
    MeterBinder pipelineSettingsMetrics(PipelineProperties props, KafkaProperties kafka) {
        Integer configured = kafka.getConsumer().getMaxPollRecords();
        int maxPollRecords = configured == null ? 500 : configured;
        return registry -> {
            Gauge.builder("oht.pipeline.workers", props::concurrency)
                    .description("configured store worker threads (this JVM)").register(registry);
            Gauge.builder("oht.pipeline.max.poll.records", () -> maxPollRecords)
                    .description("configured max records per poll batch").register(registry);
        };
    }

    @Bean
    RecordDecoder recordDecoder(ObjectMapper mapper) {
        return new RecordDecoder(mapper);
    }

    @Bean(destroyMethod = "close")
    QuarantinePublisher quarantinePublisher(PipelineProperties props, KafkaProperties kafka, Clock clock) {
        return new QuarantinePublisher(props, kafka.buildProducerProperties(), clock);
    }

    @Bean
    QuarantineReplayer quarantineReplayer(PipelineProperties props, KafkaProperties kafka) {
        return new QuarantineReplayer(props, kafka);
    }

    /**
     * 재투입 1회 실행(프로필 quarantine-replay, application-quarantine-replay.yaml). 이 프로필은 store 역할을 함께 켠다
     * (application.yaml 프로필 그룹). 끝나면 프로세스를 끝낸다(성공 0 · 실패 1).
     */
    @Bean
    @Profile(QuarantineReplayer.PROFILE)
    ApplicationRunner quarantineReplayRunner(QuarantineReplayer replayer, PipelineProperties props,
                                             ConfigurableApplicationContext context) {
        return args -> {
            int code = runReplay(replayer, props.quarantine().replay().dryRun());
            System.exit(SpringApplication.exit(context, () -> code));
        };
    }

    private static int runReplay(QuarantineReplayer replayer, boolean dryRun) {
        try {
            replayer.replay(dryRun);
            return 0;
        } catch (Exception e) {
            log.error("quarantine replay failed: {}", QueueMonitor.describe(e));
            return 1;
        }
    }
}
