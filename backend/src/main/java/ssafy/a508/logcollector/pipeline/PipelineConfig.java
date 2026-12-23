package ssafy.a508.logcollector.pipeline;

import java.util.Map;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.listener.CommonContainerStoppingErrorHandler;
import org.springframework.kafka.listener.CommonDelegatingErrorHandler;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

// SRV-208: 토픽 생성(수신·저장)과 저장 오류 처리기(저장)를 함께 가지므로 ingest · store 역할에서만 등록한다. api 단독은 Kafka를 쓰지 않는다.
// BUF-303: 격리 토픽 · 해독기 · 격리 발행 · 재투입은 저장 워커만 쓰므로 StoreWorkerConfig(store 역할)에 있다.
@Configuration(proxyBeanMethods = false)
@Profile({"ingest", "store", "all"})
@EnableConfigurationProperties(PipelineProperties.class)
class PipelineConfig {

    private static final Logger log = LoggerFactory.getLogger(PipelineConfig.class);

    /**
     * 토픽 설정은 {@link PipelineProperties} 값이다. 이미 있는 토픽은 KafkaAdmin이 파티션을 늘리고(줄이지는 못함)
     * modify-topic-configs로 아래 configs를 맞춘다. 복제 수는 만들 때만 적용된다(실제 값은 health queue 항목).
     * unclean leader election은 기본값과 같지만 명시한다: 뒤처진 복사본이 대표가 되면 ACK한 레코드가 사라진다.
     */
    @Bean
    NewTopic logsTopic(PipelineProperties props) {
        if (props.concurrency() > props.partitions()) {
            log.warn("oht.pipeline.concurrency={} > partitions={}: {} consumer(s) will stay idle",
                    props.concurrency(), props.partitions(), props.concurrency() - props.partitions());
        }
        return TopicBuilder.name(props.topic())
                .partitions(props.partitions())
                .replicas(props.replicationFactor())
                .configs(Map.of(
                        TopicConfig.MAX_MESSAGE_BYTES_CONFIG, String.valueOf(props.maxMessageBytes()),
                        TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, String.valueOf(props.minInsyncReplicas()),
                        TopicConfig.RETENTION_MS_CONFIG, String.valueOf(props.retention().toMillis()),
                        TopicConfig.RETENTION_BYTES_CONFIG, String.valueOf(props.retentionBytes()),
                        TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, "false"))
                .build();
    }

    /**
     * 저장 · 격리 실패는 같은 묶음을 {@code retryInterval}마다 <b>횟수 제한 없이</b> 다시 시도한다. 시도 중에는 offset이
     * 넘어가지 않는다. 기본 설정(10회 뒤 로그만 남기고 건너뛰고 commit)을 쓰지 않는 이유다.
     * 격리가 꺼져 있을 때 해석할 수 없는 레코드는 다시 시도해도 소용없으므로 컨테이너를 멈춘다(건너뛰지도 commit하지도 않는다).
     * Boot가 이 bean을 리스너 컨테이너 팩토리에 연결한다.
     *
     * <p>재시도 중 재배정(BUF-303 확인): 재시도 중 새로 받은 파티션도 Fallback 처리기가 다시 일시정지하므로 그 사이 poll이
     * 레코드를 가져가 건너뛰는 일이 없다(CommonDelegatingErrorHandler → DefaultErrorHandler → Fallback으로 위임된다).
     */
    @Bean
    CommonErrorHandler pipelineErrorHandler(PipelineProperties props) {
        DefaultErrorHandler retryForever = new DefaultErrorHandler(
                new FixedBackOff(props.retryInterval().toMillis(), FixedBackOff.UNLIMITED_ATTEMPTS));
        CommonDelegatingErrorHandler handler = new CommonDelegatingErrorHandler(retryForever);
        handler.setCauseChainTraversing(true);
        handler.addDelegate(UnrecoverableRecordException.class, new CommonContainerStoppingErrorHandler());
        return handler;
    }
}
