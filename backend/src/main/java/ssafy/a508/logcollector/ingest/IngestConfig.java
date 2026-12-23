package ssafy.a508.logcollector.ingest;

import java.util.List;
import java.util.Map;

import org.apache.kafka.common.config.TopicConfig;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;

import io.micrometer.core.instrument.MeterRegistry;

import ssafy.a508.logcollector.pipeline.PipelineProperties;
import ssafy.a508.logcollector.role.IngestRole;

import tools.jackson.databind.ObjectMapper;

@Configuration(proxyBeanMethods = false)
@IngestRole
@EnableConfigurationProperties({IngestProperties.class, LiveTapProperties.class})
class IngestConfig {

    // 본문 해석 방식(SRV-211). 받을 Content-Encoding을 늘리려면 구현체 빈을 하나 더 둔다.
    @Bean
    IdentityBodyDecoder identityBodyDecoder() {
        return new IdentityBodyDecoder();
    }

    @Bean
    GzipBodyDecoder gzipBodyDecoder() {
        return new GzipBodyDecoder();
    }

    @Bean
    RequestBodyReader requestBodyReader(IngestProperties props, List<RequestBodyDecoder> decoders) {
        return new RequestBodyReader(props.maxBodyBytes(), props.maxInflatedBytes(), decoders);
    }

    @Bean
    AdmissionLimiter admissionLimiter(IngestProperties props, MeterRegistry meters) {
        return new AdmissionLimiter(props.maxConcurrentRequests(), props.maxInFlightBytes(), meters);
    }

    @Bean
    SourcePath sourcePath(IngestProperties props) {
        return new SourcePath(props.sourceRoot());
    }

    @Bean
    EnvelopeReader envelopeReader(ObjectMapper mapper, SourcePath sourcePath, IngestProperties props) {
        return new EnvelopeReader(mapper, sourcePath, props.maxRawBytes());
    }

    @Bean
    LogEventFactory logEventFactory(ObjectMapper mapper) {
        return new LogEventFactory(new NormalizedLineParser(mapper));
    }

    @Bean
    LogPublisher logPublisher(KafkaTemplate<String, String> kafka, ObjectMapper mapper,
                              PipelineProperties pipeline, IngestProperties props, LiveTap liveTap) {
        return new LogPublisher(kafka, mapper, pipeline.topic(), props.publishTimeout(), liveTap);
    }

    // SRV-215 위치 전용 토픽 복사(결정 0028). 꺼져 있으면 아무것도 보내지 않는 빈이다.
    @Bean(destroyMethod = "close")
    LiveTap liveTap(LiveTapProperties tap, PipelineProperties pipeline, KafkaProperties kafka, ObjectMapper mapper,
                    MeterRegistry meters) {
        return LiveTap.create(tap, pipeline.topic(), kafka.buildProducerProperties(), mapper, meters);
    }

    /**
     * 위치 전용 토픽. 쓰는 쪽(ingest)이 만든다. 사본이라 보존은 짧게, 복제 · min.insync · 메시지 상한은 원래 토픽을 따른다.
     * 보존은 세그먼트 단위로 지워지므로 segment.ms를 보존보다 짧게 준다. 꺼져 있으면 만들지 않는다.
     */
    @Bean
    KafkaAdmin.NewTopics liveTopic(LiveTapProperties tap, PipelineProperties pipeline) {
        if (!tap.enabled()) {
            return new KafkaAdmin.NewTopics();
        }
        return new KafkaAdmin.NewTopics(TopicBuilder.name(tap.topic())
                .partitions(tap.partitions())
                .replicas(pipeline.replicationFactor())
                .configs(Map.of(
                        TopicConfig.MAX_MESSAGE_BYTES_CONFIG, String.valueOf(pipeline.maxMessageBytes()),
                        TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, String.valueOf(pipeline.minInsyncReplicas()),
                        TopicConfig.RETENTION_MS_CONFIG, String.valueOf(tap.retention().toMillis()),
                        TopicConfig.SEGMENT_MS_CONFIG, String.valueOf(tap.segment().toMillis()),
                        TopicConfig.RETENTION_BYTES_CONFIG, "-1",
                        TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, "false"))
                .build());
    }
}
