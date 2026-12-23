package ssafy.a508.logcollector.live;

import java.time.Clock;
import java.time.Duration;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import io.micrometer.core.instrument.MeterRegistry;
import tools.jackson.databind.ObjectMapper;

import ssafy.a508.logcollector.map.MapService;
import ssafy.a508.logcollector.pipeline.RecordDecoder;
import ssafy.a508.logcollector.role.ApiRole;

/**
 * DSH-516 실시간 위치 API 구성(api · all 역할). Kafka 자동 구성과 무관하게 소비자를 직접 만들므로 api 단독 프로필의
 * {@code KafkaAutoConfiguration} 제외는 그대로다(기존 역할 그래프 시험 유지).
 *
 * <p>D1(go 정리 기준)의 링크 길이는 같은 역할의 레일 맵({@link MapService}, DSH-514)에서 30초마다 확인해 읽는다. 맵이 설정되지 않았으면
 * 대안 규칙("remainMm가 있으면")을 쓴다.
 */
@Configuration(proxyBeanMethods = false)
@ApiRole
@EnableConfigurationProperties(LiveProperties.class)
class LiveConfig {

    @Bean
    LiveHub liveHub(LiveProperties props, ObjectMapper mapper, Clock clock, MeterRegistry meters,
                    ObjectProvider<MapService> maps) {
        MapService map = maps.getIfAvailable();
        LinkLengths links = map == null ? LinkLengths.NONE : new MapLinkLengths(map, clock, Duration.ofSeconds(30));
        return new LiveHub(new LiveState(new LiveNormalizer(mapper), props, links), props, mapper, clock, meters);
    }

    @Bean
    LiveKafkaSource liveKafkaSource(LiveProperties props, LiveHub hub, ObjectMapper mapper, Clock clock) {
        return new LiveKafkaSource(props, hub, new RecordDecoder(mapper), clock);
    }
}
