package ssafy.a508.logcollector.cache;

import java.time.Clock;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import io.micrometer.core.instrument.MeterRegistry;

import ssafy.a508.logcollector.role.ApiRole;

/**
 * DSH-530 조회 캐시 구성(api · all 역할 — 조회를 받는 역할만).
 *
 * <p>Redis로 바꿀 때: {@code RedisQueryCache implements QueryCache}를 만들고 아래 REDIS 분기에서 돌려준다.
 * 값은 {@link CacheType#type()}으로 Jackson 직렬화하고 ttl은 Redis 만료(PX)로, 같은 키 동시 적재는 SET NX 잠금 키 + 결과 대기로,
 * 실패 캐시는 실패 표지(예외 종류 · 메시지)를 담아 다시 던지는 식으로 {@link QueryCache}의 약속을 지킨다.
 * Redis 의존성 · 접속 설정도 그때 함께 넣는다.
 */
@Configuration(proxyBeanMethods = false)
@ApiRole
@EnableConfigurationProperties(QueryCacheProperties.class)
class QueryCacheConfig {

    @Bean
    QueryCache queryCache(QueryCacheProperties props, Clock clock, MeterRegistry meters) {
        return switch (props.type()) {
            case MEMORY -> new InMemoryQueryCache(clock, props.maxEntries(), props.maxBytes().toBytes(), meters);
            case REDIS -> throw new IllegalStateException("oht.cache.type=redis is not available yet: "
                    + "the Redis query cache implementation is not included in this build. Use oht.cache.type=memory");
        };
    }
}
