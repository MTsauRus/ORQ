package ssafy.a508.logcollector.cache;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Clock;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

/** DSH-530 조회 캐시 구성: 조회 역할에만 등록되고, redis 는 구현이 없어 시작을 거절한다. */
class QueryCacheConfigTest {

    final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withUserConfiguration(QueryCacheConfig.class)
            .withBean(Clock.class, Clock::systemUTC)
            .withBean(MeterRegistry.class, SimpleMeterRegistry::new);

    @Test
    void 기본은_메모리_캐시() {
        runner.withInitializer(c -> c.getEnvironment().setActiveProfiles("api"))
                .run(c -> {
                    assertThat(c).hasSingleBean(QueryCache.class);
                    assertThat(c.getBean(QueryCache.class)).isInstanceOf(InMemoryQueryCache.class);
                    assertThat(c.getBean(QueryCacheProperties.class).maxEntries()).isEqualTo(1000);
                });
    }

    @Test
    void 조회_역할이_아니면_등록하지_않는다() {
        runner.withInitializer(c -> c.getEnvironment().setActiveProfiles("store"))
                .run(c -> assertThat(c).doesNotHaveBean(QueryCache.class));
    }

    @Test
    void redis는_구현이_없어_시작을_거절한다() {
        runner.withInitializer(c -> c.getEnvironment().setActiveProfiles("api"))
                .withPropertyValues("oht.cache.type=redis")
                .run(c -> assertThat(c.getStartupFailure()).rootCause()
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("oht.cache.type=redis is not available yet"));
    }

    @Test
    void 항목_수_상한은_1_이상() {
        runner.withInitializer(c -> c.getEnvironment().setActiveProfiles("all"))
                .withPropertyValues("oht.cache.max-entries=0")
                .run(c -> assertThat(c.getStartupFailure()).rootCause()
                        .hasMessage("oht.cache.max-entries must be at least 1"));
    }
}
