package ssafy.a508.logcollector.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;

class StorePropertiesTest {

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(StoreProperties.class)
    static class Bound {
    }

    private final ApplicationContextRunner runner = new ApplicationContextRunner().withUserConfiguration(Bound.class);

    @Test
    @DisplayName("기본값: insert-timeout 30초, 저장 client 연결 5초, socket 비활성 20초")
    void 기본값() {
        runner.run(c -> {
            StoreProperties.Clickhouse ch = c.getBean(StoreProperties.class).clickhouse();
            assertThat(ch.insertTimeout()).isEqualTo(Duration.ofSeconds(30));
            assertThat(ch.queryTimeout()).isEqualTo(Duration.ofSeconds(10));
            assertThat(ch.queryMaxMemoryBytes()).isEqualTo(268435456L);
            assertThat(ch.queryMaxThreads()).isEqualTo(2);
            assertThat(ch.queryMaxRetries()).isEqualTo(3);
            assertThat(ch.insertConnectTimeout()).isEqualTo(Duration.ofSeconds(5));
            assertThat(ch.insertSocketTimeout()).isEqualTo(Duration.ofSeconds(20));
            assertThat(ch.insertConcurrency()).isNull();
            assertThat(ch.insertFormat()).isEqualTo(StoreProperties.Clickhouse.InsertFormat.JSON_EACH_ROW);
        });
    }

    @Test
    void 저장_전송_형식_선택() {
        runner.withPropertyValues("oht.store.clickhouse.insert-format=ROW_BINARY").run(c ->
                assertThat(c.getBean(StoreProperties.class).clickhouse().insertFormat())
                        .isEqualTo(StoreProperties.Clickhouse.InsertFormat.ROW_BINARY));
        runner.withPropertyValues("oht.store.clickhouse.insert-format=unknown").run(c ->
                assertThat(c.getStartupFailure()).isNotNull());
    }

    @Test
    void 저장_동시성_독립_바인딩() {
        runner.withPropertyValues("oht.store.clickhouse.insert-concurrency=4").run(c ->
                assertThat(c.getBean(StoreProperties.class).clickhouse().insertConcurrency()).isEqualTo(4));
        for (int invalid : new int[]{0, -1}) {
            runner.withPropertyValues("oht.store.clickhouse.insert-concurrency=" + invalid)
                    .run(c -> assertThat(c.getStartupFailure()).isNotNull());
        }
    }

    @Test
    @DisplayName("조회 실측 한도는 저장 전용 client 제한과 독립적으로 설정한다")
    void 조회_한도_바인딩() {
        runner.withPropertyValues("oht.store.clickhouse.query-max-memory-bytes=1073741824",
                "oht.store.clickhouse.query-max-threads=4", "oht.store.clickhouse.query-max-retries=0",
                "oht.store.clickhouse.query-timeout=60s").run(c -> {
            var ch = c.getBean(StoreProperties.class).clickhouse();
            assertThat(ch.queryMaxMemoryBytes()).isEqualTo(1073741824L);
            assertThat(ch.queryMaxThreads()).isEqualTo(4);
            assertThat(ch.queryMaxRetries()).isZero();
            assertThat(ch.queryTimeout()).isEqualTo(Duration.ofSeconds(60));
            assertThat(ch.insertTimeout()).isEqualTo(Duration.ofSeconds(30));
            assertThat(ch.insertSocketTimeout()).isEqualTo(Duration.ofSeconds(20));
        });
    }

    @Test
    @DisplayName("무제한 메모리·스레드 및 음수 재시도 설정을 거부한다")
    void 조회_한도_검증() {
        for (String property : new String[]{"query-max-memory-bytes=0", "query-max-threads=0",
                "query-max-retries=-1", "query-timeout=0s"}) {
            runner.withPropertyValues("oht.store.clickhouse." + property)
                    .run(c -> assertThat(c.getStartupFailure()).isNotNull());
        }
    }

    @Test
    @DisplayName("socket 비활성 상한을 비워 두면 min(20초, insert-timeout)")
    void 짧은_caller() {
        runner.withPropertyValues("oht.store.clickhouse.insert-timeout=3s").run(c -> assertThat(
                c.getBean(StoreProperties.class).clickhouse().insertSocketTimeout()).isEqualTo(Duration.ofSeconds(3)));
    }

    @Test
    @DisplayName("socket 비활성 상한을 insert-timeout보다 크게 주면 시작을 거부한다")
    void socket_초과() {
        runner.withPropertyValues("oht.store.clickhouse.insert-timeout=10s",
                        "oht.store.clickhouse.insert-socket-timeout=11s")
                .run(c -> assertThat(c.getStartupFailure()).rootCause()
                        .hasMessage("oht.store.clickhouse.insert-socket-timeout must not exceed insert-timeout"));
    }

    @Test
    @DisplayName("0 이하 시간은 시작을 거부한다")
    void 양수() {
        runner.withPropertyValues("oht.store.clickhouse.insert-timeout=0s")
                .run(c -> assertThat(c.getStartupFailure()).rootCause()
                        .hasMessage("oht.store.clickhouse.insert-timeout must be positive"));
        runner.withPropertyValues("oht.store.clickhouse.insert-connect-timeout=0s")
                .run(c -> assertThat(c.getStartupFailure()).rootCause()
                        .hasMessage("oht.store.clickhouse.insert-connect-timeout must be positive"));
        runner.withPropertyValues("oht.store.clickhouse.insert-socket-timeout=-1s")
                .run(c -> assertThat(c.getStartupFailure()).rootCause()
                        .hasMessage("oht.store.clickhouse.insert-socket-timeout must be positive"));
    }

    @Test
    @DisplayName("SRV-212 이전 7개 값 생성자는 그대로 쓸 수 있고 저장 client 값은 기본 규칙을 따른다")
    void 기존_생성자() {
        var ch = new StoreProperties.Clickhouse("http://x", "u", "p", "oht", "logs", Duration.ofSeconds(1),
                Duration.ofSeconds(1));
        assertThat(ch.insertConnectTimeout()).isEqualTo(Duration.ofSeconds(5));
        assertThat(ch.insertSocketTimeout()).isEqualTo(Duration.ofSeconds(1));
        assertThatThrownBy(() -> new StoreProperties.Clickhouse("http://x", "u", "p", "oht", "logs", Duration.ZERO,
                Duration.ofSeconds(1))).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("insert-timeout + 연결 상한이 max.poll.interval 이상이면 경고만 한다(시작은 막지 않는다)")
    void poll_간격_경고() {
        var ch = new StoreProperties.Clickhouse("http://x", "u", "p", "oht", "logs", Duration.ofSeconds(30),
                Duration.ofSeconds(1));
        assertThat(StoreWriterConfig.warnIfNearPollInterval(ch, Duration.ofMinutes(5))).isFalse();
        assertThat(StoreWriterConfig.warnIfNearPollInterval(ch, Duration.ofSeconds(35))).isTrue();
    }
}
