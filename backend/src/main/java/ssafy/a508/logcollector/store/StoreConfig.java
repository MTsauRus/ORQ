package ssafy.a508.logcollector.store;

import java.time.temporal.ChronoUnit;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.ClientFaultCause;

@Configuration(proxyBeanMethods = false)
@Profile({"store", "api", "all"})
@EnableConfigurationProperties(StoreProperties.class)
class StoreConfig {

    /**
     * 조회 재시도 대상. client-v2 기본값은 여기에 {@code ServerRetryable}을 더해 시간 초과(159) · 메모리 초과(241)도 다시 보낸다.
     * 같은 조회를 다시 해도 같은 상한에 걸리므로 응답만 늦어지고 DB 부하가 늘었다. 서버가 답하지 못한 연결 단계 실패만 다시 보낸다.
     */
    static final ClientFaultCause[] QUERY_RETRY_CAUSES = {
            ClientFaultCause.NoHttpResponse, ClientFaultCause.ConnectTimeout, ClientFaultCause.ConnectionRequestTimeout};

    /** HTTP 클라이언트. 만들 때 접속하지 않으므로 DB가 없어도 컨텍스트는 뜬다. */
    @Bean(destroyMethod = "close")
    Client clickHouseClient(StoreProperties props) {
        return buildQueryClient(props.clickhouse());
    }

    static Client buildQueryClient(StoreProperties.Clickhouse ch) {
        return new Client.Builder()
                .addEndpoint(ch.url())
                .setUsername(ch.user())
                .setPassword(ch.password())
                .setDefaultDatabase(ch.database())
                .setConnectTimeout(5, ChronoUnit.SECONDS)
                .setSocketTimeout(Math.max(ch.insertTimeout().toMillis(), ch.queryTimeout().toMillis() + 5000),
                        ChronoUnit.MILLIS)
                .setMaxRetries(ch.queryMaxRetries())
                .retryOnFailures(QUERY_RETRY_CAUSES)
                .build();
    }
}
