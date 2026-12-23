package ssafy.a508.logcollector.store;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;

import org.junit.jupiter.api.Test;

import com.clickhouse.client.api.Client;

/** DSH-508: 조회 client는 서버가 답한 시간 초과 · 메모리 초과를 다시 보내지 않는다(연결 단계 실패만 재시도). */
class StoreConfigTest {

    @Test void queryClientRetriesOnlyConnectionFailures() {
        try (Client client = StoreConfig.buildQueryClient(new StoreProperties.Clickhouse(
                "http://localhost:8123", "u", "p", "oht", "logs_v2", Duration.ofSeconds(30), Duration.ofSeconds(10)))) {
            String causes = client.getConfiguration().get("client_retry_on_failures");
            assertThat(causes).contains("NoHttpResponse", "ConnectTimeout", "ConnectionRequestTimeout")
                    .doesNotContain("ServerRetryable", "SocketTimeout");
            assertThat(client.getConfiguration().get("retry")).isEqualTo("3");
        }
    }
}
