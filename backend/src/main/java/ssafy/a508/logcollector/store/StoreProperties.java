package ssafy.a508.logcollector.store;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("oht.store")
public record StoreProperties(@DefaultValue Clickhouse clickhouse) {

    /**
     * @param insertTimeout        배치 INSERT 한 번의 전체 대기 상한(caller deadline: 직렬화 · 연결 · 전송 · 응답 읽기 · 응답 정리
     *                             포함). 넘으면 실패로 보고 취소를 요청한 뒤 같은 배치를 다시 시도한다. 조회 client의 socket
     *                             timeout은 이 값과 queryTimeout+5초 중 큰 값이다
     * @param insertConnectTimeout 저장 전용 client의 연결 수립 · 연결 풀 대기 상한(SRV-212)
     * @param insertSocketTimeout  저장 전용 client의 socket 비활성 상한(SRV-212). 지정하지 않으면 20초와 insertTimeout 중 작은
     *                             값이다. 지정하면 insertTimeout 이하여야 한다. 응답 조각이 이보다 짧은 간격으로 계속 오면 걸리지
     *                             않으므로 전체 상한은 insertTimeout이다
     */
    public record Clickhouse(
            @DefaultValue("http://localhost:18123") String url,
            @DefaultValue("oht") String user,
            @DefaultValue("oht_local_dev") String password,
            @DefaultValue("oht") String database,
            @DefaultValue("logs_v2") String table,
            @DefaultValue("30s") Duration insertTimeout,
            @DefaultValue("10s") Duration queryTimeout,
            @DefaultValue("5s") Duration insertConnectTimeout,
            Duration insertSocketTimeout,
            @DefaultValue("268435456") long queryMaxMemoryBytes,
            @DefaultValue("2") int queryMaxThreads,
            @DefaultValue("3") int queryMaxRetries,
            Integer insertConcurrency,
            @DefaultValue("JSON_EACH_ROW") InsertFormat insertFormat) {

        public enum InsertFormat { JSON_EACH_ROW, ROW_BINARY }

        static final Duration DEFAULT_INSERT_SOCKET_TIMEOUT = Duration.ofSeconds(20);

        @ConstructorBinding
        public Clickhouse {
            require(queryTimeout != null && queryTimeout.isPositive(), "query-timeout must be positive");
            require(queryMaxMemoryBytes > 0, "query-max-memory-bytes must be positive");
            require(queryMaxThreads > 0, "query-max-threads must be positive");
            require(queryMaxRetries >= 0, "query-max-retries must not be negative");
            require(insertConcurrency == null || insertConcurrency > 0,
                    "insert-concurrency must be positive when specified");
            require(insertFormat != null, "insert-format must be specified");
            require(insertTimeout != null && insertTimeout.isPositive(), "insert-timeout must be positive");
            require(insertConnectTimeout != null && insertConnectTimeout.isPositive(),
                    "insert-connect-timeout must be positive");
            if (insertSocketTimeout == null) {
                insertSocketTimeout = min(DEFAULT_INSERT_SOCKET_TIMEOUT, insertTimeout);
            }
            require(insertSocketTimeout.isPositive(), "insert-socket-timeout must be positive");
            require(insertSocketTimeout.compareTo(insertTimeout) <= 0,
                    "insert-socket-timeout must not exceed insert-timeout");
        }

        /** 기존 동시성 선택 생성자는 JSONEachRow 전송을 유지한다. */
        public Clickhouse(String url, String user, String password, String database, String table,
                          Duration insertTimeout, Duration queryTimeout, Duration insertConnectTimeout,
                          Duration insertSocketTimeout, long queryMaxMemoryBytes, int queryMaxThreads,
                          int queryMaxRetries, Integer insertConcurrency) {
            this(url, user, password, database, table, insertTimeout, queryTimeout, insertConnectTimeout,
                    insertSocketTimeout, queryMaxMemoryBytes, queryMaxThreads, queryMaxRetries, insertConcurrency,
                    InsertFormat.JSON_EACH_ROW);
        }

        /** 미지정 시 기존 consumer 수와 즉시 입장 거절 동작을 유지한다. */
        public Clickhouse(String url, String user, String password, String database, String table,
                          Duration insertTimeout, Duration queryTimeout, Duration insertConnectTimeout,
                          Duration insertSocketTimeout, long queryMaxMemoryBytes, int queryMaxThreads,
                          int queryMaxRetries) {
            this(url, user, password, database, table, insertTimeout, queryTimeout, insertConnectTimeout,
                    insertSocketTimeout, queryMaxMemoryBytes, queryMaxThreads, queryMaxRetries, null);
        }

        /** SRV-212 이전의 7개 값. 저장 전용 client는 연결 5초, socket 비활성 min(20초, insertTimeout)을 쓴다. */
        public Clickhouse(String url, String user, String password, String database, String table,
                          Duration insertTimeout, Duration queryTimeout) {
            this(url, user, password, database, table, insertTimeout, queryTimeout, Duration.ofSeconds(5), null);
        }

        /** 기존 생성자의 조회 한도(256 MiB, 2 threads, 최대 재시도 3회)를 유지한다. */
        public Clickhouse(String url, String user, String password, String database, String table,
                          Duration insertTimeout, Duration queryTimeout, Duration insertConnectTimeout,
                          Duration insertSocketTimeout) {
            this(url, user, password, database, table, insertTimeout, queryTimeout, insertConnectTimeout,
                    insertSocketTimeout, 268435456L, 2, 3);
        }

        private static Duration min(Duration a, Duration b) {
            return a.compareTo(b) <= 0 ? a : b;
        }

        private static void require(boolean ok, String message) {
            if (!ok) {
                throw new IllegalArgumentException("oht.store.clickhouse." + message);
            }
        }
    }
}
