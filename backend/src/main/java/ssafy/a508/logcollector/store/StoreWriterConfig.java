package ssafy.a508.logcollector.store;

import java.time.Duration;
import java.time.temporal.ChronoUnit;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import com.clickhouse.client.api.Client;

import ssafy.a508.logcollector.role.StoreRole;

/**
 * 저장 워커 전용 ClickHouse client(SRV-212). 조회 · health용 {@code clickHouseClient}({@link StoreConfig})는 그대로 둔다.
 *
 * <ul>
 *   <li>{@code defaultCandidate=false}: 이름 없이 Client를 받는 곳(LogReader · health)은 지금처럼 {@code clickHouseClient}를
 *       받는다. 이 bean은 {@link LogWriter}가 {@code @Qualifier}로 이름을 지정할 때만 주입된다.</li>
 *   <li>client 내부 재시도 0회: client-v2 0.10.0의 기본은 3회다. 재시도는 Kafka 오류 처리기가 같은 묶음 단위로만 한다.</li>
 *   <li>동기 실행(client-v2 기본값을 명시): {@code client.insert}는 요청 · 응답 읽기 · 응답 정리를 모두 마친 뒤 이미 끝난
 *       Future를 돌려준다. 그래서 반환된 Future를 기다리는 것만으로는 대기를 제한할 수 없다. {@link LogWriter}가 이
 *       호출을 전용 작업 스레드에서 하고 {@code insert-timeout}(caller deadline)까지만 기다린 뒤 취소를 요청한다.</li>
 *   <li>{@code insert-connect-timeout}(연결 · 풀 대기)과 {@code insert-socket-timeout}(socket 비활성)은 그 안의 개별
 *       단계 상한이다. 작은 응답 조각이 계속 오면 socket 비활성 상한에 걸리지 않으므로 전체 상한은 caller deadline이다.
 *       client가 포기해도 서버의 INSERT가 끝까지 실행될 수 있다(서버 취소 보장 없음).</li>
 * </ul>
 * 만들 때 접속하지 않는다(DB가 없어도 컨텍스트는 뜬다). 종료 순서: LogWriter가 이 bean에 의존하므로 LogWriter가 먼저 닫혀
 * 작업 스레드를 정리한 뒤 이 client가 닫힌다.
 */
@Configuration(proxyBeanMethods = false)
@StoreRole
class StoreWriterConfig {

    static final String INSERT_CLIENT = "storeInsertClient";
    /** Kafka consumer 기본값(application.yaml에서 바꾸지 않는다). */
    static final long DEFAULT_MAX_POLL_INTERVAL_MS = 300_000;

    private static final Logger log = LoggerFactory.getLogger(StoreWriterConfig.class);

    @Bean(name = INSERT_CLIENT, destroyMethod = "close", defaultCandidate = false)
    Client storeInsertClient(StoreProperties props, KafkaProperties kafka) {
        StoreProperties.Clickhouse ch = props.clickhouse();
        warnIfNearPollInterval(ch, maxPollInterval(kafka));
        return buildInsertClient(ch);
    }

    static Client buildInsertClient(StoreProperties.Clickhouse ch) {
        return new Client.Builder()
                .addEndpoint(ch.url())
                .setUsername(ch.user())
                .setPassword(ch.password())
                .setDefaultDatabase(ch.database())
                .setConnectTimeout(ch.insertConnectTimeout().toMillis(), ChronoUnit.MILLIS)
                .setConnectionRequestTimeout(ch.insertConnectTimeout().toMillis(), ChronoUnit.MILLIS)
                .setSocketTimeout(ch.insertSocketTimeout().toMillis(), ChronoUnit.MILLIS)
                .setMaxRetries(0)
                .useAsyncRequests(false)
                .build();
    }

    /**
     * 한 poll의 처리(해석 + INSERT 한 번)가 max.poll.interval 안에 끝나야 그룹에서 빠지지 않는다. INSERT 대기는
     * caller deadline(insert-timeout)이 묶는다. 넘을 수 있는 조합이면 경고만 남긴다(시작을 막거나 consumer 설정을 바꾸지 않는다).
     */
    static boolean warnIfNearPollInterval(StoreProperties.Clickhouse ch, Duration maxPollInterval) {
        Duration worstInsert = ch.insertTimeout().plus(ch.insertConnectTimeout());
        if (worstInsert.compareTo(maxPollInterval) < 0) {
            return false;
        }
        log.warn("oht.store.clickhouse.insert-timeout + insert-connect-timeout ({} ms) is not shorter than "
                + "max.poll.interval.ms ({} ms): a slow insert may trigger a consumer group rebalance",
                worstInsert.toMillis(), maxPollInterval.toMillis());
        return true;
    }

    static Duration maxPollInterval(KafkaProperties kafka) {
        Object v = kafka.buildConsumerProperties().get(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG);
        if (v == null) {
            return Duration.ofMillis(DEFAULT_MAX_POLL_INTERVAL_MS);
        }
        try {
            return Duration.ofMillis(Long.parseLong(String.valueOf(v)));
        } catch (NumberFormatException e) {
            return Duration.ofMillis(DEFAULT_MAX_POLL_INTERVAL_MS);
        }
    }
}
