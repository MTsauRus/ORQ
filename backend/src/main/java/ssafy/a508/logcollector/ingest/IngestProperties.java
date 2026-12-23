package ssafy.a508.logcollector.ingest;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * 수집 API 한계값. 성능 튜닝값이 아니라 설계 초기값이다(SRV-201 값은 부하 시험 전, QA-901/906에서 확정).
 *
 * <p>상한은 JVM 하나 기준이다. ingest 역할이 N대면 전체 상한은 N배다. ingest 역할(힙 384 MiB)은
 * {@code application-ingest.yaml}에서 대기 바이트를 작게 덮어쓴다.
 *
 * @param sourceRoot            에이전트 컨테이너의 로그 mount 위치. source는 이 아래 실행 폴더부터의 상대 경로가 된다.
 * @param maxBodyBytes          요청 body 전송 바이트 상한(압축 상태 그대로, 넘으면 413 BODY_TOO_LARGE).
 *                              LB {@code client_max_body_size 8m}과 같게 둔다
 * @param maxRawBytes           원문 한 줄 상한(UTF-8 byte, 넘으면 413)
 * @param publishTimeout        요청 하나의 모든 Kafka 발행 ACK를 기다리는 시간(넘으면 503)
 * @param maxInflatedBytes      gzip 해제 후 바이트 상한(넘으면 413 INFLATED_TOO_LARGE). 전송 상한과 같은 8 MiB라
 *                              압축 여부와 상관없이 요청 1건은 NDJSON 최대 8 MiB다
 * @param maxConcurrentRequests 동시에 처리하는 수집 요청 수(넘으면 503 INGEST_BUSY)
 * @param maxInFlightBytes      처리 중인 요청의 해제 후 본문 합(넘으면 503 INGEST_BUSY). 요청 1건이 이 값의 약 4배
 *                              힙을 쓴다고 보고 정했다. 요청 하나가 혼자서도 못 들어오는 값이면 영원히 503이므로
 *                              전송·해제 후 상한보다 작게 줄 수 없다(아래)
 */
@ConfigurationProperties("oht.ingest")
public record IngestProperties(
        @DefaultValue("/logs") String sourceRoot,
        @DefaultValue("8388608") int maxBodyBytes,
        @DefaultValue("262144") int maxRawBytes,
        @DefaultValue("20s") Duration publishTimeout,
        @DefaultValue("8388608") int maxInflatedBytes,
        @DefaultValue("64") int maxConcurrentRequests,
        @DefaultValue("67108864") long maxInFlightBytes) {

    public IngestProperties {
        require(maxBodyBytes > 0, "max-body-bytes must be positive");
        require(maxRawBytes > 0, "max-raw-bytes must be positive");
        require(maxInflatedBytes > 0, "max-inflated-bytes must be positive");
        require(maxConcurrentRequests >= 1, "max-concurrent-requests must be >= 1");
        require(maxInFlightBytes >= Math.max(maxBodyBytes, maxInflatedBytes),
                "max-in-flight-bytes must be >= max-body-bytes and max-inflated-bytes "
                        + "(a single largest request would otherwise be rejected forever)");
    }

    private static void require(boolean ok, String message) {
        if (!ok) {
            throw new IllegalArgumentException("oht.ingest." + message);
        }
    }
}
