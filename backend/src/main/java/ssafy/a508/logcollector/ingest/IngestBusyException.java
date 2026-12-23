package ssafy.a508.logcollector.ingest;

/**
 * 유입 상한({@link AdmissionLimiter})을 넘어 Kafka 발행 전에 거절한다 → 503 INGEST_BUSY. 발행 전이라 에이전트가
 * 다시 보내도 중복이 생기지 않는다. 메시지에는 어떤 상한인지만 쓴다.
 */
public class IngestBusyException extends RuntimeException {

    public IngestBusyException(String message) {
        super(message);
    }
}
