package ssafy.a508.logcollector.ingest;

import org.springframework.http.HttpStatus;

/**
 * 요청 전체를 Kafka 발행 전에 거절한다(400 · 413 · 415). SRV-201에서 400 MALFORMED_ENCODING(gzip 손상)과
 * 413 INFLATED_TOO_LARGE(해제 후 상한)가 더해졌다.
 * 메시지는 응답 body와 에이전트 로그로 나가므로 원문 내용을 넣지 않는다. 줄 번호 · 필드 이름만 쓴다.
 */
public class IngestRejectedException extends RuntimeException {

    private final HttpStatus status;
    private final String code;

    public IngestRejectedException(HttpStatus status, String code, String message) {
        super(message);
        this.status = status;
        this.code = code;
    }

    public static IngestRejectedException badEnvelope(int line, String reason) {
        return new IngestRejectedException(HttpStatus.BAD_REQUEST, "INVALID_ENVELOPE", "line " + line + ": " + reason);
    }

    public HttpStatus status() {
        return status;
    }

    public String code() {
        return code;
    }
}
