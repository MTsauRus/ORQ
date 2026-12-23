package ssafy.a508.logcollector.pipeline;

/**
 * 격리 레코드를 Kafka에 쓰지 못했다(ACK 없음 · 시간 초과). 다시 시도할 수 있는 실패다: 오류 처리기가 저장 실패처럼 같은 묶음을
 * 무한 재시도하고, 그동안 원래 자리의 offset을 commit하지 않는다. 메시지에는 예외 종류만 넣는다.
 */
public class QuarantineException extends RuntimeException {

    public QuarantineException(String message) {
        super(message, null, false, false);
    }
}
