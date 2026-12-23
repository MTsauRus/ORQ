package ssafy.a508.logcollector.pipeline;

/**
 * 다시 시도해도 성공할 수 없는 Kafka 레코드(봉투 결함, {@link RecordDecoder.DefectReason}) — 격리가 꺼져 있을 때만 던진다.
 * 건너뛰지 않는다: 컨테이너를 멈추고 offset을 commit하지 않은 채 health DOWN으로 드러낸다. 격리가 켜져 있으면 이 대신
 * 격리 토픽에 쓰고 진행한다(BUF-303).
 */
public class UnrecoverableRecordException extends RuntimeException {

    public UnrecoverableRecordException(String message) {
        super(message, null, false, false);
    }
}
