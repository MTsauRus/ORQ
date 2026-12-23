package ssafy.a508.logcollector.ingest;

import java.time.Instant;

/**
 * 에이전트가 보낸 한 줄의 수집 메타데이터와 원문. 검증을 통과한 값만 담는다.
 *
 * @param source      실행 폴더부터의 상대 경로(정리 후)
 * @param offset      파일 안 줄 시작 byte 위치(Fluent Bit 5.1.4 Tail Offset_Key로 확인)
 * @param collectedAt 에이전트가 줄을 읽은 시각
 * @param raw         원본 한 줄(줄 구분자 제외)
 */
public record LogEnvelope(String deviceId, String source, long offset, Instant collectedAt, String raw) {
}
