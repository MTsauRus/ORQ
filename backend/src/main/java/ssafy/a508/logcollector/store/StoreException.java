package ssafy.a508.logcollector.store;

import com.clickhouse.client.api.ServerException;

/**
 * ClickHouse 접근 실패. 원인 예외를 붙이지 않는다: 서버 오류 메시지에 입력 행 일부가 섞일 수 있고,
 * 이 예외는 Kafka 오류 처리기 · 컨테이너 로그로 그대로 출력되기 때문이다. 서버 오류 코드와 예외 종류만 남긴다.
 */
public class StoreException extends RuntimeException {

    /** 원인 사슬에서 처음 만난 ClickHouse 서버 오류 코드(없으면 0). DSH-525 집계가 시간 · 메모리 초과를 구분한다. */
    private final int serverCode;

    public StoreException(String message) {
        this(message, 0);
    }

    StoreException(String message, int serverCode) {
        super(message, null, false, false);
        this.serverCode = serverCode;
    }

    public static StoreException of(String action, Throwable t) {
        return new StoreException(action + " failed: " + describe(t), serverCode(t));
    }

    public int serverCode() {
        return serverCode;
    }

    static int serverCode(Throwable t) {
        for (int depth = 0; t != null && depth < 4; depth++, t = t.getCause()) {
            if (t instanceof ServerException se) {
                return se.getCode();
            }
        }
        return 0;
    }

    static String describe(Throwable t) {
        StringBuilder sb = new StringBuilder();
        for (int depth = 0; t != null && depth < 4; depth++, t = t.getCause()) {
            if (!sb.isEmpty()) {
                sb.append(" <- ");
            }
            sb.append(t.getClass().getSimpleName());
            if (t instanceof ServerException se) {
                sb.append("(code=").append(se.getCode()).append(')');
            }
        }
        return sb.toString();
    }
}
