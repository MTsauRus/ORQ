package ssafy.a508.logcollector.store;

/**
 * DSH-525 집계 실패. 근사값이나 일부 결과로 대신하지 않고 이유를 구분해 알린다.
 * 원인 예외는 {@link StoreException}과 같은 이유로 붙이지 않는다(서버 메시지에 입력 값이 섞일 수 있음).
 *
 * @param code   응답 error 코드: STATS_TIMEOUT · STATS_MEMORY_LIMIT · STATS_BUSY
 *               (STATS_CONFLICT는 결정 0055로 없앴다 — 사본은 감지하지 않고 그대로 센다)
 * @param status HTTP 상태: 504(시간 초과) · 503(메모리 · 동시 실행)
 */
public class StatsException extends RuntimeException {
    private final String code;
    private final int status;

    public StatsException(String code, int status, String message) {
        super(message, null, false, false);
        this.code = code;
        this.status = status;
    }

    public String code() { return code; }

    public int status() { return status; }

    static StatsException timeout() {
        return new StatsException("STATS_TIMEOUT", 504, "stats query exceeded the time limit; narrow the window or devices");
    }

    static StatsException memory() {
        return new StatsException("STATS_MEMORY_LIMIT", 503, "stats query exceeded the memory limit; narrow the window or devices");
    }

    static StatsException busy() {
        return new StatsException("STATS_BUSY", 503, "stats concurrency limit reached");
    }
}
