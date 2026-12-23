package ssafy.a508.logcollector.live;

/** Snapshot · 스트림을 지금 줄 수 없음 → 503 + {@code ApiError{error: code}}(계약 §3-5). */
public class LiveUnavailableException extends RuntimeException {

    public static final String WARMING_UP = "LIVE_WARMING_UP";
    public static final String UNAVAILABLE = "LIVE_UNAVAILABLE";
    public static final String BUSY = "LIVE_BUSY";

    private final String code;
    private final int retryAfterSeconds;

    public LiveUnavailableException(String code, String message, int retryAfterSeconds) {
        super(message);
        this.code = code;
        this.retryAfterSeconds = retryAfterSeconds;
    }

    public String code() {
        return code;
    }

    /** 0이면 Retry-After를 보내지 않는다. */
    public int retryAfterSeconds() {
        return retryAfterSeconds;
    }
}
