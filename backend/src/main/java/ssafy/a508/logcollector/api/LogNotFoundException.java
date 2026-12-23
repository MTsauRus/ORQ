package ssafy.a508.logcollector.api;

/** 고른 줄이 저장소에 없다(아직 저장 전이거나 보존 기간이 지나 지워졌거나 값이 틀림). */
public class LogNotFoundException extends RuntimeException {

    public LogNotFoundException(String message) {
        super(message, null, false, false);
    }
}
