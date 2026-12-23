package ssafy.a508.logcollector.api;

public class BadQueryException extends RuntimeException {

    public BadQueryException(String message) {
        super(message);
    }
}
