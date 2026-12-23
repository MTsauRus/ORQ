package ssafy.a508.logcollector.map;

/**
 * 맵을 내려줄 수 없음. code는 응답 error 값이다.
 * MAP_NOT_CONFIGURED(404, 경로 설정 없음) · MAP_UNAVAILABLE(503, 파일 없음 · 못 읽음 · 너무 큼) · MAP_INVALID(503, 형식 오류).
 * 메시지에 서버 경로 · 맵 값을 넣지 않는다.
 */
public class MapUnavailableException extends RuntimeException {

    private final String code;

    public MapUnavailableException(String code, String message) {
        super(message);
        this.code = code;
    }

    public String code() {
        return code;
    }
}
