package ssafy.a508.logcollector.map;

/**
 * 맵 파일 형식이 맞지 않음(503 MAP_INVALID). 메시지에는 시트 · 열 · 행 번호만 넣고 셀 값(노드 이름 · 좌표)은 넣지 않는다.
 */
public class MapFormatException extends Exception {

    public MapFormatException(String message) {
        super(message);
    }
}
