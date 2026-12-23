package ssafy.a508.logcollector.map.xlsx;

/** xlsx 구조를 읽을 수 없음. 메시지에 셀 값을 넣지 않는다(맵 내용은 대외비). */
public class XlsxFormatException extends Exception {

    public XlsxFormatException(String message) {
        super(message);
    }
}
