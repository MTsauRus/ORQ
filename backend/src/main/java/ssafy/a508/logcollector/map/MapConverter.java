package ssafy.a508.logcollector.map;

import java.io.IOException;
import java.nio.file.Path;

/**
 * 현장 맵 파일 → {@link RailMap}. 현장 형식이 다르면 구현체를 하나 더 두고 {@code oht.map.format}으로 고른다.
 * 노드 · 링크 번호를 로그와 맞추는 규칙은 구현체 안에만 둔다.
 */
public interface MapConverter {

    /** 설정값 {@code oht.map.format}과 같은 이름(예: smat2022). */
    String format();

    /** 응답 {@code source.converter}에 넣는 이름과 버전. 변환 결과가 바뀌면 올린다. */
    String version();

    /**
     * @param maxEntryBytes 파일 안 항목 하나의 해제 후 상한
     * @return assumptions · warnings까지 채운 맵. source는 호출한 쪽이 채운다(null로 둔다)
     * @throws MapFormatException 필수 시트 · 열이 없거나, 참조가 끊겼거나, 값이 숫자가 아닐 때(같은 파일이면 결과가 같다)
     * @throws IOException        파일을 읽는 중 실패(일시적일 수 있어 다음 요청에서 다시 시도한다)
     */
    RailMap convert(Path file, long maxEntryBytes) throws MapFormatException, IOException;
}
