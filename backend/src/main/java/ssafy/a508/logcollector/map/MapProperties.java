package ssafy.a508.logcollector.map;

import java.nio.file.Path;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.util.unit.DataSize;

/**
 * 레일 맵 파일 설정(DSH-514). 환경 변수 {@code OHT_MAP_PATH} · {@code OHT_MAP_FORMAT}으로도 줄 수 있다.
 *
 * <p>맵 파일은 대외비라 레포 · 이미지에 넣지 않는다. 개발은 {@code data/} 아래 파일을, 현장은 설치 때 넣은 파일을 가리킨다.
 * 경로를 주지 않으면 맵 API는 404 MAP_NOT_CONFIGURED를 돌려주고 아무 맵도 내려주지 않는다.
 *
 * @param path          맵 파일 경로. 비우면 맵 기능 꺼짐
 * @param format        변환기 이름({@link MapConverter#format()})
 * @param maxFileBytes  파일 크기 상한(넘으면 503 MAP_UNAVAILABLE)
 * @param maxEntryBytes 파일 안 항목 하나의 해제 후 상한(압축 폭탄 방지, 넘으면 503 MAP_INVALID)
 */
@ConfigurationProperties("oht.map")
public record MapProperties(
        Path path,
        @DefaultValue(Smat2022Converter.FORMAT) String format,
        @DefaultValue("32MB") DataSize maxFileBytes,
        @DefaultValue("256MB") DataSize maxEntryBytes) {

    public MapProperties {
        if (path != null && path.toString().isBlank()) {
            path = null;
        }
        if (maxFileBytes.toBytes() <= 0 || maxEntryBytes.toBytes() <= 0) {
            throw new IllegalArgumentException("oht.map.max-file-bytes and max-entry-bytes must be positive");
        }
    }
}
