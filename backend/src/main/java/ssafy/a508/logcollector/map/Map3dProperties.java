package ssafy.a508.logcollector.map;

import java.nio.file.Path;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.util.unit.DataSize;

/**
 * DSH-531 3D 견학 모드 맵 파일 설정. 환경 변수 {@code OHT_MAP3D_PATH}로도 줄 수 있다. 비우면 {@code /api/v1/map3d}는
 * 404 MAP3D_NOT_CONFIGURED(3D 견학 모드만 꺼지고 레일 맵 · 기존 3D 는 그대로).
 *
 * @param path         map3d.json 경로(맵 내용 — 레포 · 이미지에 넣지 않는다)
 * @param maxFileBytes 파일 크기 상한
 */
@ConfigurationProperties("oht.map3d")
public record Map3dProperties(Path path, @DefaultValue("64MB") DataSize maxFileBytes) {

    public Map3dProperties {
        if (path != null && path.toString().isBlank()) {
            path = null;
        }
        if (maxFileBytes.toBytes() <= 0) {
            throw new IllegalArgumentException("oht.map3d.max-file-bytes must be positive");
        }
    }
}
