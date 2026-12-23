package ssafy.a508.logcollector.map;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * DSH-531 3D 견학 모드용 맵(map3d.json). 레일 맵({@link MapService})에 높이 · 곡선 점 · 장비 높이 · 포트 높이를 붙인 파일로,
 * 오프라인 도구(bench/map3d/build_map3d.py)가 레일 맵 응답에서 만든다. 원본 맵에 높이가 없어 값은 그 도구의 규칙으로 정한 것이다
 * (파일 안 assumptions). 맵 내용이라 레포 · 이미지에 넣지 않고 설정 경로({@code oht.map3d.path})의 파일을 그대로 내려준다.
 *
 * <p>지금 레일 맵과 다른 맵으로 만든 파일이면 노드 · 링크 번호가 실시간 위치와 어긋나므로 내려주지 않는다(409 MAP3D_STALE) —
 * 파일의 {@code source.railMap.sha256}이 지금 레일 맵 파일의 sha256 과 같아야 한다. 파일 크기 · 수정 시각이 바뀌면 다시 읽는다.
 */
public class Map3dService {

    private static final Logger log = LoggerFactory.getLogger(Map3dService.class);

    private final Map3dProperties props;
    private final MapService maps;
    private final ObjectMapper mapper;

    private Stamp stamp;
    private byte[] body;
    private String sha;

    public Map3dService(Map3dProperties props, MapService maps, ObjectMapper mapper) {
        this.props = props;
        this.maps = maps;
        this.mapper = mapper;
    }

    /** 내려줄 JSON 바이트. 레일 맵이 바뀌었으면 MAP3D_STALE */
    public synchronized byte[] current() {
        Path path = props.path();
        if (path == null) {
            throw new MapUnavailableException("MAP3D_NOT_CONFIGURED", "3D map file is not configured (oht.map3d.path)");
        }
        BasicFileAttributes attrs;
        try {
            attrs = Files.readAttributes(path, BasicFileAttributes.class);
        } catch (IOException e) {
            log.warn("3D map file is not readable: {} ({})", path.getFileName(), e.getClass().getSimpleName());
            throw new MapUnavailableException("MAP3D_UNAVAILABLE", "3D map file is not readable");
        }
        if (!attrs.isRegularFile() || attrs.size() > props.maxFileBytes().toBytes()) {
            throw new MapUnavailableException("MAP3D_UNAVAILABLE", "3D map file is missing or exceeds oht.map3d.max-file-bytes");
        }
        Stamp now = new Stamp(path, attrs.size(), attrs.lastModifiedTime());
        if (!now.equals(stamp)) {
            load(path, now);
        }
        String railSha = maps.current().source().sha256();
        if (!railSha.equals(sha)) {
            throw new MapUnavailableException("MAP3D_STALE",
                    "3D map was built from a different rail map; rebuild it with bench/map3d/build_map3d.py");
        }
        return body;
    }

    private void load(Path path, Stamp now) {
        stamp = null;
        body = null;
        sha = null;
        byte[] bytes;
        try {
            bytes = Files.readAllBytes(path);
        } catch (IOException e) {
            throw new MapUnavailableException("MAP3D_UNAVAILABLE", "3D map file is not readable");
        }
        JsonNode root;
        try {
            root = mapper.readTree(bytes);
        } catch (JacksonException e) {
            throw new MapUnavailableException("MAP3D_INVALID", "3D map file is not valid JSON");
        }
        if (!"map3d".equals(root.path("kind").asString(null)) || root.path("schemaVersion").asInt(0) != 1) {
            throw new MapUnavailableException("MAP3D_INVALID", "3D map file must have kind=map3d and schemaVersion=1");
        }
        String s = root.path("source").path("railMap").path("sha256").asString(null);
        if (s == null || s.isBlank()) {
            throw new MapUnavailableException("MAP3D_INVALID", "3D map file has no source.railMap.sha256");
        }
        body = bytes;
        sha = s;
        stamp = now;
        log.info("3D map loaded: {} bytes", bytes.length);
    }

    private record Stamp(Path path, long size, FileTime modified) {
    }
}
