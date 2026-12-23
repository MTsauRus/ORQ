package ssafy.a508.logcollector.map;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.util.HexFormat;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import ssafy.a508.logcollector.map.RailMap.Source;

/**
 * 설정 경로의 맵 파일을 처음 요청 때 변환해 메모리에 둔다. 파일 크기 · 수정 시각이 바뀌면 다시 변환한다.
 * 변환 결과를 디스크에 쓰지 않는다(대외비). 실패도 같은 파일이면 다시 읽지 않고 같은 오류를 돌려준다.
 */
public class MapService {

    private static final Logger log = LoggerFactory.getLogger(MapService.class);

    private final MapProperties props;
    private final MapConverter converter;
    private final Clock clock;

    private Stamp stamp;
    private RailMap map;
    private MapUnavailableException failure;

    public MapService(MapProperties props, MapConverter converter, Clock clock) {
        this.props = props;
        this.converter = converter;
        this.clock = clock;
    }

    public synchronized RailMap current() {
        Path path = props.path();
        if (path == null) {
            throw new MapUnavailableException("MAP_NOT_CONFIGURED", "rail map file is not configured (oht.map.path)");
        }
        BasicFileAttributes attrs;
        try {
            attrs = Files.readAttributes(path, BasicFileAttributes.class);
        } catch (IOException e) {
            log.warn("rail map file is not readable: {} ({})", path.getFileName(), e.getClass().getSimpleName());
            throw new MapUnavailableException("MAP_UNAVAILABLE", "rail map file is not readable");
        }
        if (!attrs.isRegularFile()) {
            throw new MapUnavailableException("MAP_UNAVAILABLE", "rail map path is not a regular file");
        }
        if (attrs.size() > props.maxFileBytes().toBytes()) {
            throw new MapUnavailableException("MAP_UNAVAILABLE", "rail map file exceeds oht.map.max-file-bytes");
        }
        Stamp now = new Stamp(path, attrs.size(), attrs.lastModifiedTime());
        if (now.equals(stamp)) {
            if (failure != null) {
                throw failure;
            }
            return map;
        }
        // 결과(맵 또는 형식 오류)가 정해졌을 때만 stamp를 남긴다. 그 밖의 실패는 다음 요청에서 다시 읽는다.
        stamp = null;
        map = null;
        failure = null;
        try {
            String sha = sha256(path);
            RailMap converted = converter.convert(path, props.maxEntryBytes().toBytes());
            Source source = new Source(converter.format(), converter.version(), path.getFileName().toString(),
                    attrs.size(), attrs.lastModifiedTime().toInstant(), sha, clock.instant());
            map = new RailMap(converted.schemaVersion(), converted.unit(), source, converted.bounds(),
                    converted.idRules(), converted.nodes(), converted.links(), converted.bays(),
                    converted.equipment(), converted.ports(), converted.zcus(), converted.vehicleTypes(),
                    converted.assumptions(), converted.warnings());
            stamp = now;
            log.info("rail map loaded with {}: {} warning kinds", converter.version(), map.warnings().size());
            return map;
        } catch (MapFormatException e) {
            log.warn("rail map file is invalid: {}", e.getMessage());
            failure = new MapUnavailableException("MAP_INVALID", e.getMessage());
            stamp = now;
            throw failure;
        } catch (IOException e) {
            map = null;
            log.warn("rail map file is not readable: {} ({})", path.getFileName(), e.getClass().getSimpleName());
            throw new MapUnavailableException("MAP_UNAVAILABLE", "rail map file is not readable");
        } catch (RuntimeException e) {
            map = null;
            log.warn("rail map conversion failed: {}", e.getClass().getSimpleName());
            throw new MapUnavailableException("MAP_INVALID", "rail map file could not be converted");
        }
    }

    private static String sha256(Path path) throws IOException {
        MessageDigest md;
        try {
            md = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
        try (InputStream in = new DigestInputStream(Files.newInputStream(path), md)) {
            in.transferTo(java.io.OutputStream.nullOutputStream());
        }
        return HexFormat.of().formatHex(md.digest()).substring(0, 16);
    }

    private record Stamp(Path path, long size, FileTime modified) {
    }
}
