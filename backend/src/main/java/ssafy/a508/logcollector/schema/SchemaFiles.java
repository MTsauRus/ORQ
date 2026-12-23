package ssafy.a508.logcollector.schema;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * 로그 스키마 파일 읽기. 환경 변수 {@code OHT_SCHEMA_DIR} 폴더에 같은 이름의 파일이 있으면 그것(저장소 밖의 실제 스키마)을,
 * 없으면 클래스패스의 지어낸 샘플을 읽는다.
 */
public final class SchemaFiles {

    private SchemaFiles() {
    }

    public static String read(String name) {
        try {
            String dir = System.getenv("OHT_SCHEMA_DIR");
            if (dir != null && !dir.isBlank()) {
                Path file = Path.of(dir, name);
                if (Files.isRegularFile(file)) {
                    return Files.readString(file);
                }
            }
            try (InputStream in = SchemaFiles.class.getResourceAsStream("/" + name)) {
                if (in == null) {
                    throw new IllegalStateException("schema file not found: " + name);
                }
                return new String(in.readAllBytes(), StandardCharsets.UTF_8);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
