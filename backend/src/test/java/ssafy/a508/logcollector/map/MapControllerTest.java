package ssafy.a508.logcollector.map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;
import static ssafy.a508.logcollector.map.TestXlsx.row;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.util.unit.DataSize;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

class MapControllerTest {

    private static final Instant NOW = Instant.parse("2030-01-01T00:00:00Z");
    private static final Instant MTIME = Instant.parse("2029-12-31T12:00:00Z");
    /** 프론트 검증 스크립트(frontend/scripts/check-map-contract.ts)도 이 파일을 읽는다. */
    static final String CONTRACT = "/map/rail-map-contract.json";

    @TempDir
    Path dir;

    private MockMvc mvc(Path mapPath, DataSize maxFile) {
        MapProperties props = new MapProperties(mapPath, "smat2022", maxFile, DataSize.ofMegabytes(16));
        MapService service = new MapService(props, new Smat2022Converter(), Clock.fixed(NOW, ZoneOffset.UTC));
        return MockMvcBuilders.standaloneSetup(new MapController(service))
                .setControllerAdvice(new MapExceptionHandler()).build();
    }

    private Path sample() throws Exception {
        Path file = TestXlsx.sample().write(dir.resolve("site-map.xlsx"));
        Files.setLastModifiedTime(file, FileTime.from(MTIME));
        return file;
    }

    @Test
    @DisplayName("맵을 RailMap JSON으로 내려주고 저장 금지(no-store)를 붙인다. 응답은 계약 파일과 같다(source 제외)")
    void 맵_응답() throws Exception {
        Path file = sample();
        String body = mvc(file, DataSize.ofMegabytes(32)).perform(get("/api/v1/map"))
                .andExpect(status().isOk())
                .andExpect(header().string("Cache-Control", "no-store"))
                .andExpect(jsonPath("$.schemaVersion").value(1))
                .andExpect(jsonPath("$.unit").value("mm"))
                .andExpect(jsonPath("$.source.format").value("smat2022"))
                .andExpect(jsonPath("$.source.converter").value("smat2022@2"))
                .andExpect(jsonPath("$.source.fileName").value("site-map.xlsx"))
                .andExpect(jsonPath("$.source.modifiedAt").value("2029-12-31T12:00:00Z"))
                .andExpect(jsonPath("$.source.loadedAt").value("2030-01-01T00:00:00Z"))
                .andExpect(jsonPath("$.source.sha256").isString())
                .andExpect(jsonPath("$.nodes[0].id").value(1))
                .andExpect(jsonPath("$.links[0].id").value(300001))
                .andExpect(jsonPath("$.ports[0].estimated").value(false))
                .andReturn().getResponse().getContentAsString(StandardCharsets.UTF_8);

        assertThat(body).doesNotContain(dir.toString());
        JsonMapper json = JsonMapper.builder().build();
        JsonNode actual = json.readTree(body);
        ((ObjectNode) actual).remove("source");
        Path out = Path.of("build", "map-contract", "actual.json");
        Files.createDirectories(out.getParent());
        Files.writeString(out, json.writerWithDefaultPrettyPrinter().writeValueAsString(actual));
        try (InputStream in = getClass().getResourceAsStream(CONTRACT)) {
            assertThat(in).as("contract fixture " + CONTRACT).isNotNull();
            JsonNode expected = json.readTree(in);
            ((ObjectNode) expected).remove("source");
            ((ObjectNode) expected).remove("_comment");
            assertThat(actual).as("API 응답이 계약 파일과 다르면 build/map-contract/actual.json과 비교").isEqualTo(expected);
        }
    }

    @Test
    @DisplayName("경로 설정이 없으면 404 MAP_NOT_CONFIGURED")
    void 설정_없음() throws Exception {
        mvc(null, DataSize.ofMegabytes(32)).perform(get("/api/v1/map"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.error").value("MAP_NOT_CONFIGURED"));
    }

    @Test
    @DisplayName("파일이 없거나 상한보다 크면 503 MAP_UNAVAILABLE, 메시지에 서버 경로를 넣지 않는다")
    void 파일_없음() throws Exception {
        Path missing = dir.resolve("missing.xlsx");
        String body = mvc(missing, DataSize.ofMegabytes(32)).perform(get("/api/v1/map"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.error").value("MAP_UNAVAILABLE"))
                .andReturn().getResponse().getContentAsString(StandardCharsets.UTF_8);
        assertThat(body).doesNotContain(dir.toString());

        mvc(sample(), DataSize.ofBytes(10)).perform(get("/api/v1/map"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.error").value("MAP_UNAVAILABLE"));
    }

    @Test
    @DisplayName("형식이 틀리면 503 MAP_INVALID와 시트·행 위치, 파일을 고치면 다음 요청에서 다시 읽는다")
    void 형식_오류와_재적재() throws Exception {
        Path file = dir.resolve("site-map.xlsx");
        TestXlsx broken = TestXlsx.sample();
        broken.sheet("Rail", List.of(row("NAME", "FROM_NODE", "TO_NODE"), row("r", "n_A", "n_Z")));
        broken.write(file);
        Files.setLastModifiedTime(file, FileTime.from(MTIME));
        MockMvc mvc = mvc(file, DataSize.ofMegabytes(32));

        mvc.perform(get("/api/v1/map"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.error").value("MAP_INVALID"))
                .andExpect(jsonPath("$.message").value("Rail row 2: TO_NODE does not match any Address NAME"));

        TestXlsx.sample().write(file);
        Files.setLastModifiedTime(file, FileTime.from(MTIME.plusSeconds(60)));
        mvc.perform(get("/api/v1/map"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.links.length()").value(5))
                .andExpect(jsonPath("$.source.modifiedAt").value("2029-12-31T12:01:00Z"));
    }
}
