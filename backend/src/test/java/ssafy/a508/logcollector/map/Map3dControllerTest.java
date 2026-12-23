package ssafy.a508.logcollector.map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.util.unit.DataSize;

import tools.jackson.databind.json.JsonMapper;

/** DSH-531 3D 견학 모드 맵 API: 파일 그대로 · no-store, 레일 맵과 다른 맵으로 만든 파일은 409, 설정 없음 404, 형식 오류 503. 합성 맵. */
class Map3dControllerTest {

    private static final Instant NOW = Instant.parse("2030-01-01T00:00:00Z");

    @TempDir
    Path dir;

    private final JsonMapper json = JsonMapper.builder().build();

    private MapService railMap() throws Exception {
        Path xlsx = TestXlsx.sample().write(dir.resolve("site-map.xlsx"));
        Files.setLastModifiedTime(xlsx, FileTime.from(Instant.parse("2029-12-31T12:00:00Z")));
        return new MapService(new MapProperties(xlsx, "smat2022", DataSize.ofMegabytes(32), DataSize.ofMegabytes(16)),
                new Smat2022Converter(), Clock.fixed(NOW, ZoneOffset.UTC));
    }

    private MockMvc mvc(MapService maps, Path map3d) {
        return MockMvcBuilders.standaloneSetup(new Map3dController(new Map3dService(new Map3dProperties(map3d, DataSize.ofMegabytes(64)), maps, json)))
                .build();
    }

    private Path write(String name, String body) throws Exception {
        return Files.writeString(dir.resolve(name), body, StandardCharsets.UTF_8);
    }

    private static String map3d(String sha) {
        return "{\"schemaVersion\":1,\"kind\":\"map3d\",\"source\":{\"railMap\":{\"sha256\":\"" + sha + "\"}},\"nodes\":[{\"id\":1,\"x\":0,\"y\":0,\"z\":3600}]}";
    }

    @Test
    @DisplayName("지금 레일 맵으로 만든 map3d 는 파일 그대로 · no-store")
    void 정상() throws Exception {
        MapService maps = railMap();
        String sha = maps.current().source().sha256();
        Path f = write("map3d.json", map3d(sha));
        String body = mvc(maps, f).perform(get("/api/v1/map3d")).andExpect(status().isOk())
                .andExpect(header().string("Cache-Control", "no-store"))
                .andExpect(jsonPath("$.kind").value("map3d"))
                .andExpect(jsonPath("$.nodes[0].z").value(3600))
                .andReturn().getResponse().getContentAsString(StandardCharsets.UTF_8);
        assertThat(body).isEqualTo(map3d(sha));
    }

    @Test
    @DisplayName("다른 레일 맵으로 만든 파일은 409 MAP3D_STALE, 파일을 고치면(수정 시각 · 크기) 다시 읽는다")
    void 다른_맵() throws Exception {
        MapService maps = railMap();
        Path f = write("map3d.json", map3d("0000000000000000"));
        MockMvc mvc = mvc(maps, f);
        mvc.perform(get("/api/v1/map3d")).andExpect(status().isConflict()).andExpect(jsonPath("$.error").value("MAP3D_STALE"));
        write("map3d.json", map3d(maps.current().source().sha256()) + " ");
        Files.setLastModifiedTime(f, FileTime.from(Instant.parse("2031-01-01T00:00:00Z")));
        mvc.perform(get("/api/v1/map3d")).andExpect(status().isOk());
    }

    @Test
    @DisplayName("설정 없음 404 MAP3D_NOT_CONFIGURED · 형식이 아님 503 MAP3D_INVALID · 레일 맵이 없으면 그 오류(404 MAP_NOT_CONFIGURED)")
    void 오류() throws Exception {
        MapService maps = railMap();
        mvc(maps, null).perform(get("/api/v1/map3d")).andExpect(status().isNotFound())
                .andExpect(jsonPath("$.error").value("MAP3D_NOT_CONFIGURED"));
        mvc(maps, write("bad.json", "{\"kind\":\"other\"}")).perform(get("/api/v1/map3d")).andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.error").value("MAP3D_INVALID"));
        mvc(maps, write("notjson.json", "not json")).perform(get("/api/v1/map3d")).andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.error").value("MAP3D_INVALID"));
        MapService none = new MapService(new MapProperties(null, "smat2022", DataSize.ofMegabytes(32), DataSize.ofMegabytes(16)),
                new Smat2022Converter(), Clock.fixed(NOW, ZoneOffset.UTC));
        mvc(none, write("ok.json", map3d("x"))).perform(get("/api/v1/map3d")).andExpect(status().isNotFound())
                .andExpect(jsonPath("$.error").value("MAP_NOT_CONFIGURED"));
    }
}
