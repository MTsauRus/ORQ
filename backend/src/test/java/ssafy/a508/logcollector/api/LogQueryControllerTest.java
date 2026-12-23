package ssafy.a508.logcollector.api;

import static org.hamcrest.Matchers.nullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import ssafy.a508.logcollector.pipeline.NoiseFilter;
import ssafy.a508.logcollector.store.LogReader;
import ssafy.a508.logcollector.store.LogReader.LogSummary;
import ssafy.a508.logcollector.store.LogReader.StoredLog;
import ssafy.a508.logcollector.store.NoiseReader;
import ssafy.a508.logcollector.store.NoiseReader.NoiseGroup;
import ssafy.a508.logcollector.store.NoiseReader.NoiseSummary;
import ssafy.a508.logcollector.store.StoreException;

import tools.jackson.databind.json.JsonMapper;

class LogQueryControllerTest {

    private static final Instant FROM = Instant.parse("2030-01-01T00:00:00Z");
    private static final Instant TO = Instant.parse("2030-01-01T01:00:00Z");

    private LogReader reader;
    private NoiseReader noiseReader;
    private MockMvc mvc;

    @BeforeEach
    void setUp() {
        reader = mock(LogReader.class);
        noiseReader = mock(NoiseReader.class);
        mvc = MockMvcBuilders.standaloneSetup(new LogQueryController(reader, noiseReader))
                .setControllerAdvice(new ApiExceptionHandler()).build();
    }

    @Test
    @DisplayName("검증을 통과한 조건을 그대로 넘기고 행 · 건수를 돌려준다(limit 기본 100)")
    void 조회() throws Exception {
        StoredLog row = new StoredLog("TEST-0001", "run-a/TEST-0001/SideLogger/SIDEA_20300101_00.jsonl", 42, "SideLogger",
                "SIDEA", Instant.parse("2030-01-01T00:10:00.123Z"), "raw", "INFO", "DEV", "NOTES", "VALID", "",
                Instant.parse("2030-01-01T00:10:01.000001Z"), Instant.parse("2030-01-01T00:10:02Z"),
                JsonMapper.builder().build().readTree("""
                        {"seq":300,"core_heat":33.5,"ok":true,"nested":{"values":[1,"text",null]}}
                        """),
                "{\"합성\":\"줄\"}", "none");
        when(reader.find("TEST-0001", FROM, TO, 100, NoiseFilter.INCLUDE)).thenReturn(List.of(row));

        mvc.perform(get("/api/v1/logs").param("deviceId", "TEST-0001")
                        .param("from", "2030-01-01T00:00:00Z").param("to", "2030-01-01T01:00:00Z"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.count").value(1))
                .andExpect(jsonPath("$.limit").value(100))
                .andExpect(jsonPath("$.noise").value("include"))
                .andExpect(jsonPath("$.items[0].noiseClass").value("none"))
                .andExpect(jsonPath("$.items[0].offset").value(42))
                .andExpect(jsonPath("$.items[0].eventTime").value("2030-01-01T00:10:00.123Z"))
                .andExpect(jsonPath("$.items[0].dataJson").isMap())
                .andExpect(jsonPath("$.items[0].dataJson.seq").value(300))
                .andExpect(jsonPath("$.items[0].dataJson.core_heat").value(33.5))
                .andExpect(jsonPath("$.items[0].dataJson.ok").value(true))
                .andExpect(jsonPath("$.items[0].dataJson.nested.values[1]").value("text"))
                .andExpect(jsonPath("$.items[0].dataJson.nested.values[2]").value(nullValue()))
                .andExpect(jsonPath("$.items[0].raw").value("{\"합성\":\"줄\"}"));
    }

    @Test
    @DisplayName("data를 읽을 수 없는 행은 null을 반환하고 원문은 유지한다")
    void 해석불가_data() throws Exception {
        StoredLog row = new StoredLog("TEST-0001", "synthetic/broken.jsonl", 0, "UNKNOWN", "UNKNOWN",
                FROM, "collected_at", "", "", "", "INVALID", "MALFORMED_JSON", FROM, FROM,
                null, "{broken synthetic JSON", "none");
        when(reader.find("TEST-0001", FROM, TO, 100, NoiseFilter.INCLUDE)).thenReturn(List.of(row));
        mvc.perform(get("/api/v1/logs").param("deviceId", "TEST-0001")
                        .param("from", FROM.toString()).param("to", TO.toString()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items[0].dataJson").value(nullValue()))
                .andExpect(jsonPath("$.items[0].raw").value("{broken synthetic JSON"));
    }

    @Test
    @DisplayName("summary는 FINAL 논리 건수와 parse_status별 · 노이즈 분류별 건수(BUF-304)")
    void 요약() throws Exception {
        when(reader.summarize("TEST-0001", FROM, TO)).thenReturn(new LogSummary(3, Map.of("VALID", 2L, "INVALID", 1L),
                Map.of("none", 1L, "periodic", 2L, "repeat", 0L), "noise-v1", Map.of("INFO", 2L, "ERROR", 1L)));
        mvc.perform(get("/api/v1/logs/summary").param("deviceId", "TEST-0001")
                        .param("from", "2030-01-01T00:00:00Z").param("to", "2030-01-01T01:00:00Z"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.total").value(3))
                .andExpect(jsonPath("$.byParseStatus.INVALID").value(1))
                .andExpect(jsonPath("$.noiseRules").value("noise-v1"))
                .andExpect(jsonPath("$.byNoiseClass.periodic").value(2))
                .andExpect(jsonPath("$.byNoiseClass.repeat").value(0))
                .andExpect(jsonPath("$.byLevel.INFO").value(2))
                .andExpect(jsonPath("$.byLevel.ERROR").value(1));
    }

    @ParameterizedTest
    @CsvSource({"exclude, EXCLUDE", "only, ONLY", "include, INCLUDE", "' exclude ', EXCLUDE"})
    @DisplayName("noise 조건을 그대로 넘기고 응답에 되돌려 준다(BUF-304)")
    void 노이즈_조건(String value, NoiseFilter expected) throws Exception {
        mvc.perform(get("/api/v1/logs").param("deviceId", "TEST-0001").param("from", "2030-01-01T00:00:00Z")
                        .param("to", "2030-01-01T01:00:00Z").param("noise", value))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.noise").value(expected.value()));
        verify(reader).find("TEST-0001", FROM, TO, 100, expected);
    }

    @ParameterizedTest
    @CsvSource({"EXCLUDE", "hide", "none", "true"})
    @DisplayName("noise가 include · exclude · only가 아니면 400, DB에 묻지 않는다")
    void 노이즈_조건_범위_밖(String value) throws Exception {
        mvc.perform(get("/api/v1/logs").param("deviceId", "TEST-0001").param("from", "2030-01-01T00:00:00Z")
                        .param("to", "2030-01-01T01:00:00Z").param("noise", value))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("INVALID_QUERY"));
        verify(reader, never()).find(anyString(), any(), any(), anyInt(), any());
    }

    @Test
    @DisplayName("/noise는 숨기는 줄의 종류별 요약. 대기 구간은 반복 대기에만 있다(BUF-304)")
    void 숨긴_로그_요약() throws Exception {
        NoiseGroup periodic = new NoiseGroup("periodic", "MOT", "RUN_SAMPLE", "DEBUG", 26000, 14_900_000,
                Instant.parse("2030-01-01T00:00:00.100Z"), Instant.parse("2030-01-01T00:59:59.900Z"), null, null);
        NoiseGroup repeat = new NoiseGroup("repeat", "MOT", "GATE_CHECK", "WARN", 11700, 2_100_000,
                Instant.parse("2030-01-01T00:01:00Z"), Instant.parse("2030-01-01T00:58:00Z"), 368L, 5968L);
        when(noiseReader.summarize("TEST-0001", FROM, TO))
                .thenReturn(new NoiseSummary("noise-v1", 40000, 37700, List.of(periodic, repeat)));

        mvc.perform(get("/api/v1/logs/noise").param("deviceId", "TEST-0001")
                        .param("from", "2030-01-01T00:00:00Z").param("to", "2030-01-01T01:00:00Z"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.noiseRules").value("noise-v1"))
                .andExpect(jsonPath("$.total").value(40000))
                .andExpect(jsonPath("$.hidden").value(37700))
                .andExpect(jsonPath("$.groups[0].noiseClass").value("periodic"))
                .andExpect(jsonPath("$.groups[0].episodes").doesNotExist())
                .andExpect(jsonPath("$.groups[1].episodes").value(368))
                .andExpect(jsonPath("$.groups[1].longestEpisodeMs").value(5968))
                .andExpect(jsonPath("$.groups[1].firstEventTime").value("2030-01-01T00:01:00Z"));
    }

    @Test
    @DisplayName("/noise도 장비 · 기간 검증은 목록과 같다(24시간 초과 400)")
    void 숨긴_로그_요약_검증() throws Exception {
        mvc.perform(get("/api/v1/logs/noise").param("deviceId", "TEST-0001")
                        .param("from", "2030-01-01T00:00:00Z").param("to", "2030-01-02T00:00:01Z"))
                .andExpect(status().isBadRequest());
        verify(noiseReader, never()).summarize(anyString(), any(), any());
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', nullValues = "NULL", value = {
            "bad id    | 2030-01-01T00:00:00Z      | 2030-01-01T01:00:00Z | 10",
            "TEST-0001 | NULL                      | 2030-01-01T01:00:00Z | 10",
            "TEST-0001 | 2030-01-01T00:00:00       | 2030-01-01T01:00:00Z | 10",
            "TEST-0001 | 2030-01-01T09:00:00+09:00 | 2030-01-01T01:00:00Z | 10",
            "TEST-0001 | 2030-01-01T01:00:00Z      | 2030-01-01T01:00:00Z | 10",
            "TEST-0001 | 2030-01-01T02:00:00Z      | 2030-01-01T01:00:00Z | 10",
            "TEST-0001 | 2030-01-01T00:00:00Z      | 2030-01-02T00:00:01Z | 10",
            "TEST-0001 | 2030-01-01T00:00:00Z      | 2030-01-01T01:00:00Z | 0",
            "TEST-0001 | 2030-01-01T00:00:00Z      | 2030-01-01T01:00:00Z | 501",
            "TEST-0001 | 2030-01-01T00:00:00Z      | 2030-01-01T01:00:00Z | ten"})
    @DisplayName("장비 형식 오류 · UTC 아님 · from>=to · 24시간 초과 · limit 범위 밖은 400")
    void 범위_밖(String deviceId, String from, String to, String limit) throws Exception {
        var req = get("/api/v1/logs").param("limit", limit);
        if (deviceId != null) {
            req.param("deviceId", deviceId);
        }
        if (from != null) {
            req.param("from", from);
        }
        req.param("to", to);
        mvc.perform(req).andExpect(status().isBadRequest()).andExpect(jsonPath("$.error").value("INVALID_QUERY"));
        verify(reader, never()).find(anyString(), any(), any(), anyInt(), any());
    }

    @Test
    @DisplayName("정확히 24시간 · limit 500은 허용한다")
    void 경계값() throws Exception {
        mvc.perform(get("/api/v1/logs").param("deviceId", "TEST-0001").param("from", "2030-01-01T00:00:00Z")
                        .param("to", "2030-01-02T00:00:00Z").param("limit", "500"))
                .andExpect(status().isOk());
        verify(reader).find(eq("TEST-0001"), eq(FROM), eq(Instant.parse("2030-01-02T00:00:00Z")), eq(500),
                eq(NoiseFilter.INCLUDE));
    }

    @Test
    @DisplayName("장비 생략은 전체 장비 조회이며 응답 deviceId는 null이다")
    void 전체_장비() throws Exception {
        mvc.perform(get("/api/v1/logs").param("from", "2030-01-01T00:00:00Z")
                        .param("to", "2030-01-01T01:00:00Z"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.deviceId").value(nullValue()));
        verify(reader).find(null, FROM, Instant.parse("2030-01-01T01:00:00Z"), 100, NoiseFilter.INCLUDE);
    }

    @Test
    @DisplayName("DB 오류는 503 STORE_UNAVAILABLE")
    void DB_오류() throws Exception {
        when(reader.find(anyString(), any(), any(), anyInt(), any())).thenThrow(new StoreException("query failed: X"));
        mvc.perform(get("/api/v1/logs").param("deviceId", "TEST-0001").param("from", "2030-01-01T00:00:00Z")
                        .param("to", "2030-01-01T01:00:00Z"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.error").value("STORE_UNAVAILABLE"));
    }
}
