package ssafy.a508.logcollector.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import ssafy.a508.logcollector.store.LogStatsReader;
import ssafy.a508.logcollector.store.StatsException;
import tools.jackson.databind.ObjectMapper;

/** DSH-525 집계 요청 검증(검색과 같은 규칙 + bucket) · HTTP 상태 · 오류 코드. */
class LogStatsControllerTest {
    private static final Clock CLOCK = Clock.fixed(Instant.parse("2030-01-02T00:00:00Z"), ZoneOffset.UTC);
    private final ObjectMapper mapper = new ObjectMapper();
    private LogStatsReader reader;
    private MockMvc mvc;

    @BeforeEach void setUp() {
        reader = mock(LogStatsReader.class);
        mvc = MockMvcBuilders.standaloneSetup(new LogStatsController(reader, CLOCK))
                .setControllerAdvice(new ApiExceptionHandler()).build();
    }

    private LogStatsQuery parse(String json) {
        return LogStatsQuery.of(mapper.readValue(json, LogStatsQuery.Request.class), CLOCK);
    }

    @Test void autoBucketFollowsTheWindowLikeTheScreen() {
        assertThat(parse("{\"from\":\"2030-01-01T23:00:00Z\"}").bucketMs()).isEqualTo(60_000L);
        assertThat(parse("{\"from\":\"2030-01-01T18:00:00Z\"}").bucketMs()).isEqualTo(300_000L);
        assertThat(parse("{}").bucketMs()).isEqualTo(900_000L); // 기본 1일
        assertThat(parse("{\"from\":\"2029-12-26T00:00:00Z\"}").bucketMs()).isEqualTo(3_600_000L);
        assertThat(parse("{\"bucket\":\"auto\"}").bucketMs()).isEqualTo(900_000L);
    }

    @Test void moreThanTwoHundredBucketsIsRejected() {
        assertThat(parse("{\"from\":\"2030-01-01T20:40:00Z\",\"to\":\"2030-01-02T00:00:00Z\",\"bucket\":\"1m\"}").bucketMs())
                .isEqualTo(60_000L); // 200칸
        assertThatThrownBy(() -> parse("{\"from\":\"2030-01-01T20:39:00Z\",\"to\":\"2030-01-02T00:00:00Z\",\"bucket\":\"1m\"}"))
                .isInstanceOf(BadQueryException.class).hasMessageContaining("200");
        // 정렬되지 않은 경계는 잘린 칸도 한 칸
        assertThat(LogStatsQuery.bucketCount(30_000, 90_000, 60_000)).isEqualTo(2);
        assertThat(LogStatsQuery.bucketCount(0, 60_000, 60_000)).isEqualTo(1);
        assertThatThrownBy(() -> parse("{\"from\":\"2029-12-26T00:00:00Z\",\"bucket\":\"15m\"}"))
                .isInstanceOf(BadQueryException.class);
    }

    @Test void searchRulesStillApplyAndListOnlyFieldsAreUnknown() {
        assertThatThrownBy(() -> parse("{\"bucket\":\"2m\"}")).isInstanceOf(BadQueryException.class);
        assertThatThrownBy(() -> parse("{\"from\":\"2029-12-01T00:00:00Z\"}")).isInstanceOf(BadQueryException.class);
        assertThatThrownBy(() -> parse("{\"text\":\" \"}")).isInstanceOf(BadQueryException.class);
        assertThatThrownBy(() -> parse("{\"noise\":\"some\"}")).isInstanceOf(BadQueryException.class);
        assertThatThrownBy(() -> parse("{\"limit\":10}")).isInstanceOf(RuntimeException.class);
        assertThatThrownBy(() -> parse("{\"cursor\":{}}")).isInstanceOf(RuntimeException.class);
        var q = parse("{\"device_ids\":[\"OHT-EX-01\"],\"only_errors\":true,\"noise\":\"exclude\"}");
        assertThat(q.search().request().device_ids()).containsExactly("OHT-EX-01");
        assertThat(q.search().request().cursor()).isNull();
    }

    @Test void normalAndFailureEndpointsReturnTheReaderBody() throws Exception {
        when(reader.stats(any(), eq(false))).thenReturn(Map.of("total", 3, "errors", 1));
        when(reader.stats(any(), eq(true))).thenReturn(Map.of("total", 2));
        mvc.perform(post("/api/v1/logs/search/stats").contentType(MediaType.APPLICATION_JSON).content("{\"bucket\":\"1h\"}"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.total").value(3)).andExpect(jsonPath("$.errors").value(1));
        mvc.perform(post("/api/v1/logs/failures/search/stats").contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.total").value(2));
        verify(reader).stats(any(), eq(true));
    }

    @Test void invalidRequestsNeverReachTheDatabase() throws Exception {
        mvc.perform(post("/api/v1/logs/search/stats").contentType(MediaType.APPLICATION_JSON).content("{\"limit\":100}"))
                .andExpect(status().isBadRequest()).andExpect(jsonPath("$.error").value("INVALID_QUERY"));
        mvc.perform(post("/api/v1/logs/search/stats").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"from\":\"2030-01-01T00:00:00Z\",\"to\":\"2030-01-02T00:00:00Z\",\"bucket\":\"1m\"}"))
                .andExpect(status().isBadRequest()).andExpect(jsonPath("$.error").value("INVALID_QUERY"));
        verifyNoInteractions(reader);
    }

    @Test void statsFailuresKeepTheirCodes() throws Exception {
        for (Object[] c : new Object[][]{{"STATS_TIMEOUT", 504}, {"STATS_MEMORY_LIMIT", 503}, {"STATS_BUSY", 503}, {"STATS_CONFLICT", 503}}) {
            doThrow(stats((String) c[0], (Integer) c[1])).when(reader).stats(any(), anyBoolean());
            var result = mvc.perform(post("/api/v1/logs/search/stats").contentType(MediaType.APPLICATION_JSON).content("{}"))
                    .andExpect(status().is((Integer) c[1])).andExpect(jsonPath("$.error").value((String) c[0]));
            if (c[0].equals("STATS_BUSY")) result.andExpect(header().string("Retry-After", "2"));
            else result.andExpect(header().doesNotExist("Retry-After"));
        }
    }

    private static StatsException stats(String code, int status) {
        return new StatsException(code, status, "synthetic");
    }
}
