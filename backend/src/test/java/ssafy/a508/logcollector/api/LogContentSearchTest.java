package ssafy.a508.logcollector.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import ssafy.a508.logcollector.store.LogReader.StoredLog;
import tools.jackson.databind.json.JsonMapper;

class LogContentSearchTest {
    private final JsonMapper mapper = JsonMapper.builder().build();
    private final Clock clock = Clock.fixed(Instant.parse("2030-01-02T00:00:00Z"), ZoneOffset.UTC);

    private LogSearchQuery query(String json) {
        return LogSearchQuery.of(mapper.readValue(json, LogSearchQuery.Request.class), clock);
    }

    @Test
    void 기본은_전체_장비의_최근_하루() {
        var q = query("{}");
        assertThat(q.deviceIds()).isEmpty();
        assertThat(q.from()).isEqualTo(Instant.parse("2030-01-01T00:00:00Z"));
        assertThat(q.to()).isEqualTo(clock.instant());
        assertThat(q.limit()).isEqualTo(100);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{\"from\":\"2029-12-25T00:00:00Z\"}",
            "{\"from\":\"2030-01-02T00:00:00Z\"}",
            "{\"from\":\"2030-01-01T00:00:00+09:00\"}",
            "{\"from\":\"2030-01-01T00:00:00.000001Z\"}",
            "{\"deviceIds\":[]}", "{\"deviceIds\":[\"bad id\"]}",
            "{\"limit\":501}", "{\"text\":\"---\"}",
            "{\"text\":\"a\",\"textMode\":\"regex\"}",
            "{\"text\":\"a\",\"textMode\":\"contains\"}",
            "{\"dataConditions\":[{\"path\":\"raw\",\"op\":\"eq\",\"value\":\"secret\"}]}",
            "{\"dataConditions\":[{\"path\":\"core_heat\",\"op\":\"gte\",\"value\":\"80\"}]}",
            "{\"dataConditions\":[{\"path\":\"seq\",\"op\":\"eq\",\"value\":9007199254740992}]}"
    })
    void 위험한_범위와_지원하지_않는_조건은_거절(String json) {
        assertThatThrownBy(() -> query(json)).isInstanceOf(BadQueryException.class);
    }

    @Test
    void 토큰은_Unicode와_밑줄을_보존하고_중복은_제거() {
        assertThat(query("{\"text\":\"한글 SAMPLE_CLAW_TIMEOUT 한글\"}").tokens())
                .isEqualTo(List.of("한글", "SAMPLE_CLAW_TIMEOUT"));
    }

    @Test
    void 알수없는_검색_필드를_묵시적으로_무시하지_않는다() {
        assertThatThrownBy(() -> query("{\"raw\":\"needle\"}")).isInstanceOf(RuntimeException.class);
    }

    @Test
    void 커서는_조건과_동률_정렬_키에_묶인다() {
        var q = query("{\"limit\":2}");
        var row = new StoredLog("TEST-A", "same/source.jsonl", 42, "SideLogger", "SIDEA",
                Instant.parse("2030-01-01T00:00:01Z"), "raw", "INFO", "DEV", "NOTES", "VALID", "",
                clock.instant(), clock.instant(), mapper.createObjectNode(), "synthetic", "none");
        var codec = new LogCursorCodec(mapper);
        String cursor = codec.encode(q, row);
        var decoded = codec.decode(query("{\"limit\":2,\"cursor\":\"" + cursor + "\"}"));
        assertThat(decoded.source()).isEqualTo(row.source());
        assertThat(decoded.offset()).isEqualTo(42);
        assertThatThrownBy(() -> codec.decode(query("{\"limit\":3,\"cursor\":\"" + cursor + "\"}")))
                .isInstanceOf(BadQueryException.class);
        assertThatThrownBy(() -> codec.decode(query("{\"cursor\":\"invalid\"}")))
                .isInstanceOf(BadQueryException.class);
    }
}
