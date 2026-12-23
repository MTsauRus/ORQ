package ssafy.a508.logcollector.pipeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import ssafy.a508.logcollector.pipeline.NoiseRules.Episode;
import ssafy.a508.logcollector.pipeline.NoiseRules.Event;
import ssafy.a508.logcollector.pipeline.NoiseRules.Rule;
import tools.jackson.databind.json.JsonMapper;

class NoiseRulesTest {

    private final JsonMapper mapper = JsonMapper.builder().build();

    @Test
    @DisplayName("기본 규칙 파일 noise-v1: 주기 스냅샷 DEBUG 10종 + 통과 대기 WARN blocked(같은 노드 · 1초 구간)")
    void 기본_규칙() {
        NoiseRules rules = new NoiseRules(mapper);

        assertThat(rules.version()).isEqualTo("noise-v1");
        assertThat(rules.rules()).hasSize(2);
        Rule periodic = rules.rules().get(0);
        assertThat(periodic.noiseClass()).isEqualTo(NoiseRules.PERIODIC);
        assertThat(periodic.level()).isEqualTo("DEBUG");
        assertThat(periodic.events()).hasSize(10).contains(new Event("MOT", "RUN_SAMPLE"), new Event("DEV", "LOOP_STATS"));
        assertThat(periodic.episode()).isNull();

        Rule repeat = rules.rules().get(1);
        assertThat(repeat.noiseClass()).isEqualTo(NoiseRules.REPEAT);
        assertThat(repeat.events()).containsExactly(new Event("MOT", "GATE_CHECK"));
        assertThat(repeat.data()).containsEntry("gate", "blocked");
        assertThat(repeat.episode()).isEqualTo(new Episode("node", 1000));
        assertThat(rules.episodeRules()).containsExactly(repeat);
    }

    @Test
    @DisplayName("분류 식: 형식 오류를 먼저 none으로 거르고, 규칙 순서대로, 아무것도 안 맞으면 none")
    void 분류_식() {
        NoiseRules rules = new NoiseRules(mapper, """
                {"version": "t-1", "rules": [
                  {"class": "periodic", "level": "DEBUG", "events": ["DEV/LOOP_STATS", "POS/TAG_READ"]},
                  {"class": "repeat", "level": "WARN", "events": ["MOT/GATE_CHECK"],
                   "data": {"gate": "blocked", "by": "speed"}}]}
                """);

        assertThat(rules.classExpression()).isEqualTo("multiIf(parse_status != 'VALID', 'none', "
                + "level = 'DEBUG' AND (event_group, event_name) IN (('DEV', 'LOOP_STATS'), ('POS', 'TAG_READ')), 'periodic', "
                + "level = 'WARN' AND event_group = 'MOT' AND event_name = 'GATE_CHECK'"
                + " AND dynamicElement(data.`by`, 'String') = 'speed'"
                + " AND dynamicElement(data.`gate`, 'String') = 'blocked', 'repeat', "
                + "'none')");
        assertThat(rules.classExpression()).doesNotContain("data_json", "toJSONString", "JSONMergePatch");
        assertThat(rules.classExpression(false))
                .contains("JSONExtractString(failure_data, 'by') = 'speed'",
                        "JSONExtractString(failure_data, 'gate') = 'blocked'")
                .doesNotContain("dynamicElement", "data_json");
    }

    @ParameterizedTest
    @ValueSource(strings = {"mth", "result", "err", "reason", "carrier_id", "carrier", "port_id", "node", "name"})
    @DisplayName("승격된 키의 원래 존재 여부를 추측하는 노이즈 규칙은 시작 시 거부한다")
    void 승격된_키는_본문_조건으로_추측하지_않음(String key) {
        String json = """
                {"version":"t-1","rules":[{"class":"repeat","level":"WARN",
                "events":["MOT/GATE_CHECK"],"data":{"%s":"synthetic"}}]}
                """.formatted(key);
        assertThatThrownBy(() -> new NoiseRules(mapper, json))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("not a promoted key");
    }

    @Test
    @DisplayName("목록 조건: include는 조건 없음, exclude는 none만, only는 none 아닌 것만")
    void 목록_조건() {
        assertThat(NoiseRules.filterCondition(NoiseFilter.INCLUDE, "nc")).isEmpty();
        assertThat(NoiseRules.filterCondition(NoiseFilter.EXCLUDE, "nc")).isEqualTo(" AND nc = 'none'");
        assertThat(NoiseRules.filterCondition(NoiseFilter.ONLY, "nc")).isEqualTo(" AND nc != 'none'");
        assertThat(List.of(NoiseFilter.values())).extracting(NoiseFilter::value)
                .containsExactly("include", "exclude", "only");
        assertThat(NoiseFilter.fromValue("EXCLUDE")).isNull();
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // 오류는 숨길 수 없다
            "{\"version\":\"t\",\"rules\":[{\"class\":\"periodic\",\"level\":\"ERROR\",\"events\":[\"DEV/LOOP_STATS\"]}]}",
            "{\"version\":\"t\",\"rules\":[{\"class\":\"periodic\",\"level\":\"FATAL\",\"events\":[\"DEV/LOOP_STATS\"]}]}",
            // 알 수 없는 분류 · 신호를 규칙으로 만들기
            "{\"version\":\"t\",\"rules\":[{\"class\":\"none\",\"level\":\"DEBUG\",\"events\":[\"DEV/LOOP_STATS\"]}]}",
            // SQL에 상수로 들어가는 값의 문자 제한
            "{\"version\":\"t\",\"rules\":[{\"class\":\"periodic\",\"level\":\"DEBUG\",\"events\":[\"DEV/LOOP_STATS') OR (1\"]}]}",
            "{\"version\":\"t\",\"rules\":[{\"class\":\"repeat\",\"level\":\"WARN\",\"events\":[\"MOT/GATE_CHECK\"],"
                    + "\"data\":{\"gate\":\"x' OR '1'='1\"}}]}",
            "{\"version\":\"t\",\"rules\":[{\"class\":\"repeat\",\"level\":\"WARN\",\"events\":[\"MOT/GATE_CHECK\"],"
                    + "\"data\":{\"Bad-Key\":\"blocked\"}}]}",
            // 구조
            "{\"version\":\"t\",\"rules\":[]}",
            "{\"version\":\"T 1\",\"rules\":[{\"class\":\"periodic\",\"level\":\"DEBUG\",\"events\":[\"DEV/LOOP_STATS\"]}]}",
            "{\"version\":\"t\",\"rules\":[{\"class\":\"periodic\",\"level\":\"DEBUG\",\"events\":[]}]}",
            "{\"version\":\"t\",\"rules\":[{\"class\":\"periodic\",\"level\":\"DEBUG\",\"events\":[\"dev/perf\"]}]}",
            "{\"version\":\"t\",\"rules\":[{\"class\":\"repeat\",\"level\":\"WARN\",\"events\":[\"MOT/GATE_CHECK\"],"
                    + "\"episode\":{\"key\":\"node\",\"maxGapMs\":0}}]}",
            "{\"version\":\"t\",\"rules\":[{\"class\":\"repeat\",\"level\":\"WARN\",\"events\":[\"MOT/GATE_CHECK\"],"
                    + "\"episode\":{\"key\":\"node\",\"maxGapMs\":60001}}]}"})
    @DisplayName("잘못된 규칙(ERROR · FATAL 숨기기, 허용 밖 문자, 빈 목록, 구간 범위 밖)은 시작에 실패한다")
    void 잘못된_규칙(String json) {
        assertThatThrownBy(() -> new NoiseRules(mapper, json))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageStartingWith("noise rules: ");
    }
}
