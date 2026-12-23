package ssafy.a508.logcollector.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.query.GenericRecord;
import com.clickhouse.client.api.query.QuerySettings;

import ssafy.a508.logcollector.pipeline.NoiseFilter;
import ssafy.a508.logcollector.pipeline.NoiseRules;
import ssafy.a508.logcollector.store.NoiseReader.NoiseSummary;
import tools.jackson.databind.json.JsonMapper;

/** BUF-304: 조회 SQL에 노이즈 식 · 조건이 들어가고 사용자 입력은 서버 파라미터로만 가는지, 결과를 어떻게 합치는지. */
class NoiseQueryTest {

    private static final Instant FROM = Instant.parse("2030-01-01T00:00:00Z");
    private static final Instant TO = Instant.parse("2030-01-01T01:00:00Z");
    private static final String DEVICE = "TEST-0001' OR '1'='1";

    private Client client;
    private NoiseRules rules;
    private StoreProperties props;

    @BeforeEach
    void setUp() {
        client = mock(Client.class);
        rules = new NoiseRules(JsonMapper.builder().build());
        props = new StoreProperties(new StoreProperties.Clickhouse("http://x", "u", "p", "oht", "logs",
                Duration.ofSeconds(1), Duration.ofSeconds(7)));
    }

    @SuppressWarnings("unchecked")
    private ArgumentCaptor<Map<String, Object>> params() {
        return ArgumentCaptor.forClass(Map.class);
    }

    @Test
    @DisplayName("목록: FINAL 없이 분류 식을 noise_class로 내고, exclude는 none만 · only는 none 아닌 것만 · include는 조건 없음")
    void 목록_SQL() {
        LogReader reader = new LogReader(client, props, JsonMapper.builder().build(), rules);
        ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Map<String, Object>> params = params();
        when(client.queryAll(sql.capture(), params.capture(), any(QuerySettings.class))).thenReturn(List.of());

        for (NoiseFilter f : NoiseFilter.values()) {
            reader.find(DEVICE, FROM, TO, 500, f);
        }

        List<String> all = sql.getAllValues();
        assertThat(all).allSatisfy(s -> {
            // 결정 0055: FINAL · LIMIT BY 없이 상위 n행만 정렬하고 사본은 LogReader.onePerLine이 거른다
            assertThat(s).contains("FROM logs\n").doesNotContain("FINAL", "LIMIT 1 BY")
                    .contains(rules.classExpression() + " AS noise_class");
            assertThat(s).doesNotContain(DEVICE);
        });
        assertThat(all.get(0)).doesNotContain("AND noise_class");
        assertThat(all.get(1)).contains("AND noise_class = 'none'");
        assertThat(all.get(2)).contains("AND noise_class != 'none'");
        assertThat(params.getValue()).containsEntry("deviceId", DEVICE).containsEntry("limit", 500)
                .containsEntry("fromMs", FROM.toEpochMilli()).containsEntry("toMs", TO.toEpochMilli());
    }

    @Test
    @DisplayName("summary: parse_status × level × noise_class로 세어 세 분포를 각각 합친다. 없는 분류도 0으로, 레벨 없는 줄은 NONE")
    void 요약_합치기() {
        LogReader reader = new LogReader(client, props, JsonMapper.builder().build(), rules);
        List<GenericRecord> rows = List.of(
                rec(Map.of("parse_status", "INVALID", "level", "", "noise_class", "none"), Map.of("n", 2L)),
                rec(Map.of("parse_status", "VALID", "level", "ERROR", "noise_class", "none"), Map.of("n", 10L)),
                rec(Map.of("parse_status", "VALID", "level", "INFO", "noise_class", "periodic"), Map.of("n", 90L)));
        ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
        when(client.queryAll(sql.capture(), anyMap(), any(QuerySettings.class))).thenReturn(rows);

        LogReader.LogSummary s = reader.summarize("TEST-0001", FROM, TO);

        assertThat(sql.getValue()).contains("GROUP BY parse_status, level, noise_class");
        assertThat(sql.getValue()).as("결정 0055: FINAL · 같은 줄 묶기 없이 물리 행을 센다")
                .doesNotContain("FINAL", "any(", "GROUP BY device_id", "optimize_aggregation_in_order");
        assertThat(sql.getValue().indexOf("GROUP BY")).isEqualTo(sql.getValue().lastIndexOf("GROUP BY"));
        assertThat(s.total()).isEqualTo(102);
        assertThat(s.byParseStatus()).containsExactly(Map.entry("INVALID", 2L), Map.entry("VALID", 100L));
        assertThat(s.byNoiseClass()).containsExactly(Map.entry("none", 12L), Map.entry("periodic", 90L),
                Map.entry("repeat", 0L));
        assertThat(s.noiseRules()).isEqualTo("noise-v1");
        assertThat(s.byLevel()).containsExactly(Map.entry("ERROR", 10L), Map.entry("INFO", 90L), Map.entry("NONE", 2L));
    }

    @Test
    @DisplayName("숨긴 로그 요약: 신호는 total에만 더하고, 노이즈 종류마다 건수 · 바이트 · 시각, 반복 대기에는 대기 구간을 붙인다")
    void 숨긴_로그_요약() {
        NoiseReader reader = new NoiseReader(new LogReader(client, props, JsonMapper.builder().build(), rules), props, rules);
        GenericRecord episodes = rec(Map.of("g", "MOT", "e", "GATE_CHECK", "l", "WARN"),
                Map.of("episodes", 3L, "longest_ms", 5968L));
        List<GenericRecord> groups = List.of(
                group("none", "", "", "", 40, 9000),
                group("periodic", "MOT", "RUN_SAMPLE", "DEBUG", 500, 286500),
                group("repeat", "MOT", "GATE_CHECK", "WARN", 96, 17856));
        ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
        when(client.queryAll(sql.capture(), anyMap(), any(QuerySettings.class)))
                .thenReturn(List.of(episodes)).thenReturn(groups);

        NoiseSummary s = reader.summarize("TEST-0001", FROM, TO);

        verify(client, times(2)).queryAll(anyString(), anyMap(), any(QuerySettings.class));
        String episodeSql = sql.getAllValues().get(0);
        assertThat(episodeSql).contains("arraySplit((x, d) -> d > 1000")
                .contains("JSONExtractRaw(data_json, 'node')")
                .contains(rules.classExpression() + " = 'repeat'")
                .contains("dynamicElement(data.`gate`, 'String') = 'blocked'");
        assertThat(sql.getAllValues().get(1)).contains("sum(bytes) AS raw_bytes", "GROUP BY noise_class, g, e, l")
                .doesNotContain("FINAL", "any(", "GROUP BY device_id", "optimize_aggregation_in_order");

        assertThat(s.total()).isEqualTo(636);
        assertThat(s.hidden()).isEqualTo(596);
        assertThat(s.groups()).hasSize(2);
        assertThat(s.groups().get(0).episodes()).isNull();
        assertThat(s.groups().get(0).rawBytes()).isEqualTo(286500);
        assertThat(s.groups().get(1).episodes()).isEqualTo(3);
        assertThat(s.groups().get(1).longestEpisodeMs()).isEqualTo(5968);
        assertThat(s.groups().get(1).firstEventTime()).isEqualTo(Instant.ofEpochMilli(1000));
    }

    @Test
    void legacy_json_condition_keeps_source_column() {
        LogReader reader = new LogReader(client, props, JsonMapper.builder().build(), rules);
        var content = new LogContentSearchReader(reader, props, new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
        ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
        when(client.queryAll(sql.capture(), anyMap(), any(QuerySettings.class))).thenReturn(List.of());
        var condition = new ssafy.a508.logcollector.api.LogSearchQuery.DataCondition("message", "eq",
                JsonMapper.builder().build().readTree("\"synthetic\""));
        for (var conditions : List.of(List.<ssafy.a508.logcollector.api.LogSearchQuery.DataCondition>of(), List.of(condition))) {
            content.search(new ssafy.a508.logcollector.api.LogSearchQuery(FROM, TO, List.of(), List.of(), List.of(),
                    false, null, "tokens", List.of(), conditions, 10, null), null);
        }
        assertThat(sql.getAllValues().get(0)).contains("'' AS data_json");
        assertThat(sql.getAllValues().get(1)).doesNotContain("'' AS data_json")
                .contains("JSONExtractString(data_json, {path0:String})");
    }

    private static GenericRecord group(String cls, String g, String e, String l, long n, long bytes) {
        return rec(Map.of("noise_class", cls, "g", g, "e", e, "l", l),
                Map.of("n", n, "raw_bytes", bytes, "first_ms", 1000L, "last_ms", 2000L));
    }

    private static GenericRecord rec(Map<String, String> strings, Map<String, Long> longs) {
        GenericRecord r = mock(GenericRecord.class);
        strings.forEach((k, v) -> when(r.getString(k)).thenReturn(v));
        longs.forEach((k, v) -> when(r.getLong(k)).thenReturn(v));
        return r;
    }
}
