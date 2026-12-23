package ssafy.a508.logcollector.live;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import ssafy.a508.logcollector.pipeline.LogEvent;

/**
 * DSH-514 F1 서버 · 프론트 공통 검증 데이터({@code frontend/scripts/fixtures/live-contract-vectors.json}, MR !65)를 서버 변환이 통과하는지.
 *
 * <ul>
 *   <li>tracker 변형(role contract): 입력 로그 줄마다 서버가 보내는 이벤트(또는 보내지 않음)가 {@code expected.contract.results}와 같다.</li>
 *   <li>snapshot 변형(role contract, rule v0.3-draft): 입력을 반영한 Snapshot 차량이 {@code expected.contract.snapshotVehicle}과 같다.
 *       링크 길이는 파일의 시험 맵({@code map.links})을 쓴다(D1).</li>
 *   <li>위험 예시(role risk) · 수신 모듈(feed) 변형은 프론트 몫이라 보지 않는다.</li>
 * </ul>
 * 데이터의 변환 기준선(줄이기 끔 · 받은 순서 seq · D3 걸러내기)에 맞춰 heard 합치기를 끈다(heard-interval 0).
 * 파일은 프론트 쪽에 있다 — 없으면(그 MR 병합 전) 건너뛴다. 경로는 {@code -Doht.live.vectors=...}로 바꿀 수 있다.
 */
class LiveContractVectorsTest {

    private static final Path DEFAULT = Path.of("..", "frontend", "scripts", "fixtures", "live-contract-vectors.json");
    private final ObjectMapper mapper = JsonMapper.builder().build();
    private final LiveProperties baseline = new LiveProperties(true, "t", "b", Duration.ofMinutes(5), Duration.ofMillis(200),
            Duration.ofSeconds(2), 32, 4, 256, Duration.ZERO, Duration.ofMinutes(5), 8, 128, Duration.ofMillis(500), 2000, 64);

    @TestFactory
    @DisplayName("공용 검증 데이터(live-contract-vectors.json) — 서버 변환 · Snapshot이 계약상 기대와 같다")
    List<DynamicTest> 공통_검증_데이터() throws Exception {
        Path file = Path.of(System.getProperty("oht.live.vectors", DEFAULT.toString()));
        assumeTrue(Files.isRegularFile(file), "공통 검증 데이터 없음(MR !65 병합 전): " + file.toAbsolutePath());
        JsonNode root = mapper.readTree(file.toFile());
        Map<Long, Integer> lengths = new HashMap<>();
        for (JsonNode l : root.get("map").get("links")) {
            lengths.put(LinkLengths.key(l.get("from").asInt(), l.get("to").asInt()), l.get("lengthMm").asInt());
        }
        LinkLengths links = LinkLengths.of(lengths);

        List<DynamicTest> tests = new ArrayList<>();
        for (JsonNode c : root.get("cases")) {
            String id = c.get("id").asString();
            for (JsonNode v : iterable(c.get("tracker"))) {
                if (!"contract".equals(text(v, "role")) || (v.has("convert") && !v.get("convert").isNull())) {
                    continue;
                }
                tests.add(DynamicTest.dynamicTest(id + " · " + v.get("name").asString(), () -> {
                    LiveState state = new LiveState(new LiveNormalizer(mapper), baseline, links);
                    List<Object> actual = new ArrayList<>();
                    for (JsonNode line : v.get("input").get("lines")) {
                        LiveEvent e = state.apply(logEvent(line), 0);
                        actual.add(e == null ? "dropped" : canonical(mapper.valueToTree(e.wire())));
                    }
                    List<Object> expected = new ArrayList<>();
                    for (JsonNode r : v.get("expected").get("contract").get("results")) {
                        expected.add(r.has("sent") ? canonical(r.get("sent")) : "dropped");
                    }
                    assertThat(actual).isEqualTo(expected);
                }));
            }
            for (JsonNode v : iterable(c.get("snapshot"))) {
                if (!"contract".equals(text(v, "role")) || !"v0.3-draft".equals(text(v, "rule"))) {
                    continue;
                }
                tests.add(DynamicTest.dynamicTest(id + " · Snapshot · " + v.get("name").asString(), () -> {
                    LiveState state = new LiveState(new LiveNormalizer(mapper), baseline, links);
                    long last = Long.MIN_VALUE;
                    for (JsonNode line : v.get("input").get("lines")) {
                        LogEvent l = logEvent(line);
                        last = Math.max(last, l.eventTime().toEpochMilli());
                        state.apply(l, 0);
                    }
                    List<Map<String, Object>> vehicles = state.snapshotVehicles(last);
                    assertThat(vehicles).hasSize(1);
                    assertThat(canonical(mapper.valueToTree(vehicles.getFirst())))
                            .isEqualTo(canonical(v.get("expected").get("contract").get("snapshotVehicle")));
                }));
            }
        }
        assertThat(tests).as("계약 변형이 하나도 없음 — 파일 형식이 바뀌었는지 확인").isNotEmpty();
        return tests;
    }

    /** 입력 로그 줄(Kafka 메시지 필드 이름, data는 객체) → 메시지 v1 */
    private LogEvent logEvent(JsonNode line) {
        Instant t = Instant.parse(line.get("event_time").asString());
        JsonNode data = line.get("data");
        String dataJson = data == null || data.isNull() ? null : mapper.writeValueAsString(data);
        return new LogEvent(LogEvent.SCHEMA_VERSION, line.get("device_id").asString(), line.get("source").asString(),
                line.get("offset").asLong(), "normalized", line.get("log_type").asString(), t, t, t, LogEvent.TIME_FROM_RAW,
                "INFO", line.get("event_group").asString(), line.get("event_name").asString(), dataJson, "VALID", null, "{}");
    }

    private static Iterable<JsonNode> iterable(JsonNode arr) {
        return arr == null || arr.isNull() ? List.of() : arr;
    }

    private static String text(JsonNode n, String field) {
        JsonNode v = n.get(field);
        return v == null || v.isNull() ? null : v.asString();
    }

    /** 숫자 노드 종류(int · long · double) 차이를 없앤 값 트리 */
    static Object canonical(JsonNode n) {
        if (n == null || n.isNull()) {
            return null;
        }
        if (n.isObject()) {
            Map<String, Object> m = new LinkedHashMap<>();
            n.properties().stream().sorted(Map.Entry.comparingByKey())
                    .forEach(e -> m.put(e.getKey(), canonical(e.getValue())));
            return m;
        }
        if (n.isArray()) {
            List<Object> l = new ArrayList<>();
            n.forEach(x -> l.add(canonical(x)));
            return l;
        }
        if (n.isNumber()) {
            double d = n.doubleValue();
            return d == Math.rint(d) ? (Object) (long) d : (Object) d;
        }
        if (n.isBoolean()) {
            return n.asBoolean();
        }
        return n.asString();
    }
}
