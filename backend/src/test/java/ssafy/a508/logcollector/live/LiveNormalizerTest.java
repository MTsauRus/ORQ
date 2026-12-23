package ssafy.a508.logcollector.live;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.InputStream;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

/**
 * 변환 규칙 공용 시험 데이터({@code live/normalize-cases.json})를 프론트 {@code normalizeRecord}와 같은 결과로 통과하는지.
 * 기대값은 프론트 함수가 만든 것(frontend/scripts/check-live-normalize-cases.ts --write)이다.
 */
class LiveNormalizerTest {

    private final ObjectMapper mapper = JsonMapper.builder().build();
    private final LiveNormalizer normalizer = new LiveNormalizer(mapper);

    @TestFactory
    @DisplayName("공용 시험 데이터 — 프론트 normalize.ts와 같은 결과")
    List<DynamicTest> 공용_시험_데이터() throws Exception {
        JsonNode file;
        try (InputStream in = getClass().getResourceAsStream("/live/normalize-cases.json")) {
            assertThat(in).as("fixture").isNotNull();
            file = mapper.readTree(in);
        }
        List<DynamicTest> tests = new ArrayList<>();
        for (JsonNode c : file.get("cases")) {
            tests.add(DynamicTest.dynamicTest(c.get("name").asString(), () -> {
                JsonNode data = c.get("data");
                String dataJson = data == null || data.isNull() ? null : mapper.writeValueAsString(data);
                LiveNormalizer.Result r = normalizer.normalize(c.get("grp").asString(), c.get("ev").asString(), dataJson);
                JsonNode actual = mapper.valueToTree(frontShape(r));
                // IntNode(2950)와 LongNode(2950)는 JsonNode.equals가 다르다고 보므로 값 트리로 바꿔 비교한다
                assertThat(canonical(actual)).isEqualTo(canonical(c.get("expected")));
            }));
        }
        assertThat(tests).hasSizeGreaterThan(40);
        return tests;
    }

    /** JSON 트리 → 값 트리(정수는 모두 Long, 실수는 Double). 숫자 노드 종류 차이를 없앤다. */
    static Object canonical(JsonNode n) {
        if (n == null || n.isNull()) {
            return null;
        }
        if (n.isObject()) {
            Map<String, Object> m = new LinkedHashMap<>();
            n.properties().forEach(e -> m.put(e.getKey(), canonical(e.getValue())));
            return m;
        }
        if (n.isArray()) {
            List<Object> l = new ArrayList<>();
            n.forEach(x -> l.add(canonical(x)));
            return l;
        }
        if (n.isIntegralNumber()) {
            return n.asLong();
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

    /** Java 결과 → 프론트 NormalizeResult 모양. 비교 전용(전송 모양은 LiveBody.writeTo). */
    static Map<String, Object> frontShape(LiveNormalizer.Result r) {
        Map<String, Object> out = new LinkedHashMap<>();
        switch (r) {
            case LiveNormalizer.Invalid i -> {
                out.put("ok", false);
                out.put("reason", i.reason());
            }
            case LiveNormalizer.Unrelated u -> {
                out.put("ok", true);
                out.put("body", null);
            }
            case LiveNormalizer.Heard h -> {
                out.put("ok", true);
                out.put("body", Map.of("k", "heard"));
            }
            case LiveNormalizer.Event e -> {
                out.put("ok", true);
                Map<String, Object> b = new LinkedHashMap<>();
                switch (e.body()) {
                    case LiveBody.Status s -> {
                        b.put("k", "status");
                        b.put("cur", s.curNode());
                        b.put("next", s.nextNode());
                        b.put("dest", s.destNode());
                        b.put("vel", LiveBody.num(s.speedMmS()));
                        b.put("remain", LiveBody.num(s.remainMm()));
                    }
                    case LiveBody.Through t -> {
                        b.put("k", "through");
                        b.put("link", t.linkId());
                        b.put("from", t.fromNode());
                        b.put("to", t.toNode());
                    }
                    case LiveBody.Arrival a -> {
                        b.put("k", "arrival");
                        b.put("node", a.node());
                    }
                    case LiveBody.AtNode n -> {
                        b.put("k", "at-node");
                        b.put("node", n.node());
                        b.put("via", "find-node");
                    }
                    case LiveBody.PassWait w -> {
                        b.put("k", "pass-wait");
                        b.put("link", w.linkId());
                        b.put("node", w.node());
                        b.put("by", w.by());
                        b.put("holder", w.holder());
                        b.put("zcu", w.zcu());
                    }
                    case LiveBody.PassOk ok -> {
                        b.put("k", "pass-ok");
                        b.put("link", ok.linkId());
                        b.put("node", ok.node());
                        b.put("waitMs", LiveBody.num(ok.waitMs()));
                    }
                    case LiveBody.Pause p -> {
                        b.put("k", "pause");
                        b.put("phase", p.phase());
                        b.put("reason", p.reason());
                    }
                    case LiveBody.Go g -> {
                        b.put("k", "go");
                        b.put("from", g.fromNode());
                        b.put("to", g.toNode());
                        b.put("stop", g.stopNode());
                    }
                    case LiveBody.Path p -> {
                        b.put("k", "path");
                        b.put("nodes", p.nodes());
                    }
                    case LiveBody.Heard h -> b.put("k", "heard");
                    case LiveBody.Hoist h -> {
                        b.put("k", "hoist");
                        b.put("hoist", LiveBody.num(h.hoistMm()));
                        b.put("target", LiveBody.num(h.hoistTargetMm()));
                    }
                }
                out.put("body", b);
            }
        }
        return out;
    }

    @Test
    @DisplayName("DSH-524 상태 신호: SEQ/PHASE_SHIFT · ALM/ALARM 만, 위치 변환에는 무관한 줄 그대로, ingest 는 위치 줄과 함께 복사")
    void 상태_신호_규칙() {
        org.assertj.core.api.Assertions.assertThat(LiveNormalizer.isStatusSignal("SEQ", "PHASE_SHIFT")).isTrue();
        org.assertj.core.api.Assertions.assertThat(LiveNormalizer.isStatusSignal("ALM", "ALARM")).isTrue();
        org.assertj.core.api.Assertions.assertThat(LiveNormalizer.isStatusSignal("ALM", "PHASE_SHIFT")).isFalse();
        org.assertj.core.api.Assertions.assertThat(LiveNormalizer.isStatusSignal(null, "ALARM")).isFalse();
        org.assertj.core.api.Assertions.assertThat(LiveNormalizer.isLiveCopied("SEQ", "PHASE_SHIFT")).isTrue();
        org.assertj.core.api.Assertions.assertThat(LiveNormalizer.isLiveCopied("COM", "UNIT_REPORT")).isTrue();
        org.assertj.core.api.Assertions.assertThat(LiveNormalizer.isLiveCopied("HTH", "VITALS")).isFalse();
        LiveNormalizer n = new LiveNormalizer(tools.jackson.databind.json.JsonMapper.builder().build());
        org.assertj.core.api.Assertions.assertThat(n.normalize("SEQ", "PHASE_SHIFT", "{\"mth\":\"MainTask\",\"to\":\"STOP\"}"))
                .isSameAs(LiveNormalizer.Unrelated.INSTANCE);
    }

    @Test
    @DisplayName("DSH-524 상태 신호 해석: MAIN 시퀀스 변경만 상태로, 하위 시퀀스는 무시, 알람은 발생 · 해제")
    void 상태_신호_해석() {
        LiveNormalizer n = new LiveNormalizer(tools.jackson.databind.json.JsonMapper.builder().build());
        org.assertj.core.api.Assertions.assertThat(n.statusSignal("SEQ", "PHASE_SHIFT", "{\"mth\":\"MainTask\",\"from\":\"READY\",\"to\":\"STOP\"}"))
                .isEqualTo(new LiveNormalizer.MainState("STOP"));
        org.assertj.core.api.Assertions.assertThat(n.statusSignal("SEQ", "PHASE_SHIFT", "{\"mth\":\"SideTask\",\"to\":\"SIDE_INIT\"}")).isNull();
        org.assertj.core.api.Assertions.assertThat(n.statusSignal("SEQ", "PHASE_SHIFT", "{\"mth\":\"MainTask\"}")).isNull();
        org.assertj.core.api.Assertions.assertThat(n.statusSignal("ALM", "ALARM", "{\"code\":\"9007\",\"state\":\"set\",\"weight\":\"heavy\"}"))
                .isEqualTo(new LiveNormalizer.AlarmRaised("9007"));
        org.assertj.core.api.Assertions.assertThat(n.statusSignal("ALM", "ALARM", "{\"code\":\"9007\",\"state\":\"clear\",\"lasted_ms\":120000}"))
                .isEqualTo(new LiveNormalizer.AlarmCleared("9007"));
        org.assertj.core.api.Assertions.assertThat(n.statusSignal("ALM", "ALARM", "{\"code\":\"9007\"}")).isNull();
        // DSH-527 로그의 알람 코드는 숫자다 — 문자열과 같은 코드로 읽는다. 코드가 없거나 이상하면 코드 없이
        org.assertj.core.api.Assertions.assertThat(n.statusSignal("ALM", "ALARM", "{\"code\":9007,\"state\":\"set\",\"name\":\"SAMPLE_CLAW_TIMEOUT\"}"))
                .isEqualTo(new LiveNormalizer.AlarmRaised("9007"));
        org.assertj.core.api.Assertions.assertThat(n.statusSignal("ALM", "ALARM", "{\"code\":9007.0,\"state\":\"clear\"}"))
                .isEqualTo(new LiveNormalizer.AlarmCleared("9007"));
        org.assertj.core.api.Assertions.assertThat(n.statusSignal("ALM", "ALARM", "{\"code\":-3,\"state\":\"set\"}"))
                .isEqualTo(new LiveNormalizer.AlarmRaised(null));
        org.assertj.core.api.Assertions.assertThat(n.statusSignal("ALM", "ALARM", "{\"state\":\"set\"}"))
                .isEqualTo(new LiveNormalizer.AlarmRaised(null));
        org.assertj.core.api.Assertions.assertThat(n.statusSignal("COM", "UNIT_REPORT", "{\"at_point\":1}")).isNull();
        org.assertj.core.api.Assertions.assertThat(n.statusSignal("SEQ", "PHASE_SHIFT", "not json")).isNull();
    }

    @Test
    @DisplayName("DSH-524 오류 비율: ERROR · FATAL 만 오류, 수신 요약의 줄 수는 앞머리가 맞을 때만 읽는다")
    void 수신_요약_건수() {
        assertThat(LiveNormalizer.isErrorLevel("ERROR")).isTrue();
        assertThat(LiveNormalizer.isErrorLevel("fatal")).isTrue();
        assertThat(LiveNormalizer.isErrorLevel("WARN")).isFalse();
        assertThat(LiveNormalizer.isErrorLevel(null)).isFalse();
        LiveNormalizer n = new LiveNormalizer(JsonMapper.builder().build());
        assertThat(n.heardCounts("{\"heard_lines\":12,\"heard_errors\":3}")).containsExactly(12, 3);
        assertThat(n.heardCounts("{\"heard_lines\":5,\"heard_errors\":0}")).containsExactly(5, 0);
        assertThat(n.heardCounts("{\"heard_lines\":2,\"heard_errors\":9}")).as("오류는 줄 수로 자른다").containsExactly(2, 2);
        assertThat(n.heardCounts("{\"heard_lines\":0,\"heard_errors\":0}")).isNull();
        assertThat(n.heardCounts("{\"cpu\":1,\"heard_lines\":3}")).as("요약이 아닌 줄").isNull();
        assertThat(n.heardCounts(null)).isNull();
    }
}
