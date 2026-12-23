package ssafy.a508.logcollector.live;

import java.util.ArrayList;
import java.util.List;

import ssafy.a508.logcollector.schema.Names;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * 로그 한 줄(event_group · event_name · data_json) → 위치 이벤트. 규칙의 원본은 프론트 {@code normalize.ts}의 {@code normalizeRecord}이고,
 * 공용 시험 데이터({@code src/test/resources/live/normalize-cases.json})로 양쪽이 같은지 확인한다. 규칙을 바꾸면 프론트와 같이 바꾼다.
 *
 * <ul>
 *   <li>번호(노드 · 링크)는 양의 정수만 인정한다. 0 · 음수 · 실수 · 문자열은 없는 값이다.</li>
 *   <li>위치 관련 이벤트인데 필수 필드가 없으면 {@link Invalid}(이유 = 필드 이름). 서버는 그 줄을 보내지 않고 수신 시각만 반영한다.</li>
 *   <li>위치와 무관한 grp/ev는 {@link Unrelated}. 관련 이벤트지만 위치가 없는 것(at_point 없는 상태 송신 등)은 {@link Heard}.</li>
 * </ul>
 */
public class LiveNormalizer {

    private final ObjectMapper mapper;

    public LiveNormalizer(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    public sealed interface Result permits Event, Heard, Unrelated, Invalid {
    }

    /** 위치 · 명령 · 상태 이벤트(pause 포함 — 보낼지는 {@link LiveBody#sendable()}). */
    public record Event(LiveBody body) implements Result {
    }

    /** 위치 관련 이벤트지만 위치 정보가 없음(수신 기록만). */
    public record Heard() implements Result {
        public static final Heard INSTANCE = new Heard();
    }

    /** 위치와 무관한 로그. */
    public record Unrelated() implements Result {
        public static final Unrelated INSTANCE = new Unrelated();
    }

    /** 위치 관련 이벤트인데 필수 필드 결함. reason은 필드 이름. */
    public record Invalid(String reason) implements Result {
    }

    /**
     * 위치 관련 7종(COM/UNIT_REPORT · MOT/GATE_CHECK · MOT/REACHED · SEQ/LOCATE · MOT/HALT · MOT/MOVE_ORDER · MOT/ROUTE_PLAN)인가.
     * 나머지는 data를 볼 필요 없이 {@link Unrelated}다. ingest가 위치 전용 토픽에 복사할 줄을 고를 때도 이것을 쓴다(SRV-215).
     */
    public static boolean isPositional(String eventGroup, String eventName) {
        if (eventGroup == null || eventName == null) {
            return false;
        }
        return switch (Names.event(eventGroup, eventName)) {
            case "UNIT_REPORT" -> eventGroup.equals("COM");
            case "GATE_CHECK", "REACHED", "HALT", "MOVE_ORDER", "ROUTE_PLAN" -> eventGroup.equals("MOT");
            case "LOCATE" -> eventGroup.equals("SEQ");
            default -> false;
        };
    }

    /** 차량 상태 판정에 쓰는 MAIN 시퀀스 이름(PHASE_SHIFT.mth) */
    public static final String MAIN_SEQUENCE = "MainTask";

    /**
     * DSH-524 상태 신호(위치와 무관하지만 차량 상태 판정에 쓰는 줄): SEQ/PHASE_SHIFT(MAIN · 하위 시퀀스 상태 변경) · ALM/ALARM(알람 발생 · 해제).
     * ingest 가 위치 줄과 함께 위치 전용 토픽에 그대로 복사하고, 허브는 {@link #statusSignal}로 읽어 차량별 MAIN 상태 · 알람을 남긴다.
     * 위치 변환({@link #normalize})에는 들어가지 않는다(무관한 줄 — 화면 계약 · 공용 시험 데이터 그대로).
     */
    public static boolean isStatusSignal(String eventGroup, String eventName) {
        String name = Names.event(eventGroup, eventName);
        return ("SEQ".equals(eventGroup) && "PHASE_SHIFT".equals(name)) || ("ALM".equals(eventGroup) && "ALARM".equals(name));
    }

    /**
     * DSH-531 이재 신호: TRF/LIFT_ORDER(호이스트 · 슬라이드 목표) · TRF/LIFT_SAMPLE(실제 호이스트 · 슬라이드 위치, 이재가 움직이는 동안
     * 약 0.1초마다). 허브가 {@code hoist} 이벤트로 그대로 넘겨 3D 견학이 로그대로 호이스트를 그린다(위치 계산에는 안 쓴다).
     */
    public static boolean isTransferSignal(String eventGroup, String eventName) {
        String name = Names.event(eventGroup, eventName);
        return "TRF".equals(eventGroup) && ("LIFT_ORDER".equals(name) || "LIFT_SAMPLE".equals(name));
    }

    /** ingest 가 위치 전용 토픽에 그대로 복사할 줄: 위치 관련 7종 + 상태 신호(DSH-524) + 이재 신호(DSH-531) */
    public static boolean isLiveCopied(String eventGroup, String eventName) {
        return isPositional(eventGroup, eventName) || isStatusSignal(eventGroup, eventName) || isTransferSignal(eventGroup, eventName);
    }

    /** DSH-524 상태 신호 하나. 상태 신호가 아니거나 읽을 값이 없으면 null */
    public sealed interface StatusSignal permits MainState, AlarmRaised, AlarmCleared {
    }

    /** MAIN 시퀀스가 이 상태로 바뀜(READY · DRIVING · LOADING · UNLOADING · STOP …) */
    public record MainState(String state) implements StatusSignal {
    }

    /** 알람 발생(state=set) */
    public record AlarmRaised(String code) implements StatusSignal {
    }

    /** 알람 해제(state=clear) */
    public record AlarmCleared(String code) implements StatusSignal {
    }

    /** DSH-524 오류 비율의 ERROR 줄: ERROR · FATAL(대소문자 무시) — 저장 쪽 오류 수와 같은 기준 */
    public static boolean isErrorLevel(String level) {
        return "ERROR".equalsIgnoreCase(level) || "FATAL".equalsIgnoreCase(level);
    }

    /** ingest 수신 요약의 data 앞머리. 요약이 아닌 줄은 이것으로 시작하지 않아 data 를 열지 않는다 */
    public static final String HEARD_COUNTS_PREFIX = "{\"heard_lines\":";

    /**
     * DSH-524 ingest 수신 요약이 실어 온 그 요청의 줄 수 {줄 수, ERROR 줄 수}. 요약이 아니거나 값이 이상하면 null(그 줄 하나로 센다).
     * ERROR 수는 0 ~ 줄 수로 자른다.
     */
    public int[] heardCounts(String dataJson) {
        if (dataJson == null || !dataJson.startsWith(HEARD_COUNTS_PREFIX)) {
            return null;
        }
        JsonNode d = data(dataJson);
        Integer n = integer(d, "heard_lines");
        if (n == null) {
            return null;
        }
        Integer e = integer(d, "heard_errors");
        return new int[] {n, e == null ? 0 : Math.min(e, n)};
    }

    public StatusSignal statusSignal(String eventGroup, String eventName, String dataJson) {
        if (!isStatusSignal(eventGroup, eventName)) {
            return null;
        }
        JsonNode d = data(dataJson);
        if ("PHASE_SHIFT".equals(Names.event(eventGroup, eventName))) {
            String to = string(d, "to");
            return Names.value(MAIN_SEQUENCE).equals(text(d, "mth")) && to != null ? new MainState(to) : null;
        }
        String state = text(d, "state");
        if ("set".equals(state)) {
            return new AlarmRaised(alarmCode(d));
        }
        return "clear".equals(state) ? new AlarmCleared(alarmCode(d)) : null;
    }

    /** DSH-527 알람 코드: 로그는 숫자(9007), 문자열("9007")도 받는다. 없거나 정수가 아니면 null */
    static String alarmCode(JsonNode d) {
        JsonNode v = d.get("code");
        if (v == null) {
            return null;
        }
        if (v.isNumber()) {
            Integer n = integer(v);
            return n == null ? null : Integer.toString(n);
        }
        if (v.isString()) {
            String s = v.asString().strip();
            return s.isEmpty() ? null : s;
        }
        return null;
    }

    public Result normalize(String eventGroup, String eventName, String dataJson) {
        if (isTransferSignal(eventGroup, eventName)) {
            JsonNode d = data(dataJson);
            return "LIFT_ORDER".equals(Names.event(eventGroup, eventName))
                ? new Event(new LiveBody.Hoist(null, null, number(d, "lift_goal"), number(d, "shift_goal")))
                : new Event(new LiveBody.Hoist(number(d, "lift_pos"), number(d, "shift_pos"), null, null));
        }
        // 무관한 이벤트는 data를 해석하지 않는다(전체 로그의 대부분).
        if (!isPositional(eventGroup, eventName)) {
            return Unrelated.INSTANCE;
        }
        String key = eventGroup + "/" + Names.event(eventGroup, eventName);
        JsonNode d = data(dataJson);
        try {
            return switch (key) {
                case "COM/UNIT_REPORT" -> {
                    Integer cur = integer(d, "at_point");
                    if (cur == null) {
                        yield Heard.INSTANCE;
                    }
                    yield new Event(new LiveBody.Status(cur, integer(d, "ahead_point"), number(d, "gap_mm"), number(d, "vel"),
                            integer(d, "goal_point")));
                }
                case "MOT/GATE_CHECK" -> {
                    String pc = text(d, "gate");
                    int link = need(integer(d, "edge_id"), "edge_id");
                    if ("through".equals(pc)) {
                        yield new Event(new LiveBody.Through(link, need(integer(d, "src_point"), "src_point"),
                                need(integer(d, "dst_point"), "dst_point")));
                    }
                    if ("blocked".equals(pc)) {
                        String by = string(d, "by");
                        yield new Event(new LiveBody.PassWait(link, need(integer(d, "node"), "node"), by == null ? "unknown" : by,
                                string(d, "holder"), string(d, "zcu")));
                    }
                    if ("approved".equals(pc)) {
                        yield new Event(new LiveBody.PassOk(link, need(integer(d, "node"), "node"), number(d, "held_ms")));
                    }
                    yield Heard.INSTANCE;
                }
                case "MOT/REACHED" -> new Event(new LiveBody.Arrival(need(integer(d, "node"), "node")));
                case "SEQ/LOCATE" -> {
                    Integer node = integer(d, "node");
                    if ("end".equals(text(d, "phase")) && "ok".equals(text(d, "result")) && node != null) {
                        yield new Event(new LiveBody.AtNode(node));
                    }
                    yield Heard.INSTANCE;
                }
                case "MOT/HALT" -> {
                    String phase = text(d, "phase");
                    if (!"start".equals(phase) && !"end".equals(phase)) {
                        yield new Invalid("phase");
                    }
                    yield new Event(new LiveBody.Pause(phase, string(d, "reason")));
                }
                case "MOT/MOVE_ORDER" -> new Event(new LiveBody.Go(need(integer(d, "src_point"), "src_point"),
                        need(integer(d, "dst_point"), "dst_point"), integer(d, "halt_point")));
                case "MOT/ROUTE_PLAN" -> {
                    JsonNode path = d.get(Names.field("path"));
                    if (path == null || !path.isArray()) {
                        yield Heard.INSTANCE;
                    }
                    List<Integer> nodes = new ArrayList<>(path.size());
                    for (JsonNode n : path) {
                        Integer v = integer(n);
                        if (v == null) {
                            yield new Invalid("path");
                        }
                        nodes.add(v);
                    }
                    if (nodes.size() < 2) {
                        yield new Invalid("path");
                    }
                    yield new Event(new LiveBody.Path(nodes));
                }
                default -> Unrelated.INSTANCE;
            };
        } catch (MissingField e) {
            return new Invalid(e.field);
        }
    }

    /** data가 없거나 객체가 아니면 빈 객체로 본다(프론트 {@code r.data ?? {}}). */
    private JsonNode data(String dataJson) {
        if (dataJson == null || dataJson.isEmpty()) {
            return mapper.createObjectNode();
        }
        try {
            JsonNode node = mapper.readTree(dataJson);
            return node != null && node.isObject() ? node : mapper.createObjectNode();
        } catch (JacksonException e) {
            return mapper.createObjectNode();
        }
    }

    /** 프론트 {@code int}: 정수이고 0보다 큰 숫자만. 7.0처럼 소수부 없는 실수 표기는 JS와 같이 정수로 본다. */
    static Integer integer(JsonNode d, String field) {
        return integer(d.get(Names.field(field)));
    }

    static Integer integer(JsonNode v) {
        if (v == null || !v.isNumber()) {
            return null;
        }
        double x = v.doubleValue();
        if (!Double.isFinite(x) || x != Math.rint(x) || x <= 0 || x > Integer.MAX_VALUE) {
            return null;
        }
        return (int) x;
    }

    /** 프론트 {@code num}: 유한한 숫자. */
    static Double number(JsonNode d, String field) {
        JsonNode v = d.get(Names.field(field));
        if (v == null || !v.isNumber()) {
            return null;
        }
        double x = v.doubleValue();
        return Double.isFinite(x) ? x : null;
    }

    /** 프론트 {@code str}: 비어 있지 않은 문자열. */
    static String string(JsonNode d, String field) {
        JsonNode v = d.get(Names.field(field));
        if (v == null || !v.isString()) {
            return null;
        }
        String s = v.asString();
        return s.isEmpty() ? null : s;
    }

    /** 값 비교용 문자열(빈 문자열도 그대로). */
    private static String text(JsonNode d, String field) {
        JsonNode v = d.get(Names.field(field));
        return v != null && v.isString() ? v.asString() : null;
    }

    private static int need(Integer v, String field) {
        if (v == null) {
            throw new MissingField(field);
        }
        return v;
    }

    private static final class MissingField extends RuntimeException {
        final String field;

        MissingField(String field) {
            super(field, null, false, false);
            this.field = field;
        }
    }
}
