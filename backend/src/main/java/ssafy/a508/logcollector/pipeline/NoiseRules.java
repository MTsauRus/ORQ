package ssafy.a508.logcollector.pipeline;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import ssafy.a508.logcollector.role.ApiRole;

import ssafy.a508.logcollector.schema.SchemaFiles;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * BUF-304 노이즈 분류 규칙. 저장된 해석 결과(parse_status · level · event_group · event_name · data)로
 * 한 줄을 none(신호) · periodic(주기 스냅샷) · repeat(반복 대기)로 나누는 ClickHouse 식을 만든다.
 *
 * <p>규칙은 {@code resources/noise-rules.json} 한 곳에 있고 bench/noise 측정 도구도 같은 파일을 읽는다.
 * 저장은 그대로 두고 조회할 때만 분류한다. 수신(ingest)과 저장 워커는 이 규칙을 쓰지 않는다.
 *
 * <p>위에서부터 처음 맞는 규칙의 분류를 쓴다. 형식 오류(INVALID)와 어느 규칙에도 맞지 않는 줄은 none이다.
 * ERROR · FATAL 레벨 규칙은 만들 수 없다(오류는 언제나 보이게). 이름 · 값은 정해진 문자만 받아
 * SQL에 상수로 넣는다(사용자 입력이 아니다).
 */
@Component
@ApiRole
public class NoiseRules {

    public static final String RESOURCE = "noise-rules.json";
    public static final String NONE = "none";
    public static final String PERIODIC = "periodic";
    public static final String REPEAT = "repeat";

    private static final Set<String> CLASSES = Set.of(PERIODIC, REPEAT);
    private static final Set<String> LEVELS = Set.of("DEBUG", "INFO", "WARN");
    private static final Set<String> PROMOTED_KEYS = Set.of(
            "mth", "result", "err", "reason", "carrier_id", "carrier", "port_id", "node", "name");
    private static final Pattern VERSION = Pattern.compile("^[a-z0-9][a-z0-9.-]{0,31}$");
    private static final Pattern EVENT = Pattern.compile("^([A-Z][A-Z0-9_]{0,63})/([A-Z][A-Z0-9_]{0,63})$");
    private static final Pattern KEY = Pattern.compile("^[a-z][a-z0-9_]{0,63}$");
    private static final Pattern VALUE = Pattern.compile("^[A-Za-z0-9_.:-]{1,64}$");
    private static final long MAX_GAP_MS = 60_000;

    /** grp/ev 한 쌍. */
    public record Event(String group, String name) {
    }

    /** 반복 대기를 "대기 구간"으로 묶는 기준: data의 key 값이 같고 줄 간격이 maxGapMs 이하이면 같은 구간. */
    public record Episode(String key, long maxGapMs) {
    }

    /**
     * @param data native data의 최상위 문자열 값이 모두 같아야 맞는다(키 이름순). 승격된 키는 지원하지 않는다.
     * @param episode 반복 대기 요약 기준. 없으면 null
     */
    public record Rule(String noiseClass, String level, List<Event> events, Map<String, String> data, Episode episode) {

        /** 이 규칙의 조건(parse_status는 보지 않는다. {@link #classExpression()}이 먼저 거른다). */
        public String condition() {
            return condition(true);
        }

        /** 정상 로그는 필요한 JSON 하위 컬럼만, 실패 로그는 안전하게 정규화한 failure_data를 읽는다. */
        public String condition(boolean nativeJson) {
            StringBuilder sb = new StringBuilder("level = ").append(literal(level)).append(" AND ");
            if (events.size() == 1) {
                Event e = events.getFirst();
                sb.append("event_group = ").append(literal(e.group()))
                        .append(" AND event_name = ").append(literal(e.name()));
            } else {
                sb.append("(event_group, event_name) IN (")
                        .append(events.stream()
                                .map(e -> "(" + literal(e.group()) + ", " + literal(e.name()) + ")")
                                .collect(Collectors.joining(", ")))
                        .append(')');
            }
            data.forEach((k, v) -> {
                sb.append(" AND ");
                if (nativeJson) {
                    sb.append("dynamicElement(data.`").append(k).append("`, 'String')");
                } else {
                    sb.append("JSONExtractString(failure_data, ").append(literal(k)).append(')');
                }
                sb.append(" = ").append(literal(v));
            });
            return sb.toString();
        }
    }

    private final String version;
    private final List<Rule> rules;
    private final String classExpression;
    private final String failureClassExpression;

    /** 스키마 파일 {@value #RESOURCE}를 읽는다. 잘못된 규칙이면 시작에 실패한다. */
    @Autowired
    public NoiseRules(ObjectMapper mapper) {
        this(mapper, readResource());
    }

    /** 테스트 · 도구용: JSON 문자열에서 바로 만든다. */
    public NoiseRules(ObjectMapper mapper, String json) {
        JsonNode root = mapper.readTree(json);
        this.version = text(root, "version", VERSION, "version");
        JsonNode list = root.get("rules");
        if (list == null || !list.isArray() || list.isEmpty()) {
            throw invalid("rules must be a non-empty array");
        }
        List<Rule> parsed = new ArrayList<>();
        for (int i = 0; i < list.size(); i++) {
            parsed.add(rule(list.get(i), "rules[" + i + "]"));
        }
        this.rules = List.copyOf(parsed);
        this.classExpression = buildClassExpression(rules, true);
        this.failureClassExpression = buildClassExpression(rules, false);
    }

    public String version() {
        return version;
    }

    public List<Rule> rules() {
        return rules;
    }

    /** 대기 구간 요약이 있는 규칙. */
    public List<Rule> episodeRules() {
        return rules.stream().filter(r -> r.episode() != null).toList();
    }

    /**
     * 행 하나를 'none' · 'periodic' · 'repeat'로 바꾸는 ClickHouse 식. 물리 행마다 계산한다 — 같은 줄의 사본은
     * 같은 원문이라 분류도 같다(결정 0055).
     */
    public String classExpression() {
        return classExpression;
    }

    public String classExpression(boolean nativeJson) {
        return nativeJson ? classExpression : failureClassExpression;
    }

    /** {@code alias}(classExpression의 별칭)에 붙일 조건. include는 빈 문자열. */
    public static String filterCondition(NoiseFilter filter, String alias) {
        return switch (filter) {
            case INCLUDE -> "";
            case EXCLUDE -> " AND " + alias + " = " + literal(NONE);
            case ONLY -> " AND " + alias + " != " + literal(NONE);
        };
    }

    private static String buildClassExpression(List<Rule> rules, boolean nativeJson) {
        StringBuilder sb = new StringBuilder("multiIf(parse_status != 'VALID', ").append(literal(NONE));
        for (Rule r : rules) {
            sb.append(", ").append(r.condition(nativeJson)).append(", ").append(literal(r.noiseClass()));
        }
        return sb.append(", ").append(literal(NONE)).append(')').toString();
    }

    private static Rule rule(JsonNode node, String where) {
        if (node == null || !node.isObject()) {
            throw invalid(where + " must be an object");
        }
        String cls = text(node, "class", null, where);
        if (!CLASSES.contains(cls)) {
            throw invalid(where + ".class must be one of " + CLASSES);
        }
        String level = text(node, "level", null, where);
        if (!LEVELS.contains(level)) {
            // ERROR · FATAL을 노이즈로 숨기는 규칙은 받지 않는다.
            throw invalid(where + ".level must be one of " + LEVELS);
        }
        JsonNode evs = node.get("events");
        if (evs == null || !evs.isArray() || evs.isEmpty()) {
            throw invalid(where + ".events must be a non-empty array");
        }
        List<Event> events = new ArrayList<>();
        for (JsonNode ev : evs) {
            Matcher m = ev.isString() ? EVENT.matcher(ev.asString()) : null;
            if (m == null || !m.matches()) {
                throw invalid(where + ".events must look like GRP/EV (A-Z, 0-9, _)");
            }
            events.add(new Event(m.group(1), m.group(2)));
        }
        Map<String, String> data = new TreeMap<>();
        JsonNode d = node.get("data");
        if (d != null) {
            if (!d.isObject()) {
                throw invalid(where + ".data must be an object");
            }
            for (String key : d.propertyNames()) {
                if (!KEY.matcher(key).matches()) {
                    throw invalid(where + ".data key must be snake_case");
                }
                if (PROMOTED_KEYS.contains(key)) {
                    // carrier/carrier_id share a column; substituting it would match an absent original key.
                    throw invalid(where + ".data must use a native JSON key, not a promoted key");
                }
                data.put(key, text(d, key, VALUE, where + ".data"));
            }
        }
        Episode episode = null;
        JsonNode ep = node.get("episode");
        if (ep != null) {
            String key = text(ep, "key", KEY, where + ".episode");
            JsonNode gap = ep.get("maxGapMs");
            if (gap == null || !gap.canConvertToLong() || gap.asLong() < 1 || gap.asLong() > MAX_GAP_MS) {
                throw invalid(where + ".episode.maxGapMs must be 1.." + MAX_GAP_MS);
            }
            episode = new Episode(key, gap.asLong());
        }
        return new Rule(cls, level, List.copyOf(events), Collections.unmodifiableMap(data), episode);
    }

    private static String text(JsonNode node, String field, Pattern pattern, String where) {
        JsonNode v = node.get(field);
        if (v == null || !v.isString() || (pattern != null && !pattern.matcher(v.asString()).matches())) {
            throw invalid(where + "." + field + " is missing or has unexpected characters");
        }
        return v.asString();
    }

    /** 검증을 통과한 이름 · 값만 들어온다(작은따옴표 · 역슬래시가 없다). */
    private static String literal(String s) {
        return "'" + s + "'";
    }

    private static IllegalStateException invalid(String message) {
        return new IllegalStateException("noise rules: " + message);
    }

    private static String readResource() {
        return SchemaFiles.read(RESOURCE);
    }
}
