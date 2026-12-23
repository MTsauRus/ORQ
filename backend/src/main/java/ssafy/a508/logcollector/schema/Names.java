package ssafy.a508.logcollector.schema;

import java.util.HashMap;
import java.util.Map;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * 실제 로그의 이벤트 · 필드 · 값 이름 ↔ 코드가 쓰는 샘플 이름({@code names.json}). 저장소의 표는 비어 있어 샘플 이름 그대로 읽는다.
 */
public final class Names {

    /** 실제 grp → 실제 ev → 샘플 ev */
    private static final Map<String, Map<String, String>> EVENTS = new HashMap<>();
    private static final Map<String, String> FIELDS = new HashMap<>();
    private static final Map<String, String> VALUES = new HashMap<>();

    static {
        JsonNode root = JsonMapper.builder().build().readTree(SchemaFiles.read("names.json"));
        root.path("events").properties().forEach(e -> {
            String[] sample = e.getKey().split("/", 2);
            String[] real = e.getValue().asString().split("/", 2);
            EVENTS.computeIfAbsent(real[0], k -> new HashMap<>()).put(real[1], sample[1]);
        });
        root.path("fields").properties().forEach(e -> FIELDS.put(e.getKey(), e.getValue().asString()));
        root.path("values").properties().forEach(e -> VALUES.put(e.getKey(), e.getValue().asString()));
    }

    private Names() {
    }

    /** 로그의 grp · ev → 코드가 쓰는 ev 이름(null은 null). 수집 경로가 줄마다 부르므로 문자열을 새로 만들지 않는다. */
    public static String event(String group, String name) {
        if (group == null || name == null) {
            return name;
        }
        Map<String, String> byName = EVENTS.get(group);
        return byName == null ? name : byName.getOrDefault(name, name);
    }

    /** 코드의 필드 이름 → 로그에 실제로 적히는 이름 */
    public static String field(String name) {
        return FIELDS.getOrDefault(name, name);
    }

    public static String value(String name) {
        return VALUES.getOrDefault(name, name);
    }
}
