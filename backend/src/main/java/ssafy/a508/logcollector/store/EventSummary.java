package ssafy.a508.logcollector.store;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import ssafy.a508.logcollector.schema.SchemaFiles;
import tools.jackson.core.JacksonException;
import tools.jackson.core.JsonParser;
import tools.jackson.core.JsonToken;
import tools.jackson.databind.json.JsonMapper;

/**
 * 목록의 "로그 메시지" 칸에 보일 화면 표시용 요약. 저장된 data_json을 읽기만 하고 바꾸지 않는다.
 * <ul>
 * <li>원본 data의 최상위 필드만 쓴다. 키는 원본 키 이름, 값은 원문 표기 그대로(숫자도 원문 글자 그대로)다.</li>
 * <li>{@code 키=값}을 {@code " · "}로 잇는다. err · reason이 있으면 먼저, 그다음 이벤트별 필드 순서다.</li>
 * <li>null · 빈 문자열 · 객체 · 원소 5개 이상이거나 스칼라가 아닌 원소가 섞인 배열 · 80자 넘는 값은 자르지 않고 뺀다.</li>
 * <li>남는 필드가 없으면 빈 문자열이다. 문장을 지어 넣지 않는다.</li>
 * </ul>
 * 이벤트별 필드는 화면에서 구분에 도움이 되는 상태 · 결과 필드를 골랐다.
 */
public final class EventSummary {

    static final String SEPARATOR = " · ";
    static final int MAX_VALUE_LENGTH = 80;
    static final int MAX_ARRAY_ITEMS = 4;
    private static final int FALLBACK_FIELDS = 3;
    private static final List<String> FIRST = List.of("err", "reason");

    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    /** 'grp/ev' → 보여 줄 필드(event-summary.json) */
    static final Map<String, List<String>> FIELDS = fields();

    private static Map<String, List<String>> fields() {
        Map<String, List<String>> out = new LinkedHashMap<>();
        MAPPER.readTree(SchemaFiles.read("event-summary.json")).properties().forEach(e -> {
            List<String> names = new ArrayList<>();
            e.getValue().forEach(v -> names.add(v.asString()));
            out.put(e.getKey(), List.copyOf(names));
        });
        return Map.copyOf(out);
    }

    private EventSummary() {
    }

    /** data_json이 비었거나 객체가 아니거나 깨졌으면 빈 문자열. */
    public static String of(String eventGroup, String eventName, String dataJson) {
        Map<String, String> values = scalars(dataJson);
        if (values.isEmpty()) {
            return "";
        }
        List<String> order = new ArrayList<>(FIRST);
        List<String> fields = FIELDS.get(eventGroup + "/" + eventName);
        if (fields != null) {
            order.addAll(fields);
        } else {
            values.keySet().stream().filter(k -> !k.equals("mth") && !FIRST.contains(k))
                    .limit(FALLBACK_FIELDS).forEach(order::add);
        }
        List<String> parts = new ArrayList<>();
        for (String k : order) {
            String v = values.get(k);
            if (v != null && !parts.contains(k + "=" + v)) {
                parts.add(k + "=" + v);
            }
        }
        return String.join(SEPARATOR, parts);
    }

    /** 최상위 필드 중 보여 줄 수 있는 값만, 원문 순서대로. 값은 토큰의 원문 글자다. */
    static Map<String, String> scalars(String dataJson) {
        Map<String, String> out = new LinkedHashMap<>();
        if (dataJson == null || dataJson.isEmpty()) {
            return out;
        }
        try (JsonParser p = MAPPER.createParser(dataJson)) {
            if (p.nextToken() != JsonToken.START_OBJECT) {
                return Map.of();
            }
            while (p.nextToken() == JsonToken.PROPERTY_NAME) {
                String key = p.currentName();
                JsonToken t = p.nextToken();
                String text = switch (t) {
                    case VALUE_STRING, VALUE_NUMBER_INT, VALUE_NUMBER_FLOAT, VALUE_TRUE, VALUE_FALSE -> p.getString();
                    case START_ARRAY -> shortArray(p);
                    case START_OBJECT -> {
                        p.skipChildren();
                        yield null;
                    }
                    default -> null;
                };
                if (text != null && !text.isEmpty() && text.length() <= MAX_VALUE_LENGTH) {
                    out.put(key, text);
                }
            }
        } catch (JacksonException e) {
            return Map.of();
        }
        return out;
    }

    /** 스칼라만 든 짧은 배열을 쉼표로 잇는다. 아니면 null(통째로 뺀다). */
    private static String shortArray(JsonParser p) {
        List<String> items = new ArrayList<>();
        boolean ok = true;
        JsonToken t;
        while ((t = p.nextToken()) != JsonToken.END_ARRAY) {
            if (t == JsonToken.START_OBJECT || t == JsonToken.START_ARRAY) {
                p.skipChildren();
                ok = false;
            } else if (t == JsonToken.VALUE_NULL) {
                ok = false;
            } else {
                items.add(p.getString());
            }
        }
        return ok && !items.isEmpty() && items.size() <= MAX_ARRAY_ITEMS ? String.join(",", items) : null;
    }
}
