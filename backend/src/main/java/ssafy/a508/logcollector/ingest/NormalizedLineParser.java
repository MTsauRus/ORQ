package ssafy.a508.logcollector.ingest;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;

import tools.jackson.core.JacksonException;
import tools.jackson.core.JsonParser;
import tools.jackson.core.JsonToken;
import tools.jackson.databind.ObjectMapper;

/**
 * 이미 정규화된 JSONL 한 줄({@code time · lvl · grp · ev · data})에서 조회에 필요한 값만 복사한다.
 *
 * <p>원문은 바꾸지 않는다. data는 원문에서 해당 객체 구간을 그대로 잘라 낸다(재직렬화하면 숫자 표기 · 공백이
 * 달라질 수 있다). 모르는 grp/ev · data 하위 키도 그대로 남는다. 형식이 틀린 줄은 버리지 않고 INVALID로 표시한다.
 * 시간은 원문에 이미 UTC로 적혀 있으므로 시간대를 추정하지 않는다. offset 없는 시각은 INVALID_TIME.
 */
public class NormalizedLineParser {

    private final ObjectMapper mapper;

    public NormalizedLineParser(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    public ParsedLine parse(String raw) {
        String time = null;
        String lvl = null;
        String grp = null;
        String ev = null;
        String data = null;
        List<String> errors = new ArrayList<>();

        try (JsonParser p = mapper.createParser(raw)) {
            if (p.nextToken() != JsonToken.START_OBJECT) {
                return ParsedLine.malformed("NOT_OBJECT");
            }
            while (p.nextToken() == JsonToken.PROPERTY_NAME) {
                String name = p.currentName();
                JsonToken value = p.nextToken();
                switch (name) {
                    case "time" -> time = stringOrFlag(p, value, name, errors);
                    case "lvl" -> lvl = stringOrFlag(p, value, name, errors);
                    case "grp" -> grp = stringOrFlag(p, value, name, errors);
                    case "ev" -> ev = stringOrFlag(p, value, name, errors);
                    case "data" -> {
                        if (value == JsonToken.START_OBJECT) {
                            int from = (int) p.currentTokenLocation().getCharOffset();
                            p.skipChildren();
                            int to = (int) p.currentTokenLocation().getCharOffset() + 1;
                            data = raw.substring(from, to);
                        } else {
                            errors.add("DATA_NOT_OBJECT");
                            p.skipChildren();
                        }
                    }
                    default -> p.skipChildren();
                }
            }
            if (p.nextToken() != null) {
                return ParsedLine.malformed("TRAILING_CONTENT");
            }
        } catch (JacksonException e) {
            return ParsedLine.malformed("MALFORMED_JSON");
        }

        Instant eventTime = null;
        if (time == null) {
            addMissing(errors, "time");
        } else {
            try {
                eventTime = OffsetDateTime.parse(time).toInstant();
            } catch (DateTimeParseException e) {
                errors.add("INVALID_TIME");
            }
        }
        if (lvl == null) {
            addMissing(errors, "lvl");
        }
        if (grp == null) {
            addMissing(errors, "grp");
        }
        if (ev == null) {
            addMissing(errors, "ev");
        }
        if (data == null && !errors.contains("DATA_NOT_OBJECT")) {
            errors.add("MISSING_DATA");
        }

        return new ParsedLine(errors.isEmpty() ? ParseStatus.VALID : ParseStatus.INVALID,
                eventTime, nz(lvl), nz(grp), nz(ev), nz(data), String.join(",", errors));
    }

    private static String stringOrFlag(JsonParser p, JsonToken value, String name, List<String> errors) {
        if (value == JsonToken.VALUE_STRING) {
            return p.getString();
        }
        p.skipChildren();
        errors.add("NOT_STRING_" + name.toUpperCase());
        return null;
    }

    private static void addMissing(List<String> errors, String name) {
        if (!errors.contains("NOT_STRING_" + name.toUpperCase())) {
            errors.add("MISSING_" + name.toUpperCase());
        }
    }

    private static String nz(String s) {
        return s == null ? "" : s;
    }

    public enum ParseStatus {
        VALID, INVALID
    }

    /**
     * @param eventTime  원문 time. 없거나 해석 불가면 null(호출자가 collected_at으로 대체하고 표시한다)
     * @param parseError 쉼표로 이은 오류 코드. 원문 내용은 넣지 않는다
     */
    public record ParsedLine(ParseStatus status, Instant eventTime, String level, String group, String name,
                             String dataJson, String parseError) {

        static ParsedLine malformed(String code) {
            return new ParsedLine(ParseStatus.INVALID, null, "", "", "", "", code);
        }
    }
}
