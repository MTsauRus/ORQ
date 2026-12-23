package ssafy.a508.logcollector.pipeline;

import java.time.Instant;
import java.time.format.DateTimeParseException;

import tools.jackson.core.JacksonException;
import tools.jackson.core.JsonParser;
import tools.jackson.core.JsonToken;
import tools.jackson.databind.ObjectMapper;

/**
 * DSH-530 정상 메시지 v1을 한 번에(스트림으로) {@link LogEvent}로 읽는 빠른 길. {@link RecordDecoder}는
 * 바이트 → JsonNode 트리 → 검사 → 트리 → 객체로 두 번 변환하고, 시각 세 개를
 * 검사 때 한 번 · 변환 때 한 번 해석한다.
 *
 * <p>이 클래스는 <b>흔한 정상 메시지만</b> 맡는다: 최상위 객체 하나, 알려진 필드만 한 번씩, 문자열 필드는 문자열 또는 null, 필수 필드가
 * 모두 맞음. 조금이라도 벗어나면 {@code null}을 돌려주고, 호출한 쪽은 예전 경로(트리)로 다시 읽어 결과(결함 사유 · 타입 강제 변환 ·
 * 같은 키 두 번 등)를 예전과 똑같이 낸다. 그래서 결과가 바뀌는 입력은 없다(RecordDecoderTest · FastRecordReaderTest 가 두 길을 비교).
 *
 * <p>시각은 {@code yyyy-MM-ddTHH:mm:ss[.f{1,9}]Z} 모양이면 직접 계산하고, 아니거나 값이 이상하면(윤초 60, 없는 날짜 등)
 * {@link Instant#parse}에 맡긴다 — 결과는 같은 {@code Instant}.
 */
final class FastRecordReader {

    private final ObjectMapper mapper;

    FastRecordReader(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    /** 흔한 정상 메시지면 그 LogEvent, 아니면 null(예전 경로로 다시 읽을 것) */
    LogEvent read(byte[] value) {
        try (JsonParser p = mapper.createParser(value)) {
            return read(p);
        } catch (JacksonException | DateTimeParseException | ArithmeticException e) {
            return null;
        }
    }

    private static LogEvent read(JsonParser p) {
        if (p.nextToken() != JsonToken.START_OBJECT) {
            return null;
        }
        int seen = 0;
        int schemaVersion = 0;
        String deviceId = null;
        String source = null;
        long offset = -1;
        String logFamily = null;
        String logType = null;
        Instant collectedAt = null;
        Instant receivedAt = null;
        Instant eventTime = null;
        String eventTimeSource = null;
        String level = null;
        String eventGroup = null;
        String eventName = null;
        String dataJson = null;
        String parseStatus = null;
        String parseError = null;
        String raw = null;
        JsonToken t;
        while ((t = p.nextToken()) == JsonToken.PROPERTY_NAME) {
            String name = p.currentName();
            int bit = bit(name);
            if (bit == 0 || (seen & bit) != 0) {
                return null; // 모르는 필드 · 같은 키 두 번 — 예전 경로가 정한다
            }
            seen |= bit;
            JsonToken v = p.nextToken();
            switch (name) {
                case "schema_version" -> {
                    if (v != JsonToken.VALUE_NUMBER_INT || p.getNumberType() != JsonParser.NumberType.INT) {
                        return null;
                    }
                    schemaVersion = p.getIntValue();
                }
                case "offset" -> {
                    if (v != JsonToken.VALUE_NUMBER_INT || p.getNumberType() == JsonParser.NumberType.BIG_INTEGER) {
                        return null;
                    }
                    offset = p.getLongValue();
                }
                case "device_id" -> deviceId = string(p, v);
                case "source" -> source = string(p, v);
                case "log_family" -> logFamily = string(p, v);
                case "log_type" -> logType = string(p, v);
                case "collected_at" -> collectedAt = instant(string(p, v));
                case "received_at" -> receivedAt = instant(string(p, v));
                case "event_time" -> eventTime = instant(string(p, v));
                case "event_time_source" -> eventTimeSource = string(p, v);
                case "level" -> level = string(p, v);
                case "event_group" -> eventGroup = string(p, v);
                case "event_name" -> eventName = string(p, v);
                case "data_json" -> dataJson = string(p, v);
                case "parse_status" -> parseStatus = string(p, v);
                case "parse_error" -> parseError = string(p, v);
                case "raw" -> raw = string(p, v);
                default -> {
                    return null;
                }
            }
        }
        if (t != JsonToken.END_OBJECT || p.nextToken() != null) {
            return null; // 뒤에 붙은 내용 — 예전 경로가 MALFORMED_JSON 으로
        }
        // 필수 필드: RecordDecoder.firstInvalidRequiredField 와 같은 조건. 하나라도 아니면 예전 경로가 사유를 정한다
        if ((seen & REQUIRED) != REQUIRED || schemaVersion != LogEvent.SCHEMA_VERSION || deviceId == null || deviceId.isEmpty()
                || source == null || source.isEmpty() || offset < 0 || raw == null
                || collectedAt == null || receivedAt == null || eventTime == null) {
            return null;
        }
        return new LogEvent(schemaVersion, deviceId, source, offset, logFamily, logType, collectedAt, receivedAt, eventTime,
                eventTimeSource, level, eventGroup, eventName, dataJson, parseStatus, parseError, raw);
    }

    private static String string(JsonParser p, JsonToken v) {
        if (v == JsonToken.VALUE_STRING) {
            return p.getString();
        }
        if (v == JsonToken.VALUE_NULL) {
            return null;
        }
        throw new NotSimple();
    }

    /** 문자열 필드에 문자열 · null 이 아닌 값(숫자 강제 변환 · 객체 등) — 예전 경로로 */
    private static final class NotSimple extends JacksonException {
        NotSimple() {
            super("not simple");
        }
    }

    private static final int REQUIRED;
    private static final String[] NAMES = {"schema_version", "device_id", "source", "offset", "log_family", "log_type", "collected_at",
            "received_at", "event_time", "event_time_source", "level", "event_group", "event_name", "data_json", "parse_status",
            "parse_error", "raw"};

    static {
        REQUIRED = bit("schema_version") | bit("device_id") | bit("source") | bit("offset") | bit("raw") | bit("collected_at")
                | bit("received_at") | bit("event_time");
    }

    private static int bit(String name) {
        for (int i = 0; i < NAMES.length; i++) {
            if (NAMES[i].equals(name)) {
                return 1 << i;
            }
        }
        return 0;
    }

    /** {@link Instant#parse}(ISO_INSTANT)와 같은 결과. null 이면 null(필수 검사에서 걸림) */
    static Instant instant(String s) {
        if (s == null) {
            return null;
        }
        Instant fast = fastInstant(s);
        return fast != null ? fast : Instant.parse(s);
    }

    /** {@code yyyy-MM-ddTHH:mm:ss[.f{1,9}]Z}(초 0~59, 있는 날짜)만 계산, 아니면 null */
    static Instant fastInstant(String s) {
        int n = s.length();
        if (n < 20 || n > 30 || s.charAt(n - 1) != 'Z' || s.charAt(4) != '-' || s.charAt(7) != '-' || s.charAt(10) != 'T'
                || s.charAt(13) != ':' || s.charAt(16) != ':') {
            return null;
        }
        int year = digits(s, 0, 4);
        int month = digits(s, 5, 2);
        int day = digits(s, 8, 2);
        int hour = digits(s, 11, 2);
        int minute = digits(s, 14, 2);
        int second = digits(s, 17, 2);
        if (year < 0 || month < 1 || month > 12 || day < 1 || day > lengthOfMonth(year, month) || hour < 0 || hour > 23
                || minute < 0 || minute > 59 || second < 0 || second > 59) {
            return null;
        }
        int nanos = 0;
        if (n > 20) {
            if (s.charAt(19) != '.' || n == 21) {
                return null;
            }
            int len = n - 21;
            int f = digits(s, 20, len);
            if (f < 0) {
                return null;
            }
            nanos = f;
            for (int i = len; i < 9; i++) {
                nanos *= 10;
            }
        }
        long days = daysFromCivil(year, month, day);
        return Instant.ofEpochSecond(days * 86_400L + hour * 3_600L + minute * 60L + second, nanos);
    }

    private static int digits(String s, int from, int len) {
        int v = 0;
        for (int i = from; i < from + len; i++) {
            char c = s.charAt(i);
            if (c < '0' || c > '9') {
                return -1;
            }
            v = v * 10 + (c - '0');
        }
        return v;
    }

    private static int lengthOfMonth(int year, int month) {
        return switch (month) {
            case 2 -> (year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)) ? 29 : 28;
            case 4, 6, 9, 11 -> 30;
            default -> 31;
        };
    }

    /** 그레고리력 날짜 → 1970-01-01 기준 일수(Howard Hinnant days_from_civil) */
    private static long daysFromCivil(int y, int m, int d) {
        y -= m <= 2 ? 1 : 0;
        long era = (y >= 0 ? y : y - 399) / 400;
        long yoe = y - era * 400;
        long doy = (153L * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1;
        long doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
        return era * 146_097 + doe - 719_468;
    }
}
