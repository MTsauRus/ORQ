package ssafy.a508.logcollector.pipeline;

import java.time.Instant;
import java.time.format.DateTimeParseException;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.ObjectReader;

/**
 * Kafka 레코드 값(바이트)을 메시지 v1({@link LogEvent})로 읽거나 봉투 결함으로 분류한다(BUF-303).
 *
 * <p>봉투 결함 = 메시지 자체가 우리 형식이 아니라서 다시 시도해도 고쳐지지 않는 것. 그 안의 원문(raw)이 정규화 형식이 아닌
 * 것은 결함이 아니다 — 수집 서버가 이미 INVALID로 표시했고 그대로 저장한다.
 *
 * <p>필수 필드는 이 클래스가 직접 확인한다. 특히 offset: ClickHouse 열이 UInt64라 음수가 한 행이라도 있으면 INSERT 묶음 전체가
 * 거부되고(code 72) 저장 장애로 보여 무한 재시도된다. 빠진 offset은 레코드 변환에서 0이 되어 다른 줄의 identity와 겹친다.
 *
 * <p>사유는 코드만 남긴다. 메시지 내용 · Jackson 오류 문구는 넣지 않는다(health · 로그 · 격리 헤더로 나간다).
 */
public class RecordDecoder {

    private final ObjectMapper mapper;
    private final ObjectReader treeReader;
    /** DSH-530 흔한 정상 메시지는 트리 없이 한 번에(FastRecordReader). 벗어나면 아래 예전 경로 그대로 */
    private final FastRecordReader fast;

    public RecordDecoder(ObjectMapper mapper) {
        this.mapper = mapper;
        this.treeReader = mapper.readerFor(JsonNode.class).with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
        this.fast = new FastRecordReader(mapper);
    }

    public Result decode(byte[] value) {
        if (value == null) {
            return new Defect(DefectReason.NULL_VALUE, null);
        }
        LogEvent quick = fast.read(value);
        if (quick != null) {
            return new Valid(quick);
        }
        return decodeTree(value);
    }

    /** 예전 경로: 바이트 → JsonNode 트리 → 필수 필드 검사 → 트리 → LogEvent. 결함 사유 · 타입 강제 변환은 여기서 정한다 */
    Result decodeTree(byte[] value) {
        JsonNode node;
        try {
            node = treeReader.readValue(value);
        } catch (JacksonException e) {
            // JSON 문법 오류 · 뒤에 붙은 내용 · 잘못된 UTF-8
            return new Defect(DefectReason.MALFORMED_JSON, null);
        }
        if (node == null || node.isMissingNode()) {
            return new Defect(DefectReason.MALFORMED_JSON, null);
        }
        if (!node.isObject()) {
            return new Defect(DefectReason.NOT_OBJECT, null);
        }

        JsonNode version = node.get("schema_version");
        if (version == null || !version.isIntegralNumber() || !version.canConvertToInt()) {
            return new Defect(DefectReason.MISSING_SCHEMA_VERSION, null);
        }
        int v = version.asInt();
        if (v != LogEvent.SCHEMA_VERSION) {
            return new Defect(DefectReason.UNSUPPORTED_SCHEMA_VERSION, v);
        }

        DefectReason missing = firstInvalidRequiredField(node);
        if (missing != null) {
            return new Defect(missing, v);
        }
        try {
            return new Valid(mapper.treeToValue(node, LogEvent.class));
        } catch (JacksonException e) {
            // 필수 필드는 맞지만 선택 필드의 타입이 틀린 경우(예: level이 객체)
            return new Defect(DefectReason.INVALID_FIELD, v);
        }
    }

    private static DefectReason firstInvalidRequiredField(JsonNode node) {
        if (!nonEmptyString(node, "device_id")) {
            return DefectReason.INVALID_DEVICE_ID;
        }
        if (!nonEmptyString(node, "source")) {
            return DefectReason.INVALID_SOURCE;
        }
        JsonNode offset = node.get("offset");
        if (offset == null || !offset.isIntegralNumber() || !offset.canConvertToLong() || offset.asLong() < 0) {
            return DefectReason.INVALID_OFFSET;
        }
        // 빈 원문("")은 파일의 빈 줄일 수 있어 허용한다(수집 서버와 같은 규칙).
        JsonNode raw = node.get("raw");
        if (raw == null || !raw.isString()) {
            return DefectReason.INVALID_RAW;
        }
        if (!instant(node, "collected_at")) {
            return DefectReason.INVALID_COLLECTED_AT;
        }
        if (!instant(node, "received_at")) {
            return DefectReason.INVALID_RECEIVED_AT;
        }
        if (!instant(node, "event_time")) {
            return DefectReason.INVALID_EVENT_TIME;
        }
        return null;
    }

    private static boolean nonEmptyString(JsonNode node, String field) {
        JsonNode v = node.get(field);
        return v != null && v.isString() && !v.asString().isEmpty();
    }

    private static boolean instant(JsonNode node, String field) {
        JsonNode v = node.get(field);
        if (v == null || !v.isString()) {
            return false;
        }
        try {
            Instant.parse(v.asString());
            return true;
        } catch (DateTimeParseException e) {
            return false;
        }
    }

    /** 해독 결과: 정상 메시지 또는 봉투 결함. */
    public sealed interface Result permits Valid, Defect {
    }

    public record Valid(LogEvent event) implements Result {
    }

    /** @param schemaVersion 읽혔다면 그 값(격리 헤더에 남긴다). 읽기 전에 실패했으면 null */
    public record Defect(DefectReason reason, Integer schemaVersion) implements Result {
    }

    /** 봉투 결함 사유. metrics 태그 · 격리 헤더 · health에 이 이름이 그대로 나간다. */
    public enum DefectReason {
        NULL_VALUE,
        MALFORMED_JSON,
        NOT_OBJECT,
        MISSING_SCHEMA_VERSION,
        UNSUPPORTED_SCHEMA_VERSION,
        INVALID_DEVICE_ID,
        INVALID_SOURCE,
        INVALID_OFFSET,
        INVALID_RAW,
        INVALID_COLLECTED_AT,
        INVALID_RECEIVED_AT,
        INVALID_EVENT_TIME,
        INVALID_FIELD
    }
}
