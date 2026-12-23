package ssafy.a508.logcollector.pipeline;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import ssafy.a508.logcollector.pipeline.RecordDecoder.Defect;
import ssafy.a508.logcollector.pipeline.RecordDecoder.DefectReason;
import ssafy.a508.logcollector.pipeline.RecordDecoder.Valid;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/** 메시지 해독 · 봉투 결함 분류(BUF-303). 입력은 전부 합성. */
class RecordDecoderTest {

    private final JsonMapper mapper = JsonMapper.builder().build();
    private final RecordDecoder decoder = new RecordDecoder(mapper);

    private byte[] valid() {
        return mapper.writeValueAsBytes(LogBatchListenerTest.event(50));
    }

    /** 정상 메시지에서 한 곳만 바꾼다. */
    private byte[] changed(Consumer<ObjectNode> change) {
        ObjectNode n = mapper.valueToTree(LogBatchListenerTest.event(50));
        change.accept(n);
        return mapper.writeValueAsBytes(n);
    }

    private DefectReason reason(byte[] value) {
        RecordDecoder.Result r = decoder.decode(value);
        assertThat(r).isInstanceOf(Defect.class);
        return ((Defect) r).reason();
    }

    private static byte[] utf8(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("수집 서버가 만드는 메시지 v1은 정상이고 값이 그대로 읽힌다")
    void 정상() {
        assertThat(decoder.decode(valid())).isEqualTo(new Valid(LogBatchListenerTest.event(50)));
    }

    @Test
    @DisplayName("원문이 정규화 형식이 아닌 줄(INVALID)은 결함이 아니다 — 원문 그대로 저장 대상")
    void 원문_해석_실패는_정상() {
        byte[] invalidRaw = changed(n -> n.put("raw", "not a normalized line")
                .put("parse_status", "INVALID").put("parse_error", "MALFORMED_JSON"));
        assertThat(decoder.decode(invalidRaw)).isInstanceOf(Valid.class);
        assertThat(decoder.decode(changed(n -> n.put("raw", "")))).isInstanceOf(Valid.class);
        assertThat(decoder.decode(changed(n -> n.put("added_later", 1)))).isInstanceOf(Valid.class);
    }

    @Test
    @DisplayName("값 없음 · JSON 아님 · 뒤에 붙은 내용 · 잘못된 UTF-8 · 빈 값 · 객체 아님")
    void 형식() {
        assertThat(reason(null)).isEqualTo(DefectReason.NULL_VALUE);
        assertThat(reason(utf8("not json"))).isEqualTo(DefectReason.MALFORMED_JSON);
        assertThat(reason(utf8("{\"schema_version\":1} {}"))).isEqualTo(DefectReason.MALFORMED_JSON);
        assertThat(reason(new byte[] {'{', '"', 'a', '"', ':', '"', (byte) 0xC3, (byte) 0x28, '"', '}'}))
                .isEqualTo(DefectReason.MALFORMED_JSON);
        assertThat(reason(new byte[0])).isEqualTo(DefectReason.MALFORMED_JSON);
        assertThat(reason(utf8("[1,2]"))).isEqualTo(DefectReason.NOT_OBJECT);
        assertThat(reason(utf8("\"text\""))).isEqualTo(DefectReason.NOT_OBJECT);
    }

    @Test
    @DisplayName("schema_version이 없거나 정수가 아니면 MISSING, 1이 아니면 UNSUPPORTED(읽은 값을 남긴다)")
    void 버전() {
        assertThat(reason(changed(n -> n.remove("schema_version")))).isEqualTo(DefectReason.MISSING_SCHEMA_VERSION);
        assertThat(reason(changed(n -> n.put("schema_version", "1")))).isEqualTo(DefectReason.MISSING_SCHEMA_VERSION);
        RecordDecoder.Result v2 = decoder.decode(changed(n -> n.put("schema_version", 2)));
        assertThat(v2).isEqualTo(new Defect(DefectReason.UNSUPPORTED_SCHEMA_VERSION, 2));
    }

    @Test
    @DisplayName("offset이 없거나 · 음수 · 정수가 아니면 결함 — 음수는 ClickHouse가 묶음째 거부, 없으면 0으로 읽혀 다른 줄과 겹친다")
    void offset() {
        assertThat(reason(changed(n -> n.remove("offset")))).isEqualTo(DefectReason.INVALID_OFFSET);
        assertThat(reason(changed(n -> n.put("offset", -5)))).isEqualTo(DefectReason.INVALID_OFFSET);
        assertThat(reason(changed(n -> n.put("offset", 1.5)))).isEqualTo(DefectReason.INVALID_OFFSET);
        assertThat(reason(changed(n -> n.put("offset", "10")))).isEqualTo(DefectReason.INVALID_OFFSET);
        assertThat(reason(changed(n -> n.putNull("offset")))).isEqualTo(DefectReason.INVALID_OFFSET);
        assertThat(reason(utf8(new String(changed(n -> n.put("offset", 0)), StandardCharsets.UTF_8)
                .replace("\"offset\":0", "\"offset\":18446744073709551616")))).isEqualTo(DefectReason.INVALID_OFFSET);
        assertThat(decoder.decode(changed(n -> n.put("offset", 0)))).isInstanceOf(Valid.class);
    }

    @Test
    @DisplayName("장비 · 파일 · 원문 · 시각 필수 필드")
    void 필수_필드() {
        assertThat(reason(changed(n -> n.remove("device_id")))).isEqualTo(DefectReason.INVALID_DEVICE_ID);
        assertThat(reason(changed(n -> n.put("device_id", "")))).isEqualTo(DefectReason.INVALID_DEVICE_ID);
        assertThat(reason(changed(n -> n.put("device_id", 7)))).isEqualTo(DefectReason.INVALID_DEVICE_ID);
        assertThat(reason(changed(n -> n.remove("source")))).isEqualTo(DefectReason.INVALID_SOURCE);
        assertThat(reason(changed(n -> n.remove("raw")))).isEqualTo(DefectReason.INVALID_RAW);
        assertThat(reason(changed(n -> n.putNull("raw")))).isEqualTo(DefectReason.INVALID_RAW);
        assertThat(reason(changed(n -> n.put("collected_at", "yesterday")))).isEqualTo(DefectReason.INVALID_COLLECTED_AT);
        assertThat(reason(changed(n -> n.remove("received_at")))).isEqualTo(DefectReason.INVALID_RECEIVED_AT);
        assertThat(reason(changed(n -> n.putNull("event_time")))).isEqualTo(DefectReason.INVALID_EVENT_TIME);
    }

    @Test
    @DisplayName("필수 필드는 맞지만 선택 필드 타입이 틀리면 INVALID_FIELD")
    void 선택_필드() {
        assertThat(reason(changed(n -> n.putObject("level").put("x", 1)))).isEqualTo(DefectReason.INVALID_FIELD);
    }
}
