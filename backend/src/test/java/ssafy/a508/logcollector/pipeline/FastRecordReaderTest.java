package ssafy.a508.logcollector.pipeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.function.Consumer;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * DSH-530 빠른 길(FastRecordReader)이 예전 경로(트리)와 <b>같은 결과</b>를 내는지. 입력은 전부 합성.
 * 빠른 길이 맡지 않는 입력도 RecordDecoder.decode 결과가 decodeTree 와 같아야 한다(되돌아가는지).
 */
class FastRecordReaderTest {

    private final JsonMapper mapper = JsonMapper.builder().build();
    private final RecordDecoder decoder = new RecordDecoder(mapper);
    private final FastRecordReader fast = new FastRecordReader(mapper);

    private byte[] changed(Consumer<ObjectNode> change) {
        ObjectNode n = mapper.valueToTree(LogBatchListenerTest.event(50));
        change.accept(n);
        return mapper.writeValueAsBytes(n);
    }

    private static byte[] utf8(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private void same(byte[] value) {
        assertThat(decoder.decode(value)).as(new String(value, StandardCharsets.UTF_8)).isEqualTo(decoder.decodeTree(value));
    }

    @Test
    @DisplayName("수집 서버가 만드는 정상 메시지는 빠른 길이 맡고 예전 경로와 같은 LogEvent")
    void 정상은_빠른_길() {
        for (long off : new long[] {0, 1, 50, Long.MAX_VALUE}) {
            byte[] v = LogBatchListenerTest.json(LogBatchListenerTest.event("OHT-0007", off));
            LogEvent e = fast.read(v);
            assertThat(e).isNotNull();
            assertThat(new RecordDecoder.Valid(e)).isEqualTo(decoder.decodeTree(v));
        }
    }

    @Test
    @DisplayName("빠른 길이 맡지 않는 입력(모르는 필드 · 같은 키 두 번 · 숫자를 문자열 필드에 · 객체 · null 필수 · 뒤에 붙은 내용 · 버전 2 · 음수 offset 등)도 결과가 같다")
    void 되돌아가는_입력() {
        List<byte[]> inputs = new ArrayList<>();
        inputs.add(changed(n -> n.put("added_later", 1)));
        inputs.add(changed(n -> n.put("level", 5)));
        inputs.add(changed(n -> n.put("level", true)));
        inputs.add(changed(n -> n.putObject("level")));
        inputs.add(changed(n -> n.putArray("data_json")));
        inputs.add(changed(n -> n.putNull("device_id")));
        inputs.add(changed(n -> n.put("device_id", "")));
        inputs.add(changed(n -> n.putNull("raw")));
        inputs.add(changed(n -> n.put("raw", "")));
        inputs.add(changed(n -> n.put("offset", -1)));
        inputs.add(changed(n -> n.put("offset", 1.5)));
        inputs.add(changed(n -> n.put("offset", "10")));
        inputs.add(changed(n -> n.put("offset", new java.math.BigInteger("18446744073709551616"))));
        inputs.add(changed(n -> n.put("schema_version", 2)));
        inputs.add(changed(n -> n.put("schema_version", 1L << 40)));
        inputs.add(changed(n -> n.put("schema_version", "1")));
        inputs.add(changed(n -> n.remove("schema_version")));
        inputs.add(changed(n -> n.remove("event_time")));
        inputs.add(changed(n -> n.put("event_time", "2030-02-30T00:00:00Z")));
        inputs.add(changed(n -> n.put("event_time", "2030-01-01 00:00:00Z")));
        inputs.add(changed(n -> n.put("event_time", 1)));
        inputs.add(changed(n -> n.putNull("level")));
        inputs.add(changed(n -> n.putNull("data_json")));
        String ok = new String(LogBatchListenerTest.json(LogBatchListenerTest.event(50)), StandardCharsets.UTF_8);
        inputs.add(utf8(ok + " {}"));
        inputs.add(utf8(ok + "x"));
        inputs.add(utf8(ok.replaceFirst("\\{", "{\"raw\":\"a\",")));
        inputs.add(utf8("[" + ok + "]"));
        inputs.add(utf8("\"x\""));
        inputs.add(utf8(""));
        inputs.add(utf8("{"));
        inputs.add(utf8("{}"));
        inputs.add(new byte[] {(byte) 0xff, '{', '}'});
        for (byte[] v : inputs) {
            same(v);
        }
    }

    @Test
    @DisplayName("시각: 여러 모양(소수 1~9자리 · 윤년 2월 29일 · 23:59:60 · 소문자 z · 오프셋 · 연도 끝)이 예전 경로와 같은 결과")
    void 시각_모양() {
        String[] times = {"2030-01-01T00:00:00Z", "2030-01-01T00:00:00.1Z", "2030-01-01T00:00:00.12Z", "2030-01-01T00:00:00.123Z",
                "2030-01-01T00:00:00.123456Z", "2030-01-01T00:00:00.123456789Z", "2028-02-29T12:00:00Z", "2030-02-29T12:00:00Z",
                "2030-12-31T23:59:59.999Z", "2030-06-30T23:59:60Z", "2030-01-01T00:00:00z", "2030-01-01T09:00:00+09:00",
                "0001-01-01T00:00:00Z", "9999-12-31T23:59:59Z", "1969-12-31T23:59:59.5Z", "2030-01-01T24:00:00Z", "2030-13-01T00:00:00Z",
                "2030-01-01T00:00:00.Z", "2030-01-01T00:00:00.1234567890Z"};
        for (String t : times) {
            same(changed(n -> n.put("event_time", t)));
            same(changed(n -> n.put("collected_at", t)));
        }
    }

    @Test
    @DisplayName("fastInstant 은 계산할 수 있는 모양이면 Instant.parse 와 같고, 아니면 null(Instant.parse 에 맡김) — 무작위 20만 개")
    void fastInstant_같음() {
        Random r = new Random(530);
        for (int i = 0; i < 200_000; i++) {
            long sec = r.nextLong(-62_135_596_800L, 253_402_300_799L); // 0001-01-01 ~ 9999-12-31
            int nanos = r.nextInt(1_000_000_000);
            Instant want = Instant.ofEpochSecond(sec, nanos);
            String s = want.toString();
            Instant got = FastRecordReader.fastInstant(s);
            assertThat(got).as(s).isEqualTo(Instant.parse(s));
        }
        assertThat(FastRecordReader.fastInstant("2030-06-30T23:59:60Z")).isNull();
        assertThat(FastRecordReader.fastInstant("2030-02-29T00:00:00Z")).isNull();
        assertThatThrownBy(() -> FastRecordReader.instant("2030-02-29T00:00:00Z")).isInstanceOf(DateTimeParseException.class);
        assertThat(FastRecordReader.instant("2030-06-30T23:59:60Z")).isEqualTo(Instant.parse("2030-06-30T23:59:60Z"));
    }
}
