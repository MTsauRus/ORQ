package ssafy.a508.logcollector.ingest;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import ssafy.a508.logcollector.ingest.NormalizedLineParser.ParseStatus;
import ssafy.a508.logcollector.ingest.NormalizedLineParser.ParsedLine;
import tools.jackson.databind.json.JsonMapper;

/** 입력은 전부 지어낸 합성 줄이다(실제 발생기 출력 아님). */
class NormalizedLineParserTest {

    private final NormalizedLineParser parser = new NormalizedLineParser(JsonMapper.builder().build());

    @Test
    @DisplayName("정상 줄: 필요한 값만 복사하고 data는 원문 구간을 그대로 자른다")
    void 정상() {
        String data = "{\"mth\":\"합성 시험\",\"n\":2.50,\"big\":12345678901234567890,\"nested\":{\"k\":[1, 2 ,null]}}";
        String raw = "{\"time\":\"2030-01-02T03:04:05.678Z\",\"lvl\":\"WARN\",\"grp\":\"MOT\",\"ev\":\"GATE_CHECK\",\"data\":" + data + "}";

        ParsedLine p = parser.parse(raw);

        assertThat(p.status()).isEqualTo(ParseStatus.VALID);
        assertThat(p.eventTime()).isEqualTo(Instant.parse("2030-01-02T03:04:05.678Z"));
        assertThat(p.level()).isEqualTo("WARN");
        assertThat(p.group()).isEqualTo("MOT");
        assertThat(p.name()).isEqualTo("GATE_CHECK");
        assertThat(p.dataJson()).isEqualTo(data);
        assertThat(p.parseError()).isEmpty();
    }

    @Test
    @DisplayName("모르는 grp/ev · 최상위 키 · 공백이 있어도 VALID, data 하위 키는 그대로 남는다")
    void 미지_필드() {
        String raw = "{ \"time\" : \"2030-01-02T03:04:05.000Z\", \"lvl\":\"INFO\",\"grp\":\"NEWGRP\",\"ev\":\"NEW_EV\","
                + "\"data\": {\"mth\":\"m\",\"future_key\":\"값\"}, \"extra\":{\"a\":1}}";
        ParsedLine p = parser.parse(raw);
        assertThat(p.status()).isEqualTo(ParseStatus.VALID);
        assertThat(p.group()).isEqualTo("NEWGRP");
        assertThat(p.dataJson()).isEqualTo("{\"mth\":\"m\",\"future_key\":\"값\"}");
    }

    @Test
    @DisplayName("UTC 외 offset이 붙은 시각은 UTC로 환산한다(9시간을 다시 빼지 않는다)")
    void 시간대() {
        ParsedLine utc = parser.parse(line("2030-01-02T03:04:05.678Z"));
        ParsedLine kst = parser.parse(line("2030-01-02T12:04:05.678+09:00"));
        assertThat(kst.eventTime()).isEqualTo(utc.eventTime()).isEqualTo(Instant.parse("2030-01-02T03:04:05.678Z"));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "{broken                                                                 | MALFORMED_JSON",
            "''                                                                      | NOT_OBJECT",
            "[1,2]                                                                   | NOT_OBJECT",
            "{\"time\":\"2030-01-02T03:04:05.000Z\"} {}                              | TRAILING_CONTENT",
            "{\"lvl\":\"INFO\",\"grp\":\"G\",\"ev\":\"E\",\"data\":{}}                | MISSING_TIME",
            "{\"time\":\"2030-01-02 03:04:05\",\"lvl\":\"INFO\",\"grp\":\"G\",\"ev\":\"E\",\"data\":{}} | INVALID_TIME",
            "{\"time\":\"2030-01-02T03:04:05\",\"lvl\":\"INFO\",\"grp\":\"G\",\"ev\":\"E\",\"data\":{}}  | INVALID_TIME",
            "{\"time\":123,\"lvl\":\"INFO\",\"grp\":\"G\",\"ev\":\"E\",\"data\":{}}   | NOT_STRING_TIME",
            "{\"time\":\"2030-01-02T03:04:05.000Z\",\"grp\":\"G\",\"ev\":\"E\",\"data\":{}} | MISSING_LVL",
            "{\"time\":\"2030-01-02T03:04:05.000Z\",\"lvl\":\"INFO\",\"grp\":\"G\",\"ev\":\"E\",\"data\":[1]} | DATA_NOT_OBJECT",
            "{\"time\":\"2030-01-02T03:04:05.000Z\",\"lvl\":\"INFO\",\"grp\":\"G\",\"ev\":\"E\"} | MISSING_DATA"})
    @DisplayName("형식이 틀린 줄은 INVALID와 오류 코드(원문 내용 없음)")
    void 불량(String raw, String code) {
        ParsedLine p = parser.parse(raw);
        assertThat(p.status()).isEqualTo(ParseStatus.INVALID);
        assertThat(p.parseError()).contains(code);
    }

    @Test
    @DisplayName("시각만 틀린 줄: 시각은 비우고 해석된 다른 값은 남긴다")
    void 시각_누락() {
        ParsedLine p = parser.parse("{\"lvl\":\"ERROR\",\"grp\":\"ALM\",\"ev\":\"ALARM\",\"data\":{\"mth\":\"m\"}}");
        assertThat(p.status()).isEqualTo(ParseStatus.INVALID);
        assertThat(p.eventTime()).isNull();
        assertThat(p.level()).isEqualTo("ERROR");
        assertThat(p.dataJson()).isEqualTo("{\"mth\":\"m\"}");
    }

    private static String line(String time) {
        return "{\"time\":\"" + time + "\",\"lvl\":\"INFO\",\"grp\":\"DEV\",\"ev\":\"NOTES\",\"data\":{\"mth\":\"m\"}}";
    }
}
