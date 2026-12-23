package ssafy.a508.logcollector.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class LogContextQueryTest {

    @Test
    void 앞뒤_건수_기본은_50이고_0도_허용한다() {
        LogContextQuery q = LogContextQuery.of("TEST-0001", "run-a/x.jsonl", "4096", null, "0");

        assertThat(q.offset()).isEqualTo(4096);
        assertThat(q.before()).isEqualTo(50);
        assertThat(q.after()).isZero();
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', nullValues = "NULL", value = {
            "NULL      | a.jsonl | 1    | 1   | 1   | deviceId is required",
            "TEST-0001 | NULL    | 1    | 1   | 1   | source is required",
            "TEST-0001 | a.jsonl | -1   | 1   | 1   | offset is required",
            "TEST-0001 | a.jsonl | x    | 1   | 1   | offset is required",
            "TEST-0001 | a.jsonl | 1    | 201 | 1   | before must be",
            "TEST-0001 | a.jsonl | 1    | 1   | -1  | after must be"})
    void 잘못된_입력은_400(String device, String source, String offset, String before, String after, String message) {
        assertThatThrownBy(() -> LogContextQuery.of(device, source, offset, before, after))
                .isInstanceOf(BadQueryException.class).hasMessageContaining(message);
    }

    @Test
    void 경로가_너무_길면_400() {
        assertThatThrownBy(() -> LogContextQuery.of("TEST-0001", "a".repeat(1025), "1", null, null))
                .hasMessageContaining("at most 1024");
    }
}
