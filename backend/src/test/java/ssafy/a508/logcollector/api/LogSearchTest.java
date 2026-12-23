package ssafy.a508.logcollector.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import ssafy.a508.logcollector.store.LogSearchReader.Position;

class LogSearchTest {

    private static final String FROM = "2030-01-01T00:00:00Z";
    private static final String TO = "2030-01-01T01:00:00Z";

    private static LogSearch of(List<String> devices, String order, String cursor) {
        return LogSearch.of(devices, FROM, TO, null, null, null, order, null, cursor);
    }

    @Test
    void 반복과_쉼표_구분을_모두_받고_중복을_없앤다_기본은_최신순_100건() {
        LogSearch q = LogSearch.of(List.of("TEST-0001,TEST-0002", "TEST-0001"), FROM, TO, null, null,
                List.of("ERROR", "WARN", "ERROR"), null, null, null);

        assertThat(q.deviceIds()).containsExactly("TEST-0001", "TEST-0002");
        assertThat(q.levels()).containsExactly("ERROR", "WARN");
        assertThat(q.logTypes()).isEmpty();
        assertThat(q.descending()).isTrue();
        assertThat(q.limit()).isEqualTo(100);
        assertThat(q.after()).isNull();
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "''                    | 2030-01-01T00:00:00Z | 2030-01-01T01:00:00.001Z | at most 1 hour",
            "bad id                | 2030-01-01T00:00:00Z | 2030-01-01T01:00:00Z | unexpected characters",
            "TEST-0001             | 2030-01-01T01:00:00Z | 2030-01-01T01:00:00Z | earlier than to",
            "TEST-0001             | 2030-01-01T00:00:00Z | 2030-01-02T00:00:01Z | at most 24 hours",
            "TEST-0001             | 2030-01-01T09:00:00+09:00 | 2030-01-01T10:00:00Z | UTC"})
    void 장비_기간_규칙을_어기면_400(String device, String from, String to, String message) {
        assertThatThrownBy(() -> LogSearch.of(List.of(device), from, to, null, null, null, null, null, null))
                .isInstanceOf(BadQueryException.class).hasMessageContaining(message);
    }

    @Test
    void 장비를_비우면_전체_차량이고_1시간까지_커서의_장비는_따지지_않는다() {
        LogSearch q = of(List.of(), null, null);
        assertThat(q.deviceIds()).isEmpty();

        Position p = new Position(Instant.parse("2030-01-01T00:30:00Z"), "TEST-0009", "a/b.jsonl", 10);
        assertThat(of(null, "desc", SearchCursor.encode(true, p)).after()).isEqualTo(p);
    }

    @Test
    void 장비는_50대까지_값은_20개까지_형식을_지킨다() {
        List<String> devices = IntStream.range(0, 51).mapToObj("TEST-%04d"::formatted).toList();
        assertThatThrownBy(() -> of(devices, null, null)).hasMessageContaining("at most 50");

        List<String> types = Collections.nCopies(21, "").stream().map(s -> "T" + Math.random()).toList();
        assertThatThrownBy(() -> LogSearch.of(List.of("TEST-0001"), FROM, TO, null, types, null, null, null, null))
                .hasMessageContaining("at most 20");
        assertThatThrownBy(() -> LogSearch.of(List.of("TEST-0001"), FROM, TO, null, null, List.of("ERROR' OR 1"),
                null, null, null)).hasMessageContaining("levels has unexpected");
        assertThatThrownBy(() -> of(List.of("TEST-0001"), "newest", null)).hasMessageContaining("desc or asc");
    }

    @Test
    void 커서는_같은_조건_방향_기간_장비일_때만_받는다() {
        Position inside = new Position(Instant.parse("2030-01-01T00:30:00Z"), "TEST-0001", "a/b.jsonl", 10);
        String desc = SearchCursor.encode(true, inside);

        assertThat(of(List.of("TEST-0001"), "desc", desc).after()).isEqualTo(inside);
        assertThatThrownBy(() -> of(List.of("TEST-0001"), "asc", desc)).hasMessageContaining("does not belong");
        assertThatThrownBy(() -> of(List.of("TEST-0002"), "desc", desc)).hasMessageContaining("does not belong");
        Position outside = new Position(Instant.parse("2030-01-01T01:00:00Z"), "TEST-0001", "a/b.jsonl", 10);
        assertThatThrownBy(() -> of(List.of("TEST-0001"), "desc", SearchCursor.encode(true, outside)))
                .hasMessageContaining("does not belong");
    }

    @Test
    void page_번호_방식은_없앴다() {
        for (String[] p : new String[][] {{"3", null}, {null, "2030-01-01T01:30:00Z"}, {"x", null}}) {
            assertThatThrownBy(() -> LogSearch.of(List.of("TEST-0001"), FROM, TO, null, null, null, null, null, null, p[0], p[1]))
                    .isInstanceOf(BadQueryException.class).hasMessage(LogSearch.PAGE_MODE_REMOVED);
        }
        assertThat(LogSearch.of(List.of("TEST-0001"), FROM, TO, null, null, null, null, null, null, " ", "").after()).isNull();
    }
}

