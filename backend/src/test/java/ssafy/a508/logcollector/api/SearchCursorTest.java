package ssafy.a508.logcollector.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import ssafy.a508.logcollector.store.LogSearchReader.Position;

class SearchCursorTest {

    @Test
    void 인코딩한_위치를_그대로_되살린다_경로에_구분_문자가_있어도() {
        Position p = new Position(Instant.parse("2030-01-01T00:00:00.007Z"), "TEST-0001",
                "run-a/TEST-0001/한글 폴더/a\nb|c.jsonl", 123_456_789_012L);

        String cursor = SearchCursor.encode(false, p);
        SearchCursor.Decoded d = SearchCursor.decode(cursor);

        assertThat(cursor).matches("[A-Za-z0-9_-]+");
        assertThat(d.descending()).isFalse();
        assertThat(d.position()).isEqualTo(p);
    }

    @ParameterizedTest
    @ValueSource(strings = {"!!!", "", "MQ", "2\nd\n1\n0\nTEST-0001\na", "1\nx\n1\n0\nTEST-0001\na",
            "1\nd\n1\n-1\nTEST-0001\na", "1\nd\nnope\n0\nTEST-0001\na", "1\nd\n1\n0\nbad id\na", "1\nd\n1\n0\nTEST-0001\n"})
    void 깨지거나_바뀐_커서는_400(String body) {
        String cursor = body.equals("!!!") ? body
                : Base64.getUrlEncoder().withoutPadding().encodeToString(body.getBytes(StandardCharsets.UTF_8));
        assertThatThrownBy(() -> SearchCursor.decode(cursor)).isInstanceOf(BadQueryException.class)
                .hasMessageContaining("cursor is malformed");
    }
}
