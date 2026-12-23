package ssafy.a508.logcollector.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import tools.jackson.databind.ObjectMapper;

import ssafy.a508.logcollector.cache.InMemoryQueryCache;
import ssafy.a508.logcollector.store.DocumentedLogReader;
import ssafy.a508.logcollector.store.StoreException;

/** DSH-530 로그 검색 캐시: 키 정규화 · 1초 ttl · 성공만 담기 · 바이트 상한(상한 앞 배치는 store.LogSearchCacheGateTest). 입력은 모두 지어낸 값이다. */
class LogSearchCacheTest {

    static final long NOW = Instant.parse("2030-01-02T00:00:00.700Z").toEpochMilli();
    final ObjectMapper mapper = new ObjectMapper();
    final MutableClock clock = new MutableClock(NOW);
    final SimpleMeterRegistry meters = new SimpleMeterRegistry();

    DocumentedLogQuery q(String json) {
        return DocumentedLogQuery.of(mapper.readValue(json, DocumentedLogQuery.Request.class), clock, ChronoUnit.SECONDS);
    }

    String key(String json) {
        return LogSearchCache.key(q(json), false);
    }

    static final String WINDOW = "\"from\":\"2030-01-01T23:00:00Z\",\"to\":\"2030-01-02T00:00:00Z\"";

    @Test
    @DisplayName("키: 배열 필터는 순서 · 중복과 상관없고, 레벨 대소문자는 가른다")
    void 키_배열_정규화() {
        String a = key("{" + WINDOW + ",\"device_ids\":[\"T-2\",\"T-1\"],\"levels\":[\"WARN\",\"ERROR\"],\"types\":[\"b\",\"a\",\"a\"]}");
        String b = key("{" + WINDOW + ",\"device_ids\":[\"T-1\",\"T-2\",\"T-1\"],\"levels\":[\"ERROR\",\"WARN\"],\"types\":[\"a\",\"b\"]}");
        assertThat(a).isEqualTo(b).startsWith("logs.search|");
        assertThat(key("{" + WINDOW + ",\"levels\":[\"error\"]}")).isNotEqualTo(key("{" + WINDOW + ",\"levels\":[\"ERROR\"]}"));
        assertThat(key("{" + WINDOW + ",\"text\":\"Abc\"}")).as("text 그대로").isNotEqualTo(key("{" + WINDOW + ",\"text\":\"abc\"}"));
    }

    @Test
    @DisplayName("키: 빠진 값은 기본값과 같은 키, 다른 조건 · 실패 테이블은 다른 키")
    void 키_기본값() {
        assertThat(key("{" + WINDOW + "}"))
                .isEqualTo(key("{" + WINDOW + ",\"limit\":100,\"noise\":\"include\",\"only_errors\":false}"));
        assertThat(key("{" + WINDOW + ",\"limit\":30}")).isNotEqualTo(key("{" + WINDOW + "}"));
        assertThat(key("{" + WINDOW + ",\"noise\":\"exclude\"}")).isNotEqualTo(key("{" + WINDOW + "}"));
        assertThat(key("{" + WINDOW + ",\"data\":[{\"path\":\"core_heat\",\"op\":\"=\",\"value\":1}]}"))
                .as("숫자 1과 문자열 \"1\"").isNotEqualTo(key("{" + WINDOW + ",\"data\":[{\"path\":\"core_heat\",\"op\":\"=\",\"value\":\"1\"}]}"));
        assertThat(LogSearchCache.key(q("{" + WINDOW + "}"), true)).startsWith("logs.failures|")
                .isNotEqualTo(key("{" + WINDOW + "}"));
    }

    @Test
    @DisplayName("키: to 가 없으면 지금 시각을 초로 내려 같은 초의 요청이 같은 키 · 같은 조회 기간을 쓴다")
    void 키_to_기본값_초() {
        DocumentedLogQuery first = q("{}");
        assertThat(first.to()).isEqualTo(Instant.parse("2030-01-02T00:00:00Z"));
        clock.ms += 299; // 같은 초(.999)
        assertThat(key("{}")).isEqualTo(LogSearchCache.key(first, false));
        clock.ms += 1;
        assertThat(key("{}")).isNotEqualTo(LogSearchCache.key(first, false));
        // 집계(기존 of)는 밀리초 그대로
        assertThat(DocumentedLogQuery.of(mapper.readValue("{}", DocumentedLogQuery.Request.class), clock).to())
                .isEqualTo(Instant.ofEpochMilli(clock.ms));
    }

    @Test
    @DisplayName("키: 커서 페이지는 to 와 상관없이 같은 키(결과에 닿지 않음), 커서가 없으면 to 가 키에 든다")
    void 키_커서() {
        String cursor = ",\"cursor\":{\"event_time\":\"2030-01-01T23:30:00Z\",\"device_id\":\"T-1\",\"source\":\"s.log\",\"offset\":7}";
        String from = "\"from\":\"2030-01-01T23:00:00Z\"";
        assertThat(key("{" + from + ",\"to\":\"2030-01-02T00:00:00Z\"" + cursor + "}"))
                .isEqualTo(key("{" + from + ",\"to\":\"2030-01-02T00:00:05Z\"" + cursor + "}"));
        assertThat(key("{" + from + ",\"to\":\"2030-01-02T00:00:00Z\"}"))
                .isNotEqualTo(key("{" + from + ",\"to\":\"2030-01-02T00:00:05Z\"}"));
        assertThat(key("{" + from + ",\"to\":\"2030-01-02T00:00:00Z\"" + cursor.replace("\"offset\":7", "\"offset\":8") + "}"))
                .isNotEqualTo(key("{" + from + ",\"to\":\"2030-01-02T00:00:00Z\"" + cursor + "}"));
    }

    @Test
    @DisplayName("1초 안에 같은 조건이면 DB를 다시 읽지 않고, 1초가 지나면 다시 읽는다 — 지표 태그 logs.search · logs.failures")
    void ttl_1초() {
        DocumentedLogReader reader = mock(DocumentedLogReader.class);
        when(reader.searchSized(any(), anyBoolean())).thenAnswer(inv -> sized(10));
        LogSearchCache cache = new LogSearchCache(new InMemoryQueryCache(clock, 100, meters), reader);
        DocumentedLogQuery query = q("{" + WINDOW + "}");

        DocumentedLogReader.Page first = cache.search(query, false);
        clock.ms += 999;
        assertThat(cache.search(query, false)).isSameAs(first);
        verify(reader, times(1)).searchSized(query, false);
        clock.ms += 1;
        assertThat(cache.search(query, false)).isNotSameAs(first);
        verify(reader, times(2)).searchSized(query, false);

        cache.search(query, true);
        verify(reader, times(1)).searchSized(query, true);
        assertThat(meters.get("oht.cache.requests").tag("cache", "logs.search").tag("result", "hit").counter().count()).isEqualTo(1);
        assertThat(meters.get("oht.cache.loads").tag("cache", "logs.failures").tag("result", "success").counter().count()).isEqualTo(1);
    }

    @Test
    @DisplayName("실패(StoreException — 동시 실행 상한 포함)는 담지 않고 바로 다음 요청이 다시 읽는다")
    void 실패_안_담음() {
        DocumentedLogReader reader = mock(DocumentedLogReader.class);
        StoreException busy = new StoreException("search concurrency limit reached");
        when(reader.searchSized(any(), anyBoolean())).thenThrow(busy).thenAnswer(inv -> sized(10));
        LogSearchCache cache = new LogSearchCache(new InMemoryQueryCache(clock, 100, meters), reader);
        DocumentedLogQuery query = q("{" + WINDOW + "}");

        assertThatThrownBy(() -> cache.search(query, false)).isSameAs(busy);
        assertThat(cache.search(query, false).rows()).hasSize(10);
        verify(reader, times(2)).searchSized(eq(query), eq(false));
    }

    @Test
    @DisplayName("바이트 상한: 무게(JSON 바이트 x 4)가 max-bytes 를 넘으면 덜 쓰는 검색 결과부터 뺀다")
    void 바이트_상한() {
        DocumentedLogReader reader = mock(DocumentedLogReader.class);
        when(reader.searchSized(any(), anyBoolean())).thenAnswer(inv -> new DocumentedLogReader.Sized(
                new DocumentedLogReader.Page(List.of(), null), 1_000)); // 무게 4,000
        InMemoryQueryCache store = new InMemoryQueryCache(clock, 100, 10_000, meters);
        LogSearchCache cache = new LogSearchCache(store, reader);
        for (int i = 0; i < 5; i++) {
            cache.search(q("{" + WINDOW + ",\"device_ids\":[\"T-" + i + "\"]}"), false);
        }
        assertThat(store.weightedBytes()).isLessThanOrEqualTo(10_000);
        assertThat(store.size()).isLessThanOrEqualTo(2);
    }

    private static DocumentedLogReader.Sized sized(int rows) {
        List<java.util.Map<String, Object>> list = new ArrayList<>();
        for (int i = 0; i < rows; i++) list.add(java.util.Map.of("device_id", "T-" + i));
        return new DocumentedLogReader.Sized(new DocumentedLogReader.Page(list, null), rows * 20L);
    }

    static final class MutableClock extends Clock {
        volatile long ms;

        MutableClock(long ms) {
            this.ms = ms;
        }

        @Override
        public ZoneOffset getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return Instant.ofEpochMilli(ms);
        }
    }
}
