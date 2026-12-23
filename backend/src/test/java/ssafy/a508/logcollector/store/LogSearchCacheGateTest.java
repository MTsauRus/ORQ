package ssafy.a508.logcollector.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import tools.jackson.databind.ObjectMapper;

import ssafy.a508.logcollector.api.DocumentedLogQuery;
import ssafy.a508.logcollector.api.LogSearchCache;
import ssafy.a508.logcollector.cache.InMemoryQueryCache;

/**
 * DSH-530 로그 검색 캐시는 검색 동시 실행 상한(QueryGate, 4자리) 앞에 있다 — 실제 {@link DocumentedLogReader}로 확인한다
 * (LogReader 조회만 흉내 낸다). QueryGate · LogReader 조회가 패키지 내부라 store 패키지에 둔다. 입력은 모두 지어낸 값이다.
 */
class LogSearchCacheGateTest {

    static final String WINDOW = "\"from\":\"2030-01-01T23:00:00Z\",\"to\":\"2030-01-02T00:00:00Z\"";
    final ObjectMapper mapper = new ObjectMapper();
    final Clock clock = Clock.fixed(Instant.parse("2030-01-02T00:00:00Z"), ZoneOffset.UTC);
    final SimpleMeterRegistry meters = new SimpleMeterRegistry();

    DocumentedLogQuery q(String json) {
        return DocumentedLogQuery.of(mapper.readValue(json, DocumentedLogQuery.Request.class), clock, ChronoUnit.SECONDS);
    }

    @Test
    @DisplayName("상한 앞: 적중과 진행 중 조회를 기다리는 호출은 자리를 쓰지 않는다")
    void 상한_앞() throws Exception {
        LogReader base = mock(LogReader.class);
        when(base.noiseColumn(anyBoolean())).thenReturn("'none' AS noise_class");
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean block = new AtomicBoolean(false);
        AtomicInteger blocked = new AtomicInteger();
        when(base.query(anyString(), anyMap(), anyString(), any(Duration.class))).thenAnswer(inv -> {
            if (block.get()) {
                blocked.incrementAndGet();
                if (!release.await(5, TimeUnit.SECONDS)) throw new IllegalStateException("latch timeout");
            }
            return List.of();
        });
        DocumentedLogReader reader = new DocumentedLogReader(base, new StoreProperties(new StoreProperties.Clickhouse(
                "http://localhost:8123", "u", "p", "oht", "logs_v2", Duration.ofSeconds(30), Duration.ofSeconds(10))), mapper, meters);
        LogSearchCache cache = new LogSearchCache(new InMemoryQueryCache(clock, 100, meters), reader);

        DocumentedLogQuery cached = q("{" + WINDOW + ",\"device_ids\":[\"T-A\"]}");
        DocumentedLogReader.Page page = cache.search(cached, false);

        block.set(true);
        ExecutorService pool = Executors.newFixedThreadPool(8);
        try {
            DocumentedLogQuery joined = q("{" + WINDOW + ",\"device_ids\":[\"T-J\"]}");
            List<Future<DocumentedLogReader.Page>> running = new ArrayList<>();
            running.add(pool.submit(() -> cache.search(joined, false)));
            for (int i = 1; i <= 3; i++) {
                DocumentedLogQuery other = q("{" + WINDOW + ",\"device_ids\":[\"T-" + i + "\"]}");
                running.add(pool.submit(() -> cache.search(other, false)));
            }
            waitUntil(() -> blocked.get() >= 4); // 네 자리 모두 DB 조회 중
            List<Future<DocumentedLogReader.Page>> joiners = new ArrayList<>();
            for (int i = 0; i < 3; i++) joiners.add(pool.submit(() -> cache.search(joined, false)));
            waitUntil(() -> missCount() >= 1 + 4 + 3);

            assertThat(cache.search(cached, false)).as("적중은 상한에 걸리지 않는다").isSameAs(page);
            assertThat(rejected()).as("기다리는 호출도 자리를 쓰지 않았다").isZero();
            assertThatThrownBy(() -> cache.search(q("{" + WINDOW + ",\"device_ids\":[\"T-Z\"]}"), false))
                    .isInstanceOf(StoreException.class).hasMessage("search concurrency limit reached");
            assertThat(rejected()).isEqualTo(1);

            release.countDown();
            DocumentedLogReader.Page leader = running.getFirst().get(5, TimeUnit.SECONDS);
            for (Future<DocumentedLogReader.Page> f : joiners) assertThat(f.get(5, TimeUnit.SECONDS)).isSameAs(leader);
            for (Future<DocumentedLogReader.Page> f : running) f.get(5, TimeUnit.SECONDS);
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    private double missCount() {
        var c = meters.find("oht.cache.requests").tag("cache", "logs.search").tag("result", "miss").counter();
        return c == null ? 0 : c.count();
    }

    private double rejected() {
        return meters.get("oht.query.rejected").tag("reader", "documented").counter().count();
    }

    private static void waitUntil(java.util.function.BooleanSupplier ok) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!ok.getAsBoolean()) {
            if (System.nanoTime() > deadline) throw new AssertionError("condition not reached in time");
            Thread.sleep(5);
        }
        Thread.sleep(50); // miss 를 센 뒤 진행 중 조회를 기다리러 들어갈 틈
    }

}
