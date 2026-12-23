package ssafy.a508.logcollector.cache;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import tools.jackson.core.type.TypeReference;

class InMemoryQueryCacheTest {

    static final long NOW = 1_900_000_000_000L;
    static final Duration TTL = Duration.ofSeconds(2);
    static final CacheType<String> STRING = CacheType.of(String.class);

    MutableClock clock;
    SimpleMeterRegistry meters;
    InMemoryQueryCache cache;

    @BeforeEach
    void setUp() {
        clock = new MutableClock(NOW);
        meters = new SimpleMeterRegistry();
        cache = new InMemoryQueryCache(clock, 100, meters);
    }

    /** 부를 때마다 "v1", "v2" … 를 만들고 횟수를 센다 */
    static final class CountingLoader implements Supplier<String> {
        final AtomicInteger calls = new AtomicInteger();

        @Override
        public String get() {
            return "v" + calls.incrementAndGet();
        }
    }

    @Test
    @DisplayName("ttl 안에 다시 부르면 적재하지 않고 같은 객체를 돌려준다")
    void ttl_안_적중() {
        CountingLoader loader = new CountingLoader();
        String first = cache.get("devices|status", TTL, STRING, loader);
        clock.ms += 1_999;
        assertThat(cache.get("devices|status", TTL, STRING, loader)).isSameAs(first);
        assertThat(loader.calls).hasValue(1);

        assertThat(count("oht.cache.requests", "devices", "hit")).isEqualTo(1);
        assertThat(count("oht.cache.requests", "devices", "miss")).isEqualTo(1);
        assertThat(count("oht.cache.loads", "devices", "success")).isEqualTo(1);
    }

    @Test
    @DisplayName("ttl 이 지나면 다시 적재한다 — 키마다 ttl 이 달라도 각자 지난다")
    void 만료_항목별_ttl() {
        CountingLoader a = new CountingLoader();
        CountingLoader b = new CountingLoader();
        cache.get("a|1", Duration.ofSeconds(1), STRING, a);
        cache.get("b|1", Duration.ofSeconds(5), STRING, b);

        clock.ms += 1_000;
        assertThat(cache.get("a|1", Duration.ofSeconds(1), STRING, a)).isEqualTo("v2");
        assertThat(cache.get("b|1", Duration.ofSeconds(5), STRING, b)).isEqualTo("v1");

        clock.ms += 4_000;
        assertThat(cache.get("b|1", Duration.ofSeconds(5), STRING, b)).isEqualTo("v2");
    }

    @Test
    @DisplayName("값의 나이는 적재를 시작한 때부터 — ttl 보다 오래 걸린 적재 결과는 다음 호출이 다시 적재한다")
    void 나이는_적재_시작부터() {
        AtomicInteger calls = new AtomicInteger();
        Supplier<String> slow = () -> {
            clock.ms += 1_500;
            return "v" + calls.incrementAndGet();
        };
        assertThat(cache.get("k", TTL, STRING, slow)).isEqualTo("v1");
        clock.ms += 499; // 시작 + 1,999ms
        assertThat(cache.get("k", TTL, STRING, slow)).isEqualTo("v1");
        clock.ms += 1;
        assertThat(cache.get("k", TTL, STRING, slow)).isEqualTo("v2");
    }

    @Test
    @DisplayName("같은 키를 동시에 부르면 적재는 한 번이고 모두 같은 값을 받는다")
    void single_flight() throws Exception {
        int threads = 8;
        AtomicInteger calls = new AtomicInteger();
        CountDownLatch release = new CountDownLatch(1);
        Supplier<String> loader = () -> {
            calls.incrementAndGet();
            await(release);
            return new StringBuilder("shared").toString(); // 매번 새 객체 — 같은 인스턴스를 받았는지 본다
        };
        List<Future<String>> results = runConcurrently(threads, () -> cache.get("logs|q", TTL, STRING, loader));
        waitForMisses("logs", threads); // 모두 캐시를 놓치고 적재 중인 결과를 기다리는 상태
        release.countDown();

        String first = results.get(0).get(5, TimeUnit.SECONDS);
        for (Future<String> f : results) {
            assertThat(f.get(5, TimeUnit.SECONDS)).isSameAs(first);
        }
        assertThat(calls).hasValue(1);
        assertThat(count("oht.cache.loads", "logs", "success")).isEqualTo(1);
    }

    @Test
    @DisplayName("동시 적재가 실패하면 기다리던 호출 모두 같은 예외를 받고, 담지 않는 실패라 다음 호출은 다시 적재한다")
    void single_flight_실패_전달() throws Exception {
        int threads = 6;
        AtomicInteger calls = new AtomicInteger();
        CountDownLatch release = new CountDownLatch(1);
        IllegalStateException boom = new IllegalStateException("boom");
        Supplier<String> loader = () -> {
            calls.incrementAndGet();
            await(release);
            throw boom;
        };
        List<Future<String>> results = runConcurrently(threads, () -> cache.get("logs|q", TTL, STRING, loader));
        waitForMisses("logs", threads);
        release.countDown();

        for (Future<String> f : results) {
            assertThatThrownBy(() -> f.get(5, TimeUnit.SECONDS)).cause().isSameAs(boom);
        }
        assertThat(calls).hasValue(1);
        assertThat(count("oht.cache.loads", "logs", "failure")).isEqualTo(1);

        assertThat(cache.get("logs|q", TTL, STRING, () -> "ok")).as("실패는 담지 않았다").isEqualTo("ok");
    }

    @Test
    @DisplayName("실패 캐시: 고른 예외는 실패한 때부터 ttl 동안 같은 인스턴스를 다시 던지고 적재하지 않는다")
    void 실패_캐시() {
        AtomicInteger calls = new AtomicInteger();
        IllegalStateException down = new IllegalStateException("store down");
        Supplier<String> failing = () -> {
            calls.incrementAndGet();
            clock.ms += 5_000; // 느린 실패
            throw down;
        };
        assertThatThrownBy(() -> cache.get("devices|status", TTL, STRING, failing, e -> e == down)).isSameAs(down);
        clock.ms += 1_999;
        assertThatThrownBy(() -> cache.get("devices|status", TTL, STRING, failing, e -> e == down)).isSameAs(down);
        assertThat(calls).hasValue(1);
        assertThat(count("oht.cache.requests", "devices", "hit")).as("담긴 실패를 돌려준 것도 적중").isEqualTo(1);

        clock.ms += 1;
        assertThat(cache.get("devices|status", TTL, STRING, () -> "back", e -> e == down)).isEqualTo("back");
    }

    @Test
    @DisplayName("실패 캐시: 고르지 않은 예외는 담지 않는다")
    void 실패_캐시_고르지_않은_예외() {
        IllegalArgumentException other = new IllegalArgumentException("bug");
        assertThatThrownBy(() -> cache.get("k", TTL, STRING, () -> { throw other; }, e -> e instanceof IllegalStateException))
                .isSameAs(other);
        assertThat(cache.get("k", TTL, STRING, () -> "ok", e -> e instanceof IllegalStateException)).isEqualTo("ok");
    }

    @Test
    @DisplayName("Error 도 그대로 던지고 담지 않는다")
    void error_전달() {
        AssertionError err = new AssertionError("fatal");
        assertThatThrownBy(() -> cache.get("k", TTL, STRING, () -> { throw err; }, e -> true)).isSameAs(err);
        assertThat(cache.get("k", TTL, STRING, () -> "ok")).isEqualTo("ok");
    }

    @Test
    @DisplayName("invalidate 하면 ttl 안이어도 다시 적재한다(담긴 실패도 지운다)")
    void invalidate() {
        CountingLoader loader = new CountingLoader();
        cache.get("k", TTL, STRING, loader);
        cache.invalidate("k");
        assertThat(cache.get("k", TTL, STRING, loader)).isEqualTo("v2");

        IllegalStateException down = new IllegalStateException("down");
        cache.invalidate("k");
        assertThatThrownBy(() -> cache.get("k", TTL, STRING, () -> { throw down; }, e -> true)).isSameAs(down);
        cache.invalidate("k");
        assertThat(cache.get("k", TTL, STRING, loader)).isEqualTo("v3");
    }

    @Test
    @DisplayName("항목 수 상한을 넘으면 덜 쓰는 항목을 빼 상한 안으로 줄인다")
    void 개수_상한() {
        InMemoryQueryCache small = new InMemoryQueryCache(clock, 10, meters);
        for (int i = 0; i < 100; i++) {
            small.get("k|" + i, Duration.ofMinutes(10), STRING, () -> "v");
        }
        assertThat(small.size()).isLessThanOrEqualTo(10);
    }

    @Test
    @DisplayName("지난 항목은 Caffeine 이 주입한 시계로 치운다")
    void 지난_항목_정리() {
        cache.get("a|1", Duration.ofSeconds(1), STRING, () -> "v");
        cache.get("b|1", Duration.ofSeconds(10), STRING, () -> "v");
        assertThat(cache.size()).isEqualTo(2);
        clock.ms += 1_000;
        assertThat(cache.size()).isEqualTo(1);
    }

    @Test
    @DisplayName("ttl 0 이면 담지 않고 매번 적재한다, 음수 ttl 은 거절한다")
    void ttl_0과_음수() {
        CountingLoader loader = new CountingLoader();
        cache.get("k", Duration.ZERO, STRING, loader);
        cache.get("k", Duration.ZERO, STRING, loader);
        assertThat(loader.calls).hasValue(2);
        assertThat(cache.size()).isZero();

        assertThatThrownBy(() -> cache.get("k", Duration.ofMillis(-1), STRING, loader))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("CacheType 은 제네릭 타입도 담는다(Redis 구현의 역직렬화용) — 메모리 구현은 객체를 그대로 돌려준다")
    void cache_type() {
        CacheType<List<String>> type = CacheType.of(new TypeReference<List<String>>() { });
        assertThat(type.type().getTypeName()).isEqualTo("java.util.List<java.lang.String>");
        List<String> value = List.of("a");
        assertThat(cache.get("k", TTL, type, () -> value)).isSameAs(value);
        assertThat(CacheType.of(String.class).type()).isEqualTo(String.class);
    }

    @Test
    @DisplayName("지표 태그는 키의 첫 | 앞부분")
    void 지표_태그() {
        assertThat(QueryCache.prefix("logs|search|x")).isEqualTo("logs");
        assertThat(QueryCache.prefix("plain")).isEqualTo("plain");
        cache.get("logs|a", TTL, STRING, () -> "v");
        cache.get("logs|b", TTL, STRING, () -> "v");
        assertThat(count("oht.cache.requests", "logs", "miss")).isEqualTo(2);
        assertThat(meters.get("oht.cache.size").tag("store", "count").gauge().value()).isEqualTo(2);
        assertThat(meters.get("oht.cache.size").tag("store", "weighted").gauge().value()).isZero();
    }

    @Test
    @DisplayName("무게를 아는 값은 바이트 상한 저장소에 따로 담아, 큰 값이 넘쳐도 개수 저장소 항목은 밀려나지 않는다")
    void 바이트_저장소_분리() {
        InMemoryQueryCache split = new InMemoryQueryCache(clock, 10, 1_000, new SimpleMeterRegistry());
        CacheType<String> heavy = CacheType.of(String.class).weighedBy(s -> 400);
        split.get("devices|status", Duration.ofMinutes(10), STRING, () -> "small");
        for (int i = 0; i < 10; i++) {
            split.get("logs.search|" + i, Duration.ofMinutes(10), heavy, () -> "big");
        }
        assertThat(split.weightedBytes()).isLessThanOrEqualTo(1_000);
        CountingLoader again = new CountingLoader();
        assertThat(split.get("devices|status", Duration.ofMinutes(10), STRING, again)).isEqualTo("small");
        assertThat(again.calls).hasValue(0);
        assertThat(split.size()).isLessThanOrEqualTo(1 + 2);
    }

    private double count(String name, String cacheTag, String result) {
        var counter = meters.find(name).tag("cache", cacheTag).tag("result", result).counter();
        return counter == null ? 0 : counter.count();
    }

    private void waitForMisses(String cacheTag, int n) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (count("oht.cache.requests", cacheTag, "miss") < n) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("threads did not reach the cache in time");
            }
            Thread.sleep(5);
        }
        Thread.sleep(50); // miss 를 센 뒤 적재 중인 결과를 기다리러 들어갈 틈
    }

    private static <T> List<Future<T>> runConcurrently(int threads, java.util.concurrent.Callable<T> task) {
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        List<Future<T>> results = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            results.add(pool.submit(task));
        }
        pool.shutdown();
        return results;
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) {
                throw new IllegalStateException("latch timeout");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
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
