package ssafy.a508.logcollector.cache;

import java.time.Clock;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.function.ToLongFunction;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Expiry;
import com.github.benmanes.caffeine.cache.Ticker;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * DSH-530 JVM 메모리 조회 캐시(Caffeine). 값 객체를 그대로 담는다 — 직렬화가 없어 담고 꺼내는 비용이 거의 없다.
 *
 * <p>항목마다 ttl이 달라서 만료 시각을 항목에 직접 적고, Caffeine에는 그 남은 시간을 {@link Expiry}로 알려 지난 항목을 치우게 한다.
 * 시계는 주입한 {@link Clock}(테스트가 시간을 움직인다)이며 Caffeine의 시계(ticker)도 같은 Clock을 쓴다. 꺼낼 때도 만료 시각을
 * 직접 확인하므로 Caffeine 정리 시점과 상관없이 ttl이 정확하다.
 *
 * <p>저장소는 둘이다. 크기를 모르는 값(장비 상태 등)은 개수 상한({@code maxEntries}), {@link CacheType#weigher()}가 있는 값
 * (로그 검색 페이지 — 한 건이 수십 KB ~ 수십 MB)은 바이트 상한({@code maxBytes})으로 따로 묶는다. 큰 검색 결과가 작은 항목을
 * 밀어내지 않고, 검색 결과가 아무리 많아도 힙을 {@code maxBytes} 넘게 쓰지 않는다. 넘으면 Caffeine이 덜 쓰는 항목부터 뺀다.
 *
 * <p>같은 키의 동시 적재는 {@code inFlight}의 future 하나로 모은다. Caffeine의 compute 안에서 적재하면 같은 해시 칸의 다른 키까지
 * 막히므로(조회는 수 초 걸린다) 적재는 그 밖에서 한다.
 *
 * <p>지표(키 앞부분 = cache 태그): {@code oht.cache.requests{result=hit|miss}}(진행 중 적재를 기다린 호출도 miss),
 * {@code oht.cache.loads{result=success|failure}}(실제 적재 수), {@code oht.cache.size{store=count|weighted}},
 * {@code oht.cache.weight}(바이트 저장소의 추정 바이트).
 */
public class InMemoryQueryCache implements QueryCache {

    /** 바이트 상한 기본값(oht.cache.max-bytes) */
    public static final long DEFAULT_MAX_BYTES = 64L * 1024 * 1024;
    /** 바이트 저장소에 담는 실패 한 건의 무게(실제로는 예외 객체 하나) */
    private static final int FAILURE_WEIGHT = 1024;

    private final Clock clock;
    private final Cache<String, Entry> counted;
    private final Cache<String, Entry> weighted;
    private final Map<String, CompletableFuture<Entry>> inFlight = new ConcurrentHashMap<>();
    private final MeterRegistry meters;
    private final Map<String, Meters> meterByPrefix = new ConcurrentHashMap<>();

    public InMemoryQueryCache(Clock clock, long maxEntries, MeterRegistry meters) {
        this(clock, maxEntries, DEFAULT_MAX_BYTES, meters);
    }

    public InMemoryQueryCache(Clock clock, long maxEntries, long maxBytes, MeterRegistry meters) {
        if (maxEntries < 1) {
            throw new IllegalArgumentException("oht.cache.max-entries must be at least 1");
        }
        if (maxBytes < 1) {
            throw new IllegalArgumentException("oht.cache.max-bytes must be positive");
        }
        this.clock = Objects.requireNonNull(clock, "clock");
        this.meters = Objects.requireNonNull(meters, "meters");
        Ticker ticker = () -> TimeUnit.MILLISECONDS.toNanos(clock.millis());
        // 정리(만료 · 상한 초과 제거)를 호출한 스레드에서 바로 한다. 항목 수가 작아 비용이 없고, 공용 ForkJoinPool을 쓰지 않는다.
        this.counted = Caffeine.newBuilder()
                .maximumSize(maxEntries)
                .expireAfter(new EntryExpiry())
                .ticker(ticker)
                .executor(Runnable::run)
                .build();
        this.weighted = Caffeine.newBuilder()
                .maximumWeight(maxBytes)
                .weigher((String key, Entry e) -> e.weight)
                .expireAfter(new EntryExpiry())
                .ticker(ticker)
                .executor(Runnable::run)
                .build();
        Gauge.builder("oht.cache.size", counted, Cache::estimatedSize).tag("store", "count")
                .description("entries held by the in-memory query cache (this JVM)").register(meters);
        Gauge.builder("oht.cache.size", weighted, Cache::estimatedSize).tag("store", "weighted")
                .description("entries held by the in-memory query cache (this JVM)").register(meters);
        Gauge.builder("oht.cache.weight", this, InMemoryQueryCache::weightedBytesNoCleanUp)
                .description("estimated heap bytes held by the byte-bounded query cache store (this JVM)")
                .baseUnit("bytes").register(meters);
    }

    @Override
    public <T> T get(String key, Duration ttl, CacheType<T> type, Supplier<T> loader,
                     Predicate<? super RuntimeException> cacheFailure) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(loader, "loader");
        Objects.requireNonNull(cacheFailure, "cacheFailure");
        if (ttl.isNegative()) {
            throw new IllegalArgumentException("ttl must not be negative: " + ttl);
        }
        Cache<String, Entry> store = type.weigher() == null ? counted : weighted;
        Meters m = meters(key);
        Entry fresh = fresh(store, key);
        if (fresh != null) {
            m.hit.increment();
            return fresh.unwrap();
        }
        m.miss.increment();
        CompletableFuture<Entry> mine = new CompletableFuture<>();
        CompletableFuture<Entry> running = inFlight.putIfAbsent(key, mine);
        if (running != null) {
            return running.join().unwrap(); // 다른 호출이 적재 중 — 그 결과(실패 포함)를 같이 받는다
        }
        try {
            // 위에서 캐시를 본 뒤 다른 호출이 적재를 끝내고 자리를 비웠을 수 있다
            fresh = fresh(store, key);
            if (fresh != null) {
                mine.complete(fresh);
                return fresh.unwrap();
            }
            Entry loaded = load(store, key, ttl, type, loader, cacheFailure, m);
            mine.complete(loaded);
            return loaded.unwrap();
        } catch (Throwable t) { // load 밖(캐시 접근)에서 난 예외도 기다리는 호출을 풀어 준다
            mine.complete(new Entry(null, t, 0, 0));
            throw t;
        } finally {
            inFlight.remove(key, mine);
        }
    }

    /** 적재 한 번. 성공은 시작 시각 + ttl, 담는 실패는 실패 시각 + ttl까지. 결과는 기다리는 호출에 넘기려고 Entry로 돌려준다. */
    private <T> Entry load(Cache<String, Entry> store, String key, Duration ttl, CacheType<T> type, Supplier<T> loader,
                           Predicate<? super RuntimeException> cacheFailure, Meters m) {
        long ttlMs = ttl.toMillis();
        long started = clock.millis();
        T value;
        try {
            value = loader.get();
        } catch (RuntimeException e) {
            m.loadFailure.increment();
            Entry failed = new Entry(null, e, clock.millis() + ttlMs, FAILURE_WEIGHT); // 느리게 실패해도 실패한 때부터 ttl
            if (ttlMs > 0 && cacheFailure.test(e)) {
                store.put(key, failed);
            }
            return failed;
        } catch (Error e) {
            m.loadFailure.increment();
            return new Entry(null, e, 0, 0);
        }
        m.loadSuccess.increment();
        Entry ok = new Entry(value, null, started + ttlMs, weight(type.weigher(), value));
        if (ttlMs > 0) {
            store.put(key, ok);
        }
        return ok;
    }

    private static <T> int weight(ToLongFunction<? super T> weigher, T value) {
        if (weigher == null) {
            return 1;
        }
        long w = weigher.applyAsLong(value);
        return (int) Math.max(1, Math.min(Integer.MAX_VALUE, w));
    }

    private Entry fresh(Cache<String, Entry> store, String key) {
        Entry e = store.getIfPresent(key);
        return e != null && clock.millis() < e.expiresAt ? e : null;
    }

    @Override
    public void invalidate(String key) {
        counted.invalidate(key);
        weighted.invalidate(key);
    }

    /** 지금 담긴 항목 수(두 저장소 합, 지난 항목 정리 뒤) */
    public long size() {
        counted.cleanUp();
        weighted.cleanUp();
        return counted.estimatedSize() + weighted.estimatedSize();
    }

    /** 바이트 저장소에 담긴 추정 바이트(지난 항목 정리 뒤) */
    public long weightedBytes() {
        weighted.cleanUp();
        return weightedBytesNoCleanUp();
    }

    private long weightedBytesNoCleanUp() {
        return weighted.policy().eviction().map(e -> e.weightedSize().orElse(0)).orElse(0L);
    }

    private Meters meters(String key) {
        return meterByPrefix.computeIfAbsent(QueryCache.prefix(key), p -> new Meters(meters, p));
    }

    /** 값 또는 실패 하나와 그 만료 시각(epoch ms) · 무게. 기다리는 호출에 넘길 때는 만료 시각을 보지 않는다. */
    private record Entry(Object value, Throwable failure, long expiresAt, int weight) {

        @SuppressWarnings("unchecked")
        <T> T unwrap() {
            if (failure instanceof RuntimeException e) {
                throw e;
            }
            if (failure instanceof Error e) {
                throw e;
            }
            return (T) value;
        }
    }

    /** Caffeine에 항목별 남은 시간을 알린다. ticker가 Clock 밀리초를 나노초로 바꾼 값이라 같은 기준으로 뺀다. */
    private static final class EntryExpiry implements Expiry<String, Entry> {

        @Override
        public long expireAfterCreate(String key, Entry value, long currentTime) {
            return Math.max(0, TimeUnit.MILLISECONDS.toNanos(value.expiresAt) - currentTime);
        }

        @Override
        public long expireAfterUpdate(String key, Entry value, long currentTime, long currentDuration) {
            return expireAfterCreate(key, value, currentTime);
        }

        @Override
        public long expireAfterRead(String key, Entry value, long currentTime, long currentDuration) {
            return currentDuration;
        }
    }

    private static final class Meters {
        final Counter hit;
        final Counter miss;
        final Counter loadSuccess;
        final Counter loadFailure;

        Meters(MeterRegistry registry, String cache) {
            hit = requests(registry, cache, "hit");
            miss = requests(registry, cache, "miss");
            loadSuccess = loads(registry, cache, "success");
            loadFailure = loads(registry, cache, "failure");
        }

        private static Counter requests(MeterRegistry registry, String cache, String result) {
            return Counter.builder("oht.cache.requests").tag("cache", cache).tag("result", result)
                    .description("query cache lookups: hit = served from the cache (including cached failures), "
                            + "miss = loaded or joined an in-flight load")
                    .register(registry);
        }

        private static Counter loads(MeterRegistry registry, String cache, String result) {
            return Counter.builder("oht.cache.loads").tag("cache", cache).tag("result", result)
                    .description("query cache loader calls (one per single-flight load)").register(registry);
        }
    }
}
