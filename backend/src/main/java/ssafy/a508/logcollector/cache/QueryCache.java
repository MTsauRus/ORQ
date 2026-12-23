package ssafy.a508.logcollector.cache;

import java.time.Duration;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * DSH-530 조회 결과 캐시. 지금은 JVM 메모리({@link InMemoryQueryCache}), 조회 서버가 여러 대가 되면 Redis 구현으로 바꾼다
 * ({@code oht.cache.type}, {@link QueryCacheConfig}).
 *
 * <p>키는 {@code 엔드포인트|정규화한 파라미터} 꼴이다(예 {@code devices|status}). 첫 {@code |} 앞이 지표 태그(cache)가 되므로
 * 그 앞부분은 코드에 고정된 짧은 이름만 쓴다(요청 값을 넣으면 지표 종류가 끝없이 늘어난다).
 *
 * <p>구현이 지켜야 할 것:
 * <ul>
 *   <li>값의 나이는 적재(loader)를 <b>시작한 때</b>부터 잰다 — 결과가 그 시각 기준 자료이므로. 적재가 ttl보다 오래 걸리면
 *       그 결과는 기다리던 호출에만 돌려주고 다음 호출은 다시 적재한다.</li>
 *   <li>같은 키를 동시에 부르면 적재는 한 번만 하고(single-flight) 나머지는 그 결과를 기다려 같이 받는다.
 *       적재가 실패하면 기다리던 호출 모두에 같은 예외를 던진다.</li>
 *   <li>실패 캐시: {@code cacheFailure}가 참인 예외는 <b>실패한 때</b>부터 ttl 동안 담아 두고 같은 인스턴스를 다시 던진다
 *       (막힌 DB를 폴링마다 다시 두드리지 않게). 그러므로 스택 · suppressed를 남기지 않는 예외(StoreException)에만 쓴다.</li>
 *   <li>ttl 0이면 담지 않는다(동시 호출끼리 적재를 나누는 것만 한다).</li>
 * </ul>
 */
public interface QueryCache {

    /** 실패는 담지 않는다. */
    default <T> T get(String key, Duration ttl, CacheType<T> type, Supplier<T> loader) {
        return get(key, ttl, type, loader, e -> false);
    }

    /**
     * @param key          {@code 엔드포인트|파라미터}
     * @param ttl          값(또는 담은 실패)을 다시 쓰는 시간. 음수면 IllegalArgumentException
     * @param type         값 타입(Redis 구현의 역직렬화용)
     * @param loader       캐시에 없거나 지났을 때 부르는 적재. 동시에 부른 같은 키에는 한 번만 불린다
     * @param cacheFailure 참이면 그 예외를 ttl 동안 담아 두고 다시 던진다
     */
    <T> T get(String key, Duration ttl, CacheType<T> type, Supplier<T> loader, Predicate<? super RuntimeException> cacheFailure);

    /** 담긴 값 · 실패를 지운다. 이미 돌고 있는 적재의 결과는 끝난 뒤 담길 수 있다. */
    void invalidate(String key);

    /** 지표 태그로 쓰는 키 앞부분(첫 {@code |} 앞, 없으면 키 전체) */
    static String prefix(String key) {
        int bar = key.indexOf('|');
        return bar < 0 ? key : key.substring(0, bar);
    }
}
