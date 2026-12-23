package ssafy.a508.logcollector.store;

import java.util.concurrent.Semaphore;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * 조회 동시 실행 상한. 넘으면 기다리지 않고 바로 거절한다({@link StoreException} → 503 STORE_UNAVAILABLE).
 * QA-916: 상한에 걸리는지 보이도록 실행 중 수 · 상한 · 거절 수를 reader 라벨로 내보낸다.
 */
final class QueryGate {

    private final Semaphore slots;
    private final Counter rejected;

    QueryGate(String reader, int limit, MeterRegistry meters) {
        this.slots = new Semaphore(limit);
        this.rejected = Counter.builder("oht.query.rejected").tag("reader", reader)
                .description("search requests rejected by the concurrency limit").register(meters);
        Gauge.builder("oht.query.inflight", slots, s -> limit - s.availablePermits()).tag("reader", reader)
                .description("search requests running now").register(meters);
        Gauge.builder("oht.query.inflight.limit", slots, s -> limit).tag("reader", reader)
                .description("configured max concurrent search requests").register(meters);
    }

    void acquire() {
        if (!slots.tryAcquire()) {
            rejected.increment();
            throw new StoreException("search concurrency limit reached");
        }
    }

    void release() {
        slots.release();
    }
}
