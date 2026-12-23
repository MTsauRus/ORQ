package ssafy.a508.logcollector.ingest;

import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicLong;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * 수집 요청의 유입 상한(SRV-201). 동시 요청 수와 처리 중인 본문 바이트 합(해제 후)을 JVM 하나 기준으로 센다.
 *
 * <p>넘으면 기다리지 않고 바로 {@link IngestBusyException}(503 INGEST_BUSY). 기다리면 Tomcat 스레드와 연결을 그대로
 * 붙잡아 상한을 둔 의미가 없어진다. 요청이 끝나면(200 · 4xx · 503 어느 경로든) {@link Permit#close()}로 반납한다.
 * 가상 스레드는 이 상한을 대신하지 않는다.
 */
public class AdmissionLimiter {

    private final int maxConcurrent;
    private final long maxBytes;
    private final Semaphore slots;
    private final AtomicLong inFlightBytes = new AtomicLong();
    private final Counter busyRequests;
    private final Counter busyBytes;

    public AdmissionLimiter(int maxConcurrent, long maxBytes, MeterRegistry meters) {
        this.maxConcurrent = maxConcurrent;
        this.maxBytes = maxBytes;
        this.slots = new Semaphore(maxConcurrent);
        // QA-916: 503이 어느 상한에서 났는지. 요청 수를 늘릴지 힙과 바이트 상한을 늘릴지가 여기서 갈린다.
        this.busyRequests = busyCounter(meters, "requests");
        this.busyBytes = busyCounter(meters, "bytes");
        Gauge.builder("oht.ingest.inflight.requests", this, AdmissionLimiter::inFlightRequests)
                .description("ingest requests currently admitted (this JVM)").register(meters);
        Gauge.builder("oht.ingest.inflight.bytes", inFlightBytes, AtomicLong::get)
                .description("decompressed body bytes reserved by admitted requests (this JVM)")
                .baseUnit("bytes").register(meters);
        // OPS-806: 사용률(현재값 ÷ 상한)을 그리려고 설정 상한도 내보낸다(상수).
        Gauge.builder("oht.ingest.inflight.limit.requests", this, l -> l.maxConcurrent)
                .description("configured max concurrent ingest requests (this JVM)").register(meters);
        Gauge.builder("oht.ingest.inflight.limit.bytes", this, l -> l.maxBytes)
                .description("configured max in-flight decompressed bytes (this JVM)")
                .baseUnit("bytes").register(meters);
    }

    private static Counter busyCounter(MeterRegistry meters, String limit) {
        return Counter.builder("oht.ingest.busy").tag("limit", limit)
                .description("ingest requests rejected with 503 by this admission limit (this JVM)").register(meters);
    }

    /** 동시 요청 자리를 하나 잡는다. 바이트는 아직 예약하지 않는다(읽으면서 {@link Permit#ensure}로 늘린다). */
    public Permit acquire() {
        if (!slots.tryAcquire()) {
            busyRequests.increment();
            throw new IngestBusyException("too many concurrent ingest requests (max " + maxConcurrent + ")");
        }
        return new Permit();
    }

    public int inFlightRequests() {
        return maxConcurrent - slots.availablePermits();
    }

    public long inFlightBytes() {
        return inFlightBytes.get();
    }

    /** 요청 하나의 자리와 바이트 예약. 한 요청 안에서만 쓰므로 스레드 안전할 필요가 없다. */
    public final class Permit implements AutoCloseable {

        private long reserved;
        private boolean closed;

        private Permit() {
        }

        /** 이 요청이 지금까지 쓴 바이트가 {@code total}이 되도록 예약을 늘린다. 합이 상한을 넘으면 늘리지 않고 거절한다. */
        public void ensure(long total) {
            if (closed || total <= reserved) {
                return;
            }
            long extra = total - reserved;
            if (inFlightBytes.addAndGet(extra) > maxBytes) {
                inFlightBytes.addAndGet(-extra);
                busyBytes.increment();
                throw new IngestBusyException("ingest in-flight bytes over limit (max " + maxBytes + ")");
            }
            reserved = total;
        }

        long reserved() {
            return reserved;
        }

        @Override
        public void close() {
            if (closed) {
                return;
            }
            closed = true;
            inFlightBytes.addAndGet(-reserved);
            reserved = 0;
            slots.release();
        }
    }
}
