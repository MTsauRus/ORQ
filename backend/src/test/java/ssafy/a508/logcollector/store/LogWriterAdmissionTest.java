package ssafy.a508.logcollector.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static ssafy.a508.logcollector.store.LogWriterTest.*;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import com.clickhouse.client.api.Client;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import tools.jackson.databind.json.JsonMapper;

class LogWriterAdmissionTest {
    private StoreProperties configured(Duration timeout) {
        return new StoreProperties(new StoreProperties.Clickhouse("http://x", "u", "p", "oht", "logs",
                timeout, Duration.ofSeconds(1), Duration.ofSeconds(1), null, 268435456, 2, 3, 1));
    }

    private Thread caller(LogWriter writer, AtomicReference<Throwable> error) {
        Thread thread = new Thread(() -> {
            try { writer.insertBatch(List.of(normalEvent(0))); }
            catch (Throwable e) { error.set(e); }
        });
        thread.start();
        return thread;
    }

    @Test
    void waitsForCapacityThenSucceedsWithoutRetry() throws Exception {
        Client client = mock(Client.class);
        CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();
        stubInsert(client, invocation -> {
            if (calls.incrementAndGet() == 1) { entered.countDown(); release.await(); }
            return ok();
        });
        SimpleMeterRegistry meters = new SimpleMeterRegistry();
        try (LogWriter writer = new LogWriter(client, JsonMapper.builder().build(), configured(Duration.ofSeconds(5)),
                1, meters, Thread::new)) {
            AtomicReference<Throwable> a = new AtomicReference<>(), b = new AtomicReference<>();
            Thread first = caller(writer, a);
            assertThat(entered.await(3, TimeUnit.SECONDS)).isTrue();
            Thread second = caller(writer, b);
            try {
                awaitTrue(() -> second.getState() == Thread.State.TIMED_WAITING, Duration.ofSeconds(2));
                assertThat(calls.get()).isEqualTo(1);
                assertThat(writer.outstandingAttempts()).isEqualTo(1);
            } finally { release.countDown(); }
            first.join(3000); second.join(3000);
            assertThat(a.get()).isNull(); assertThat(b.get()).isNull();
            assertThat(first.isAlive() || second.isAlive()).isFalse();
            assertThat(calls.get()).isEqualTo(2);
            assertThat(writer.availablePermits()).isEqualTo(1);
            assertThat(meters.get("oht.store.insert.admission.wait").timer().count()).isEqualTo(2);
        }
    }

    @Test
    void waitingTimeoutNeverStartsAnotherAttemptAndKeepsUnreleasedBound() throws Exception {
        Client client = mock(Client.class);
        CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();
        stubInsert(client, invocation -> {
            calls.incrementAndGet(); entered.countDown(); awaitIgnoringInterrupts(release); return ok();
        });
        try (LogWriter writer = new LogWriter(client, JsonMapper.builder().build(), configured(Duration.ofMillis(350)),
                1, new SimpleMeterRegistry(), Thread::new)) {
            AtomicReference<Throwable> a = new AtomicReference<>(), b = new AtomicReference<>();
            Thread first = caller(writer, a);
            assertThat(entered.await(3, TimeUnit.SECONDS)).isTrue();
            Thread second = caller(writer, b);
            try {
                first.join(3000); second.join(3000);
                assertThat(a.get()).isInstanceOf(StoreException.class);
                assertThat(b.get()).isInstanceOf(StoreException.class).hasMessageContaining("waiting for capacity");
                assertThat(calls.get()).isEqualTo(1);
                assertThat(writer.outstandingAttempts()).isEqualTo(1);
            } finally { release.countDown(); }
            awaitTrue(() -> writer.availablePermits() == 1, Duration.ofSeconds(3));
        }
    }

    @Test
    void interruptWhileWaitingPreservesFlagAndDoesNotStealPermit() throws Exception {
        Client client = mock(Client.class);
        CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        stubInsert(client, invocation -> { entered.countDown(); release.await(); return ok(); });
        try (LogWriter writer = new LogWriter(client, JsonMapper.builder().build(), configured(Duration.ofSeconds(5)),
                1, new SimpleMeterRegistry(), Thread::new)) {
            AtomicReference<Throwable> a = new AtomicReference<>(), b = new AtomicReference<>();
            Thread first = caller(writer, a);
            assertThat(entered.await(3, TimeUnit.SECONDS)).isTrue();
            Thread second = caller(writer, b);
            try {
                awaitTrue(() -> second.getState() == Thread.State.TIMED_WAITING, Duration.ofSeconds(2));
                second.interrupt(); second.join(2000);
                assertThat(b.get()).isInstanceOf(StoreException.class).hasMessageContaining("waiting for capacity");
                assertThat(second.isInterrupted()).isTrue();
                assertThat(writer.availablePermits()).isZero();
            } finally { release.countDown(); }
            first.join(3000);
            assertThat(a.get()).isNull();
            assertThat(writer.availablePermits()).isEqualTo(1);
        }
    }

    @Test
    void closeReleasesWaitingCallerWithoutStartingItsInsert() throws Exception {
        Client client = mock(Client.class);
        CountDownLatch entered = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();
        stubInsert(client, invocation -> {
            calls.incrementAndGet(); entered.countDown(); new CountDownLatch(1).await(); return ok();
        });
        try (LogWriter writer = new LogWriter(client, JsonMapper.builder().build(), configured(Duration.ofSeconds(20)),
                1, new SimpleMeterRegistry(), Thread::new)) {
            AtomicReference<Throwable> a = new AtomicReference<>(), b = new AtomicReference<>();
            Thread first = caller(writer, a);
            assertThat(entered.await(3, TimeUnit.SECONDS)).isTrue();
            Thread second = caller(writer, b);
            awaitTrue(() -> second.getState() == Thread.State.TIMED_WAITING, Duration.ofSeconds(2));
            writer.close(); first.join(2000); second.join(2000);
            assertThat(a.get()).isInstanceOf(StoreException.class);
            assertThat(b.get()).isInstanceOf(StoreException.class);
            assertThat(calls.get()).isEqualTo(1);
            assertThat(first.isAlive() || second.isAlive()).isFalse();
            assertThat(writer.availablePermits()).isEqualTo(1);
        }
    }
}
