package ssafy.a508.logcollector.api;

import java.io.IOException;
import java.time.Clock;
import java.time.Instant;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import ssafy.a508.logcollector.role.ApiRole;
import ssafy.a508.logcollector.store.LogReader.StoredLog;
import ssafy.a508.logcollector.store.LogContentSearchReader;
import ssafy.a508.logcollector.store.StoreException;

/** 저장 결과를 2초마다 확인하는 개발용 live tail. 영속 이벤트 재생 API가 아니다. */
@RestController
@ApiRole
public class LogStreamController {
    private static final int WINDOW_SECONDS = 10;
    private static final int MAX_ROWS = 1000;
    private static final int MAX_CONNECTIONS = 4;
    private final LogContentSearchReader reader;
    private final Clock clock;
    private final ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
    private final Semaphore connections = new Semaphore(MAX_CONNECTIONS);
    private final Set<SseEmitter> emitters = ConcurrentHashMap.newKeySet();
    private final Counter rejected;

    public LogStreamController(LogContentSearchReader reader, Clock clock, MeterRegistry meters) {
        this.reader = reader;
        this.clock = clock;
        // QA-916: 연결 상한에 걸리는지 보이도록 연결 수 · 상한 · 거절 수를 내보낸다.
        this.rejected = Counter.builder("oht.sse.rejected")
                .description("live stream connections rejected by the limit").register(meters);
        Gauge.builder("oht.sse.connections", connections, s -> MAX_CONNECTIONS - s.availablePermits())
                .description("live stream connections open now").register(meters);
        Gauge.builder("oht.sse.connections.limit", connections, s -> MAX_CONNECTIONS)
                .description("configured max live stream connections").register(meters);
    }

    @GetMapping(path = "/api/v1/logs/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public ResponseEntity<SseEmitter> stream(@RequestParam(required = false) String deviceId,
                                             @RequestHeader(name = "Last-Event-ID", required = false) String lastEventId) {
        if (deviceId != null && deviceId.isBlank()) deviceId = null;
        if (deviceId != null && !LogQuery.DEVICE_ID.matcher(deviceId).matches()) {
            throw new BadQueryException("invalid deviceId");
        }
        if (lastEventId != null && !lastEventId.isBlank()) {
            throw new BadQueryException("durable SSE resume is not supported; query history and reconnect");
        }
        if (!connections.tryAcquire()) {
            rejected.increment();
            throw new StoreException("live stream connection limit reached");
        }
        SseEmitter emitter = new SseEmitter(1_800_000L);
        AtomicBoolean closed = new AtomicBoolean();
        emitter.onCompletion(() -> closed.set(true));
        emitter.onTimeout(() -> { closed.set(true); emitter.complete(); });
        emitter.onError(error -> closed.set(true));
        emitters.add(emitter);
        String device = deviceId;
        try {
            workers.submit(() -> run(emitter, closed, device));
        } catch (RuntimeException e) {
            emitters.remove(emitter);
            connections.release();
            throw new StoreException("live stream is shutting down");
        }
        return ResponseEntity.ok().contentType(MediaType.TEXT_EVENT_STREAM)
                .header("Cache-Control", "no-cache, no-transform").header("X-Accel-Buffering", "no").body(emitter);
    }

    private void run(SseEmitter emitter, AtomicBoolean closed, String device) {
        Set<Version> seen = Set.of();
        Instant checkedAt = clock.instant();
        try {
            emitter.send(SseEmitter.event().name("ready").reconnectTime(3000)
                    .data(Map.of("connectedAt", checkedAt, "replayFrom", checkedAt.minusSeconds(WINDOW_SECONDS),
                            "pollIntervalMillis", 2000, "durableResume", false)));
            while (!closed.get()) {
                Instant now = clock.instant();
                if (now.isAfter(checkedAt.plusSeconds(WINDOW_SECONDS))) {
                    resync(emitter, "polling_gap");
                    break;
                }
                var rows = reader.recent(device, now.minusSeconds(WINDOW_SECONDS), MAX_ROWS + 1);
                if (rows.size() > MAX_ROWS) {
                    resync(emitter, "too_many_recent_logs");
                    break;
                }
                // FINAL 없이 읽으므로 같은 줄의 사본(재전송)이 함께 올 수 있다. 같은 줄은 처음 본 것만 보낸다.
                Set<Version> current = new HashSet<>();
                for (StoredLog row : rows) {
                    if (closed.get()) break;
                    Version key = new Version(row.deviceId(), row.source(), row.offset());
                    if (current.add(key) && !seen.contains(key)) emitter.send(SseEmitter.event().name("log").data(row));
                }
                seen = current;
                checkedAt = now;
                // 데이터가 없어도 연결 끊김을 감지하고 프록시 idle timeout을 피한다.
                emitter.send(SseEmitter.event().comment("heartbeat"));
                Thread.sleep(2000);
            }
            if (!closed.get()) emitter.complete();
        } catch (IOException e) {
            // 연결 종료 처리는 Servlet/Spring의 async 오류 콜백에 맡긴다.
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            emitter.complete();
        } catch (RuntimeException e) {
            try {
                emitter.send(SseEmitter.event().name("stream_error")
                        .data(Map.of("error", "STORE_UNAVAILABLE", "action", "query_history_and_reconnect")));
                emitter.complete();
            } catch (IOException | RuntimeException ignored) {
                // 이미 종료된 연결에는 추가 쓰기를 하지 않는다.
            }
        } finally {
            closed.set(true);
            emitters.remove(emitter);
            connections.release();
        }
    }

    private static void resync(SseEmitter emitter, String reason) throws IOException {
        emitter.send(SseEmitter.event().name("resync_required")
                .data(Map.of("reason", reason, "action", "query_history_and_reconnect")));
    }

    @PreDestroy
    void stop() {
        emitters.forEach(SseEmitter::complete);
        workers.shutdownNow();
    }

    private record Version(String deviceId, String source, long offset) { }
}
