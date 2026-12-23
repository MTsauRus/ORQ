package ssafy.a508.logcollector.api;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;

import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.CacheControl;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.ResponseBodyEmitter;

import ssafy.a508.logcollector.live.LiveFrame;
import ssafy.a508.logcollector.live.LiveHub;
import ssafy.a508.logcollector.live.LiveProperties;
import ssafy.a508.logcollector.live.LiveSubscriber;
import ssafy.a508.logcollector.live.LiveUnavailableException;
import ssafy.a508.logcollector.role.ApiRole;

/**
 * DSH-516 실시간 위치 API(계약 v0.2 §3 · §4). {@code GET /api/v1/live/snapshot}(처음 상태 JSON)과
 * {@code GET /api/v1/live/stream}(SSE: delta · heartbeat · resync-required). 상태 · 발행은 {@link LiveHub}.
 *
 * <p>스트림 연결마다 송신 큐 하나와 가상 스레드 하나. 허브는 큐에 넣기만 하고, 이 스레드가 응답에 쓴다. 큐가 넘치면 허브가
 * 연결을 닫는다(느린 클라이언트 — 프론트가 지수 대기 재연결 경로를 탄다). 하트비트는 이름 있는 이벤트로 보낸다(프론트 fetch 스트림은
 * SSE 주석 줄을 메시지로 넘기지 않는다). {@code id:}는 보내지 않는다 — 이어 받기는 Snapshot으로 한다.
 */
@RestController
@ApiRole
public class LiveController {

    private static final Logger log = LoggerFactory.getLogger(LiveController.class);
    private static final LiveFrame CLOSE = new LiveFrame("", "");

    private final LiveHub hub;
    private final int queueSize;
    private final Semaphore connections;
    private final Semaphore snapshots;
    private final ExecutorService writers = Executors.newVirtualThreadPerTaskExecutor();

    public LiveController(LiveHub hub, LiveProperties props) {
        this.hub = hub;
        this.queueSize = props.clientQueueSize();
        this.connections = new Semaphore(props.maxConnections());
        this.snapshots = new Semaphore(props.maxSnapshotConcurrent());
    }

    /** 처음 상태. 연결 · 재동기화 때만 부른다. 캐시하지 않는다(§3-6) — 요청 시점의 상태여야 Delta와 이어진다. */
    @GetMapping(path = "/api/v1/live/snapshot", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<Map<String, Object>> snapshot() {
        if (!snapshots.tryAcquire()) {
            throw new LiveUnavailableException(LiveUnavailableException.BUSY, "too many concurrent snapshot requests", 1);
        }
        try {
            Map<String, Object> body = hub.snapshot();
            return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(body);
        } finally {
            snapshots.release();
        }
    }

    /**
     * FIX-1111 폴링. {@code since}(직전 응답의 serverTime, ms) 뒤에 발행한 이벤트. 상태가 없어 api 여러 대에 나눠 보내도 된다.
     * 범위 밖이면 {@code reset: true} — 화면이 Snapshot부터 다시 받는다. DSH-530: 화면은 SSE를 기본으로 쓰고, SSE가 중간 장비
     * (프록시 버퍼링 등) 때문에 막힐 때만 이 폴링으로 넘어간다(1분마다 SSE 다시 시도).
     */
    @GetMapping(path = "/api/v1/live/poll", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<String> poll(@RequestParam(name = "since", defaultValue = "0") long since) {
        return ResponseEntity.ok().cacheControl(CacheControl.noStore()).contentType(MediaType.APPLICATION_JSON)
                .body(hub.poll(since));
    }

    /**
     * 스트림. {@code snapshot=true}(DSH-530)면 첫 메시지가 Snapshot이다(이벤트 이름 snapshot, 본문은 GET /snapshot과 같은 모양) —
     * 별도 Snapshot 요청이 없어 api 인스턴스가 여러 대(LB 라운드 로빈)여도 Snapshot과 스트림이 같은 인스턴스다.
     * 이때는 준비 전 · 소비 중단 · 꺼짐이면 스트림을 열지 않고 503(Snapshot과 같은 오류). 쿼리가 없으면 예전 그대로
     * (첫 메시지 하트비트, Snapshot은 따로) — 단 실시간이 꺼진 인스턴스(oht.live.enabled=false)는 스트림도 503이다
     * (예전에는 하트비트만 보내 프론트가 끊김을 모르고 Snapshot 503만 반복했다).
     */
    @GetMapping(path = "/api/v1/live/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public ResponseEntity<ResponseBodyEmitter> stream(@RequestParam(name = "snapshot", defaultValue = "false") boolean withSnapshot) {
        if (withSnapshot) {
            hub.requireReady();
        } else if (hub.source() == LiveHub.Source.DISABLED) {
            throw new LiveUnavailableException(LiveUnavailableException.UNAVAILABLE,
                    "live position API is disabled on this instance (oht.live.enabled=false)", 0);
        }
        if (!connections.tryAcquire()) {
            throw new LiveUnavailableException(LiveUnavailableException.BUSY, "live stream connection limit reached", 5);
        }
        // 0 = 컨테이너 시간 제한 없음. 끊김은 하트비트 전송 실패(IOException)로 안다.
        // SseEmitter 대신 ResponseBodyEmitter: 허브가 만든 SSE 바이트(LiveFrame.sse)를 연결마다 다시 인코딩하지 않고 그대로 쓴다.
        ResponseBodyEmitter emitter = new ResponseBodyEmitter(0L);
        Connection c = new Connection(emitter);
        emitter.onCompletion(c::finish);
        emitter.onTimeout(c::finish);
        emitter.onError(t -> c.finish());
        try {
            writers.submit(c::run);
        } catch (RuntimeException e) {
            c.finish();
            throw new LiveUnavailableException(LiveUnavailableException.UNAVAILABLE, "live stream is shutting down", 0);
        }
        hub.subscribe(c, withSnapshot);
        return ResponseEntity.ok().contentType(MediaType.TEXT_EVENT_STREAM)
                .header("Cache-Control", "no-cache, no-transform").header("X-Accel-Buffering", "no").body(emitter);
    }

    @PreDestroy
    void shutdown() {
        writers.shutdownNow();
    }

    /** 연결 하나: 허브가 큐에 넣고(offer), 가상 스레드가 응답에 쓴다(run). */
    private final class Connection implements LiveSubscriber {
        private final ResponseBodyEmitter emitter;
        private final BlockingQueue<LiveFrame> queue = new ArrayBlockingQueue<>(queueSize);
        private final AtomicBoolean finished = new AtomicBoolean();
        private volatile String closeReason;

        Connection(ResponseBodyEmitter emitter) {
            this.emitter = emitter;
        }

        @Override
        public boolean offer(LiveFrame frame) {
            return closeReason == null && queue.offer(frame);
        }

        @Override
        public void closeByServer(String reason) {
            closeReason = reason;
            queue.clear();
            queue.offer(CLOSE);
        }

        void run() {
            try {
                while (closeReason == null) {
                    LiveFrame f = queue.take();
                    if (f == CLOSE) {
                        break;
                    }
                    emitter.send(f.sse(), MediaType.APPLICATION_OCTET_STREAM);
                }
                if (closeReason != null) {
                    log.debug("live stream closed by server: {}", closeReason);
                }
                emitter.complete();
            } catch (IOException | IllegalStateException e) {
                // 클라이언트가 끊음(또는 이미 완료된 응답). Servlet 쪽 콜백이 finish를 부른다.
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                try {
                    emitter.complete();
                } catch (RuntimeException ignored) {
                    // 이미 닫힘
                }
            } finally {
                finish();
            }
        }

        void finish() {
            if (finished.compareAndSet(false, true)) {
                hub.unsubscribe(this);
                connections.release();
                if (closeReason == null) {
                    closeReason = "client-closed";
                }
                queue.offer(CLOSE);
            }
        }
    }
}
