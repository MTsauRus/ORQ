package ssafy.a508.logcollector.live;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.micrometer.core.instrument.MeterRegistry;
import tools.jackson.databind.ObjectMapper;

import ssafy.a508.logcollector.pipeline.LogEvent;

/**
 * 실시간 위치 허브(§5-3 원자성). 상태 갱신 · {@code streamSeq} +1 · Delta 발행 · Snapshot 복사가 모두 <b>한 스레드</b>("live-hub")에서
 * 일어나므로 Snapshot은 항상 "어느 Delta 경계까지 반영한 상태"다. 연결 등록도 이 스레드에서 하여 등록 뒤 발행된 Delta가 빠짐없이
 * 그 연결의 큐에 들어간다.
 *
 * <ul>
 *   <li>Delta: {@code deltaInterval}마다 모인 이벤트가 있으면 streamSeq +1 → JSON 한 번 직렬화 → 모든 연결 큐에 같은 문자열.</li>
 *   <li>Heartbeat: {@code heartbeatInterval}마다 "큐에 넣은 마지막 Delta 번호"를 싣는다(허브 스레드가 순서대로 넣으므로 앞지르지 않는다).</li>
 *   <li>준비 전(재생 중)에는 상태만 세우고 Delta를 내보내지 않는다. Snapshot은 503 LIVE_WARMING_UP.</li>
 *   <li>큐가 넘친 연결은 닫는다(resync-required를 보내지 않는다 — §4-6, 프론트가 재연결 경로를 타게).</li>
 * </ul>
 */
public final class LiveHub implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(LiveHub.class);
    private static final DateTimeFormatter STREAM_TS = DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);

    public enum Source {
        /** 소비자가 꺼져 있음(oht.live.enabled=false) */
        DISABLED,
        /** 시작 · 재생(따라잡는) 중 */
        WARMING_UP,
        /** 실시간 */
        READY,
        /** 준비 뒤 Kafka 소비가 멈춤 — 상태 신뢰 불가 */
        DOWN
    }

    private final LiveState state;
    private final LiveProperties props;
    private final ObjectMapper mapper;
    private final Clock clock;
    private final String streamId;
    private final ScheduledExecutorService hub = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "live-hub");
        t.setDaemon(true);
        return t;
    });
    private final Semaphore handoff;
    private final Set<LiveSubscriber> subscribers = ConcurrentHashMap.newKeySet();
    private final AtomicLong streamSeq = new AtomicLong();
    private final AtomicLong overflowClosed = new AtomicLong();
    private volatile Source source;
    private volatile boolean closed;
    /** 허브 스레드만 만진다 */
    private List<LiveEvent> pending = new ArrayList<>();

    /**
     * FIX-1111 폴링: 최근 {@link #POLL_WINDOW_MS} 동안 발행한 Delta의 이벤트(직렬화한 JSON 배열 안쪽). 허브 스레드가 뒤에 붙이고
     * 오래된 것을 앞에서 뺀다. 요청 스레드는 읽기만 한다(항목은 바뀌지 않는다).
     */
    private final ConcurrentLinkedDeque<PollEntry> recent = new ConcurrentLinkedDeque<>();
    /** 이 인스턴스가 Delta를 발행하기 시작한 서버 시각(ms). 이보다 이른 since는 이 인스턴스가 이어 줄 수 없다(-1 = 아직) */
    private volatile long publishingSince = -1;

    /** 폴링이 이어 받을 수 있는 과거 범위(ms). 화면은 1초마다 0.5초 겹쳐 묻는다 */
    public static final long POLL_WINDOW_MS = 5_000;
    /** 폴링 묶음 간격(ms) — 이 간격마다 차량별로 줄여 한 번 직렬화한다 */
    public static final long POLL_BUCKET_MS = 1_000;
    /** 허브 스레드만 만진다: 아직 묶지 않은 폴링용 이벤트 · 이번 묶음 시작 시각(-1 = 발행 전) */
    private List<LiveEvent> pollPending = new ArrayList<>();
    private long pollBucketStart = -1;
    /** 허브 스레드만 만진다: 차량별 마지막 상태 송신의 상태 값(바뀐 첫 송신을 남기려고) */
    private final Map<String, String> pollStatusSig = new java.util.HashMap<>();

    private record PollEntry(long serverTime, String events) {
    }

    public LiveHub(LiveState state, LiveProperties props, ObjectMapper mapper, Clock clock, MeterRegistry meters) {
        this.state = state;
        this.props = props;
        this.mapper = mapper;
        this.clock = clock;
        this.handoff = new Semaphore(props.handoffBatches());
        this.source = props.enabled() ? Source.WARMING_UP : Source.DISABLED;
        byte[] rnd = new byte[4];
        ThreadLocalRandom.current().nextBytes(rnd);
        this.streamId = "live-" + HexFormat.of().formatHex(rnd) + "-" + STREAM_TS.format(clock.instant());
        long delta = props.deltaInterval().toMillis();
        long hb = props.heartbeatInterval().toMillis();
        hub.scheduleAtFixedRate(this::flushSafely, delta, delta, TimeUnit.MILLISECONDS);
        hub.scheduleAtFixedRate(this::heartbeatSafely, hb, hb, TimeUnit.MILLISECONDS);
        if (meters != null) {
            meters.gauge("oht.live.vehicles", state, LiveState::vehicleCount);
            meters.gauge("oht.live.connections", subscribers, Set::size);
            meters.gauge("oht.live.stream.seq", streamSeq, AtomicLong::get);
            meters.gauge("oht.live.received", state, s -> s.received);
            meters.gauge("oht.live.duplicates", state, s -> s.duplicates);
            meters.gauge("oht.live.invalid", state, s -> s.invalid);
            meters.gauge("oht.live.unsupported", state, s -> s.unsupported);
            meters.gauge("oht.live.suppressed.waits", state, s -> s.suppressedWaits);
            meters.gauge("oht.live.overflow.closed", overflowClosed, AtomicLong::get);
        }
        log.info("live hub started: streamId={} source={}", streamId, source);
    }

    public String streamId() {
        return streamId;
    }

    public long streamSeq() {
        return streamSeq.get();
    }

    public Source source() {
        return source;
    }

    public int connections() {
        return subscribers.size();
    }

    // ------------------------------------------------------------------ 소비자 → 허브

    /**
     * 로그 묶음을 허브에 넘긴다. 대기열({@code handoffBatches})이 차면 비워질 때까지 기다린다(소비자 쪽 backpressure).
     * 종료 중이면 버린다.
     */
    public void offer(List<LogEvent> batch) throws InterruptedException {
        if (batch.isEmpty() || closed) {
            return;
        }
        handoff.acquire();
        try {
            hub.execute(() -> {
                try {
                    apply(batch);
                } finally {
                    handoff.release();
                }
            });
        } catch (RejectedExecutionException e) {
            handoff.release();
        }
    }

    /** 재생을 따라잡았다. 앞서 넘긴 묶음이 모두 반영된 뒤 READY가 되도록 허브 스레드에서 바꾼다. */
    public void markReady() {
        run(() -> {
            if (source != Source.READY) {
                source = Source.READY;
                log.info("live hub ready: streamId={} vehicles={} received={} duplicates={} invalid={} suppressedWaits={}",
                        streamId, state.vehicleCount(), state.received, state.duplicates, state.invalid, state.suppressedWaits);
            }
        });
    }

    /** 준비 뒤 소비가 멈췄거나(DOWN) 다시 살아났다(READY). 준비 전이면 WARMING_UP 그대로. */
    public void sourceHealthy(boolean healthy) {
        Source s = source;
        if (s == Source.DISABLED) {
            return;
        }
        if (healthy && s == Source.DOWN) {
            source = Source.READY;
            log.info("live source recovered: streamId={}", streamId);
        } else if (!healthy && s == Source.READY) {
            source = Source.DOWN;
            log.warn("live source down: streamId={}", streamId);
        }
    }

    private void apply(List<LogEvent> batch) {
        long now = clock.millis();
        boolean publish = source == Source.READY || source == Source.DOWN;
        for (LogEvent l : batch) {
            LiveEvent e;
            try {
                e = state.apply(l, now);
            } catch (RuntimeException ex) {
                // 한 줄의 결함이 허브를 멈추지 않게. 내용은 남기지 않는다(원문 금지).
                log.warn("live apply failed for one record: {}", ex.getClass().getSimpleName());
                continue;
            }
            if (e != null && publish) {
                pending.add(e);
            }
        }
    }

    // ------------------------------------------------------------------ 발행

    private void flushSafely() {
        try {
            flush();
        } catch (RuntimeException e) {
            log.warn("live delta flush failed: {}", e.toString());
        }
    }

    private void flush() {
        long now = clock.millis();
        if (publishingSince < 0 && (source == Source.READY || source == Source.DOWN)) {
            publishingSince = now;
            pollBucketStart = now;
        }
        if (!pending.isEmpty()) {
            List<LiveEvent> events = pending;
            pending = new ArrayList<>(Math.min(events.size(), 4096));
            pollPending.addAll(events);
            long seq = streamSeq.incrementAndGet();
            Map<String, Object> m = new LinkedHashMap<>(5);
            m.put("type", "delta");
            m.put("streamId", streamId);
            m.put("streamSeq", seq);
            m.put("serverTime", now);
            List<Map<String, Object>> wire = new ArrayList<>(events.size());
            for (LiveEvent e : events) {
                wire.add(e.wire());
            }
            m.put("events", wire);
            broadcast(new LiveFrame("delta", mapper.writeValueAsString(m)));
        }
        closePollBucket(now);
    }

    /**
     * FIX-1111 폴링 묶음: {@link #POLL_BUCKET_MS}마다 모인 이벤트를 차량별로 줄여 한 번 직렬화해 보관한다(요청마다 하지 않는다).
     * 상태 송신(status)과 수신(heard)은 차량마다 그 묶음의 마지막 것만 남긴다 — 둘은 "지금 상태"를 덮어쓰는 주기 보고라 1초에 하나면
     * 화면 계산기가 레일을 따라 민다(5,000대 가짜 서버 기준 status가 이벤트의 82%). 통과 · 도착 · 명령 · 경로 · 대기는 모두 남긴다.
     */
    private void closePollBucket(long now) {
        trimRecent(now);
        if (pollBucketStart < 0 || now - pollBucketStart < POLL_BUCKET_MS) {
            return;
        }
        pollBucketStart = now;
        if (pollPending.isEmpty()) {
            return;
        }
        List<LiveEvent> events = pollPending;
        pollPending = new ArrayList<>(Math.min(events.size(), 16_384));
        Map<String, Integer> lastStatus = new java.util.HashMap<>();
        Map<String, Integer> lastHeard = new java.util.HashMap<>();
        for (int i = 0; i < events.size(); i++) {
            LiveEvent e = events.get(i);
            if ("status".equals(e.kind())) {
                lastStatus.put(e.deviceId(), i);
            } else if ("heard".equals(e.kind())) {
                lastHeard.put(e.deviceId(), i);
            }
        }
        List<Map<String, Object>> wire = new ArrayList<>(events.size());
        for (int i = 0; i < events.size(); i++) {
            LiveEvent e = events.get(i);
            String k = e.kind();
            if ("status".equals(k)) {
                // 화면은 3초 늦게 앞뒤 관측 사이를 보간한다 — 멈춤 · 출발 · 노드 바뀜(상태가 바뀐 첫 송신)은 남겨야 그 시각에 정확히
                // 멈추고 출발한다. 같은 상태가 이어지는 중간 송신만 뺀다(묶음의 마지막 것은 늘 남긴다)
                String sig = statusSignature(e);
                boolean changed = !sig.equals(pollStatusSig.put(e.deviceId(), sig));
                if (!changed && lastStatus.get(e.deviceId()) != i) {
                    continue;
                }
            }
            if ("heard".equals(k) && lastHeard.get(e.deviceId()) != i) {
                continue;
            }
            wire.add(e.wire());
        }
        String json = mapper.writeValueAsString(wire);
        recent.addLast(new PollEntry(now, json.substring(1, json.length() - 1)));
    }

    /** 상태 송신이 "바뀌었는지" 보는 값: 지금 노드 · 다음 노드 · 움직이는지 */
    private static String statusSignature(LiveEvent e) {
        if (e.body() instanceof LiveBody.Status s) {
            boolean moving = s.speedMmS() != null && s.speedMmS() > 0;
            return s.curNode() + "|" + s.nextNode() + "|" + moving;
        }
        return "";
    }

    private void trimRecent(long now) {
        PollEntry head;
        while ((head = recent.peekFirst()) != null && head.serverTime() < now - POLL_WINDOW_MS) {
            recent.pollFirst();
        }
    }

    /**
     * FIX-1111 폴링(SSE 대신). {@code since}(서버 시각 ms) 뒤에 발행한 이벤트를 상태 없이 돌려준다 — 연결 · streamId · 순번을 맞출
     * 필요가 없어 api 여러 대에 아무렇게나 보내도 된다(같은 줄은 eventId로 화면이 거른다). since가 이 인스턴스가 이어 줄 수 있는 범위
     * ({@link #POLL_WINDOW_MS} · 발행 시작) 밖이면 {@code reset: true} — 화면은 Snapshot부터 다시 받는다.
     * 응답 본문은 미리 직렬화한 배열 조각을 이어 붙이기만 한다(요청마다 객체를 만들지 않는다).
     *
     * @throws LiveUnavailableException 준비 전 · 소비 중단 · 꺼짐(Snapshot과 같다)
     */
    public String poll(long since) {
        switch (source) {
            case WARMING_UP -> throw new LiveUnavailableException(LiveUnavailableException.WARMING_UP,
                    "live state is being rebuilt from Kafka; retry shortly", 2);
            case DOWN -> throw new LiveUnavailableException(LiveUnavailableException.UNAVAILABLE,
                    "live Kafka consumption is stalled; state is not trustworthy", 5);
            case DISABLED -> throw new LiveUnavailableException(LiveUnavailableException.UNAVAILABLE,
                    "live position API is disabled on this instance (oht.live.enabled=false)", 0);
            case READY -> {
            }
        }
        long now = clock.millis();
        long from = publishingSince;
        boolean reset = since <= 0 || from < 0 || since < from || since < now - POLL_WINDOW_MS;
        StringBuilder sb = new StringBuilder(4096);
        sb.append("{\"type\":\"poll\",\"streamId\":").append(mapper.writeValueAsString(streamId))
                .append(",\"serverTime\":").append(now).append(",\"reset\":").append(reset).append(",\"events\":[");
        if (!reset) {
            boolean first = true;
            for (PollEntry e : recent) {
                if (e.serverTime() > since && e.serverTime() <= now) {
                    if (!first) {
                        sb.append(',');
                    }
                    sb.append(e.events());
                    first = false;
                }
            }
        }
        return sb.append("]}").toString();
    }

    private void heartbeatSafely() {
        try {
            if (!subscribers.isEmpty()) {
                broadcast(heartbeat());
            }
        } catch (RuntimeException e) {
            log.warn("live heartbeat failed: {}", e.toString());
        }
    }

    private LiveFrame heartbeat() {
        Map<String, Object> m = new LinkedHashMap<>(4);
        m.put("type", "heartbeat");
        m.put("streamId", streamId);
        m.put("streamSeq", streamSeq.get());
        m.put("serverTime", clock.millis());
        return new LiveFrame("heartbeat", mapper.writeValueAsString(m));
    }

    private void broadcast(LiveFrame frame) {
        for (LiveSubscriber s : subscribers) {
            if (!s.offer(frame)) {
                subscribers.remove(s);
                overflowClosed.incrementAndGet();
                s.closeByServer("client-buffer-overflow");
            }
        }
    }

    // ------------------------------------------------------------------ 연결 · Snapshot

    /**
     * 연결을 등록한다(허브 스레드에서). 등록 직후 하트비트 하나를 넣어 응답 헤더가 바로 나가게 한다 — 프론트는 스트림 헤더를 받은 뒤
     * Snapshot을 요청한다(§5-1).
     */
    public void subscribe(LiveSubscriber s) {
        subscribe(s, false);
    }

    /**
     * DSH-530 연결을 등록한다(허브 스레드에서). {@code withSnapshot}이면 하트비트 대신 <b>같은 허브 스레드 작업 안에서 만든 Snapshot</b>을
     * 첫 메시지(이벤트 이름 {@code snapshot})로 넣는다 — 등록과 Snapshot 복사 사이에 Delta가 끼지 않으므로 이 연결의 다음 Delta는
     * 반드시 Snapshot의 {@code streamSeq + 1}이다. 같은 연결 안이라 api 인스턴스가 여러 대여도 Snapshot과 스트림이 어긋나지 않는다
     * (따로 받은 Snapshot이 다른 인스턴스로 가면 재동기화가 반복된다).
     * 준비 전 · 소비 중단 · 꺼짐이면 등록하지 않고 닫는다(컨트롤러가 먼저 503으로 거르지만 그 사이 상태가 바뀔 수 있다).
     */
    public void subscribe(LiveSubscriber s, boolean withSnapshot) {
        run(() -> {
            if (closed) {
                s.closeByServer("server-shutdown");
                return;
            }
            LiveFrame first;
            if (withSnapshot) {
                if (source != Source.READY) {
                    s.closeByServer("not-ready:" + source);
                    return;
                }
                first = snapshotFrame();
            } else {
                first = heartbeat();
            }
            subscribers.add(s);
            if (!s.offer(first)) {
                subscribers.remove(s);
                s.closeByServer("client-buffer-overflow");
            }
        });
    }

    /** 같은 Snapshot 프레임을 다시 쓰는 최대 나이(ms). Delta가 나가면 나이와 상관없이 새로 만든다 */
    static final long SNAPSHOT_REUSE_MS = 1000;

    /** 허브 스레드만 만진다: 마지막으로 만든 Snapshot 프레임과 그때의 streamSeq · 시각 */
    private LiveFrame lastSnapshot;
    private long lastSnapshotSeq = -1;
    private long lastSnapshotAt;

    /**
     * DSH-530 스트림 첫 메시지용 Snapshot 프레임(허브 스레드에서만). 직렬화는 차량 5,000대에 수 MB라, 그 사이 Delta가 나가지 않았고
     * {@link #SNAPSHOT_REUSE_MS} 안에 만든 것이면 같은 프레임(같은 바이트)을 다시 쓴다 — 재시작 뒤 화면 여러 개가 한꺼번에 붙어도
     * 직렬화 · 메모리는 한 번. 내용은 {@link #snapshot()}과 같다(이벤트 이름이 snapshot).
     */
    private LiveFrame snapshotFrame() {
        long now = clock.millis();
        long seq = streamSeq.get();
        if (lastSnapshot != null && lastSnapshotSeq == seq && now - lastSnapshotAt < SNAPSHOT_REUSE_MS) {
            return lastSnapshot;
        }
        Map<String, Object> m = new LinkedHashMap<>(5);
        m.put("type", "snapshot");
        m.put("streamId", streamId);
        m.put("streamSeq", seq);
        m.put("serverTime", now);
        m.put("vehicles", state.snapshotVehicles(now));
        lastSnapshot = new LiveFrame("snapshot", mapper.writeValueAsString(m));
        lastSnapshotSeq = seq;
        lastSnapshotAt = now;
        return lastSnapshot;
    }

    /**
     * DSH-530 지금 Snapshot을 줄 수 있는지(스트림 · Snapshot 공통 503 판단). 준비 전 · 소비 중단 · 꺼짐이면 던진다.
     *
     * @throws LiveUnavailableException 준비 전 · 소비 중단 · 꺼짐
     */
    public void requireReady() {
        switch (source) {
            case WARMING_UP -> throw new LiveUnavailableException(LiveUnavailableException.WARMING_UP,
                    "live state is being rebuilt from Kafka; retry shortly", 2);
            case DOWN -> throw new LiveUnavailableException(LiveUnavailableException.UNAVAILABLE,
                    "live Kafka consumption is stalled; state is not trustworthy", 5);
            case DISABLED -> throw new LiveUnavailableException(LiveUnavailableException.UNAVAILABLE,
                    "live position API is disabled on this instance (oht.live.enabled=false)", 0);
            case READY -> {
            }
        }
    }

    public void unsubscribe(LiveSubscriber s) {
        subscribers.remove(s);
    }

    /**
     * 지금 상태의 Snapshot(계약 §3-2). 허브 스레드에서 복사하므로 {@code streamSeq}는 "마지막으로 발행한 Delta 번호"와 정확히 맞는다.
     * 직렬화는 호출한 스레드가 한다.
     *
     * @throws LiveUnavailableException 준비 전 · 소비 중단 · 꺼짐
     */
    public Map<String, Object> snapshot() {
        requireReady();
        Future<Map<String, Object>> f;
        try {
            f = hub.submit(() -> {
                long now = clock.millis();
                Map<String, Object> m = new LinkedHashMap<>(5);
                m.put("type", "snapshot");
                m.put("streamId", streamId);
                m.put("streamSeq", streamSeq.get());
                m.put("serverTime", now);
                m.put("vehicles", state.snapshotVehicles(now));
                return m;
            });
        } catch (RejectedExecutionException e) {
            throw new LiveUnavailableException(LiveUnavailableException.UNAVAILABLE, "live hub is shutting down", 0);
        }
        try {
            return f.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LiveUnavailableException(LiveUnavailableException.UNAVAILABLE, "interrupted while building snapshot", 0);
        } catch (ExecutionException e) {
            throw new LiveUnavailableException(LiveUnavailableException.UNAVAILABLE, "snapshot failed: "
                    + e.getCause().getClass().getSimpleName(), 2);
        }
    }

    /**
     * 차량마다 마지막 수신 · 발생 시각(DSH-505). Snapshot과 달리 준비 전에도 던지지 않고 출처 상태를 함께 돌려준다 —
     * 판정 보류는 받는 쪽이 정한다. 꺼져 있거나 종료 중이면 빈 목록.
     */
    public Receipts receipts() {
        return receipts(0);
    }

    /** @param rateWindowMs DSH-524 오류 비율 창(0 이면 세지 않음) */
    public Receipts receipts(long rateWindowMs) {
        Source s = source;
        if (s == Source.DISABLED || closed) {
            return new Receipts(s, clock.millis(), List.of());
        }
        try {
            return hub.submit(() -> {
                long now = clock.millis();
                return new Receipts(source, now, state.receipts(now, rateWindowMs));
            }).get();
        } catch (RejectedExecutionException e) {
            return new Receipts(s, clock.millis(), List.of());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LiveUnavailableException(LiveUnavailableException.UNAVAILABLE, "interrupted while reading receipts", 0);
        } catch (ExecutionException e) {
            throw new LiveUnavailableException(LiveUnavailableException.UNAVAILABLE, "receipts failed: "
                    + e.getCause().getClass().getSimpleName(), 2);
        }
    }

    /** 허브 출처 상태 · 복사한 서버 시각 · 차량별 수신 */
    public record Receipts(Source source, long serverTime, List<LiveState.Receipt> vehicles) {
    }

    private void run(Runnable task) {
        try {
            hub.execute(task);
        } catch (RejectedExecutionException e) {
            // 종료 중
        }
    }

    @Override
    public void close() {
        closed = true;
        for (LiveSubscriber s : subscribers) {
            subscribers.remove(s);
            s.closeByServer("server-shutdown");
        }
        hub.shutdownNow();
        try {
            hub.awaitTermination(2, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** 시험 · 진단용: 허브 스레드의 밀린 작업이 모두 끝날 때까지 기다린다. */
    public void drain() throws InterruptedException {
        try {
            hub.submit(() -> {
            }).get(10, TimeUnit.SECONDS);
        } catch (ExecutionException | java.util.concurrent.TimeoutException e) {
            throw new IllegalStateException(e);
        }
    }

    /** 시험용: Delta를 발행하고 폴링 묶음도 지금 닫는다({@link #POLL_BUCKET_MS}를 기다리지 않고). */
    public void flushPollNow() throws InterruptedException {
        try {
            hub.submit(() -> {
                if (pollBucketStart >= 0) {
                    pollBucketStart = clock.millis() - POLL_BUCKET_MS;
                }
                flush();
            }).get(10, TimeUnit.SECONDS);
        } catch (ExecutionException | java.util.concurrent.TimeoutException e) {
            throw new IllegalStateException(e);
        }
    }

    /** 시험용: Delta를 지금 발행한다(주기를 기다리지 않고). */
    public void flushNow() throws InterruptedException {
        try {
            hub.submit(this::flush).get(10, TimeUnit.SECONDS);
        } catch (ExecutionException | java.util.concurrent.TimeoutException e) {
            throw new IllegalStateException(e);
        }
    }

    static String describeInstant(Clock clock) {
        return Instant.now(clock).toString();
    }
}
