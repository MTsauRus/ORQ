package ssafy.a508.logcollector.live;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static ssafy.a508.logcollector.live.LiveTestEvents.status;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

/** 허브의 원자성 · 순번 · 하트비트 · 느린 클라이언트 처리(§5-3 · §4-6). */
class LiveHubTest {

    static final long T0 = 1_900_000_000_000L;

    final ObjectMapper mapper = JsonMapper.builder().build();
    final LiveProperties props = new LiveProperties(true, "t", "b", Duration.ofMinutes(5), Duration.ofHours(1),
            Duration.ofHours(1), 32, 4, 256, Duration.ofSeconds(2), Duration.ofMinutes(5), 8, 128, Duration.ofMillis(500),
            2000, 64);
    final LiveHub hub = new LiveHub(new LiveState(new LiveNormalizer(mapper), props), props, mapper, Clock.systemUTC(), null);

    @AfterEach
    void tearDown() {
        hub.close();
    }

    /** 큐 상한이 있는 시험용 연결 */
    final class Sub implements LiveSubscriber {
        final List<LiveFrame> frames = new CopyOnWriteArrayList<>();
        final int capacity;
        volatile String closed;

        Sub(int capacity) {
            this.capacity = capacity;
        }

        @Override
        public boolean offer(LiveFrame frame) {
            if (frames.size() >= capacity) {
                return false;
            }
            frames.add(frame);
            return true;
        }

        @Override
        public void closeByServer(String reason) {
            closed = reason;
        }

        JsonNode last() {
            return mapper.readTree(frames.getLast().json());
        }
    }

    Sub subscribe(int capacity) throws InterruptedException {
        Sub s = new Sub(capacity);
        hub.subscribe(s);
        hub.drain();
        return s;
    }

    @Test
    @DisplayName("연결 직후 하트비트 하나를 보내고, 준비 전에는 Snapshot이 503 LIVE_WARMING_UP")
    void 연결_직후() throws Exception {
        Sub s = subscribe(10);
        assertThat(s.frames).hasSize(1);
        assertThat(s.frames.getFirst().event()).isEqualTo("heartbeat");
        assertThat(s.last().get("streamId").asString()).isEqualTo(hub.streamId());
        assertThat(s.last().get("streamSeq").asLong()).isZero();
        assertThatThrownBy(hub::snapshot).isInstanceOfSatisfying(LiveUnavailableException.class,
                e -> assertThat(e.code()).isEqualTo(LiveUnavailableException.WARMING_UP));
    }

    @Test
    @DisplayName("준비 전 묶음은 상태만 세우고 Delta를 내지 않는다; 준비 뒤 Delta는 streamSeq +1씩, Snapshot.streamSeq = 마지막 Delta")
    void 순번과_경계() throws Exception {
        hub.offer(List.of(status("OHT-0001", 1, T0, 1, 2, 10, 10)));
        hub.markReady();
        hub.flushNow();
        Sub s = subscribe(100);
        assertThat(hub.streamSeq()).isZero();
        assertThat(s.frames).hasSize(1);

        hub.offer(List.of(status("OHT-0001", 2, T0 + 1, 1, 2, 9, 10), status("OHT-0002", 1, T0 + 1, 5, 6, 9, 10)));
        hub.flushNow();
        hub.offer(List.of(status("OHT-0001", 3, T0 + 2, 1, 2, 8, 10)));
        hub.flushNow();
        hub.flushNow();
        assertThat(s.frames.stream().map(LiveFrame::event)).containsExactly("heartbeat", "delta", "delta");
        JsonNode d1 = mapper.readTree(s.frames.get(1).json());
        JsonNode d2 = mapper.readTree(s.frames.get(2).json());
        assertThat(d1.get("streamSeq").asLong()).isEqualTo(1);
        assertThat(d2.get("streamSeq").asLong()).isEqualTo(2);
        assertThat(d1.get("events")).hasSize(2);
        assertThat(d1.get("events").get(0).get("seq").asLong()).as("준비 전 이벤트도 seq를 쓴다").isEqualTo(2);
        assertThat(d1.get("events").get(1).get("seq").asLong()).isEqualTo(1);
        assertThat(d2.get("events").get(0).get("nextNode").asInt()).isEqualTo(2);

        Map<String, Object> snap = hub.snapshot();
        assertThat(snap).containsEntry("type", "snapshot").containsEntry("streamId", hub.streamId()).containsEntry("streamSeq", 2L);
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> vehicles = (List<Map<String, Object>>) snap.get("vehicles");
        assertThat(vehicles).hasSize(2);
        assertThat(vehicles.stream().map(v -> v.get("deviceId"))).containsExactlyInAnyOrder("OHT-0001", "OHT-0002");
        JsonNode json = mapper.readTree(mapper.writeValueAsString(snap));
        assertThat(json.get("vehicles").get(0).get("events").get(0).get("destNode").isNull()).as("null 필드를 명시").isTrue();
    }

    @Test
    @DisplayName("DSH-530 Snapshot 먼저: 첫 메시지가 Snapshot(GET /snapshot과 같은 내용), 다음 Delta는 그 streamSeq + 1 — 빈틈 · 겹침 없음")
    void Snapshot_먼저() throws Exception {
        hub.offer(List.of(status("OHT-0001", 1, T0, 1, 2, 10, 10)));
        hub.markReady();
        hub.offer(List.of(status("OHT-0001", 2, T0 + 1, 1, 2, 9, 10)));
        hub.flushNow();
        Sub s = new Sub(100);
        hub.subscribe(s, true);
        hub.offer(List.of(status("OHT-0002", 1, T0 + 2, 5, 6, 9, 10)));
        hub.flushNow();
        hub.drain();
        assertThat(s.closed).isNull();
        assertThat(s.frames.stream().map(LiveFrame::event)).containsExactly("snapshot", "delta");
        JsonNode snap = mapper.readTree(s.frames.get(0).json());
        JsonNode delta = mapper.readTree(s.frames.get(1).json());
        assertThat(snap.get("type").asString()).isEqualTo("snapshot");
        assertThat(snap.get("streamId").asString()).isEqualTo(hub.streamId());
        assertThat(snap.get("streamSeq").asLong()).isEqualTo(1);
        assertThat(snap.get("vehicles")).hasSize(1);
        assertThat(delta.get("streamSeq").asLong()).as("Snapshot 바로 다음 Delta").isEqualTo(snap.get("streamSeq").asLong() + 1);
        // 같은 순번 · 1초 안이면 같은 프레임(직렬화 한 번)
        Sub s2 = new Sub(100);
        Sub s3 = new Sub(100);
        hub.subscribe(s2, true);
        hub.subscribe(s3, true);
        hub.drain();
        assertThat(s2.frames.getFirst()).isSameAs(s3.frames.getFirst());
        assertThat(mapper.readTree(s2.frames.getFirst().json()).get("streamSeq").asLong()).isEqualTo(2);
        assertThat(mapper.readTree(s2.frames.getFirst().json()).get("vehicles")).hasSize(2);
    }

    @Test
    @DisplayName("DSH-530 Snapshot 먼저: 준비 전이면 등록하지 않고 닫는다, requireReady 는 503 오류")
    void Snapshot_먼저_준비_전() throws Exception {
        Sub s = new Sub(100);
        hub.subscribe(s, true);
        hub.drain();
        assertThat(s.closed).isEqualTo("not-ready:WARMING_UP");
        assertThat(s.frames).isEmpty();
        assertThat(hub.connections()).isZero();
        assertThatThrownBy(hub::requireReady).isInstanceOfSatisfying(LiveUnavailableException.class,
                e -> assertThat(e.code()).isEqualTo(LiveUnavailableException.WARMING_UP));
    }

    @Test
    @DisplayName("큐가 넘친 연결은 닫고(resync-required 없이) 다른 연결은 계속 받는다")
    void 느린_클라이언트() throws Exception {
        hub.markReady();
        Sub slow = subscribe(2);
        Sub ok = subscribe(100);
        for (int i = 0; i < 3; i++) {
            hub.offer(List.of(status("OHT-0001", 10 + i, T0 + i, 1, 2, 10, 10)));
            hub.flushNow();
        }
        assertThat(slow.closed).isEqualTo("client-buffer-overflow");
        assertThat(slow.frames.stream().map(LiveFrame::event)).doesNotContain("resync-required");
        assertThat(hub.connections()).isEqualTo(1);
        assertThat(ok.frames.stream().filter(f -> f.event().equals("delta"))).hasSize(3);
    }

    @Test
    @DisplayName("소비가 멈추면 Snapshot은 503 LIVE_UNAVAILABLE, 되살아나면 다시 200")
    void 소비_중단() throws Exception {
        hub.markReady();
        hub.drain();
        assertThat(hub.source()).isEqualTo(LiveHub.Source.READY);
        hub.sourceHealthy(false);
        assertThatThrownBy(hub::snapshot).isInstanceOfSatisfying(LiveUnavailableException.class,
                e -> assertThat(e.code()).isEqualTo(LiveUnavailableException.UNAVAILABLE));
        hub.sourceHealthy(true);
        assertThat(hub.snapshot()).containsEntry("streamSeq", 0L);
    }

    @Test
    @DisplayName("허브마다 streamId가 다르다(재시작 = 새 streamId)")
    void streamId() {
        LiveHub other = new LiveHub(new LiveState(new LiveNormalizer(mapper), props), props, mapper, Clock.systemUTC(), null);
        try {
            assertThat(other.streamId()).isNotEqualTo(hub.streamId()).startsWith("live-");
        } finally {
            other.close();
        }
    }

    @Test
    @DisplayName("종료하면 모든 연결을 server-shutdown으로 닫는다")
    void 종료() throws Exception {
        Sub s = subscribe(10);
        hub.close();
        assertThat(s.closed).isEqualTo("server-shutdown");
    }

    @Test
    @DisplayName("FIX-1111 폴링: 준비 전 503, since 뒤에 발행한 이벤트만 상태 없이 돌려주고 범위 밖이면 reset")
    void 폴링() throws Exception {
        assertThatThrownBy(() -> hub.poll(1)).isInstanceOf(LiveUnavailableException.class);
        hub.markReady();
        hub.flushNow(); // 발행 시작 시각을 정한다
        Thread.sleep(5);

        JsonNode first = mapper.readTree(hub.poll(0));
        assertThat(first.get("reset").asBoolean()).as("since 없음 → Snapshot부터").isTrue();
        assertThat(first.get("events")).isEmpty();
        long cursor = first.get("serverTime").asLong();
        Thread.sleep(5);

        hub.offer(List.of(status("OHT-0001", 1, T0, 1, 2, 10, 10), status("OHT-0002", 1, T0, 5, 6, 9, 10)));
        hub.flushNow();
        Thread.sleep(5);
        // 같은 상태(노드 1 → 2, 주행)가 이어지는 중간 송신은 빠지고, 멈춤(속도 0)으로 바뀐 첫 송신과 묶음의 마지막 송신은 남는다
        hub.offer(List.of(status("OHT-0001", 2, T0 + 1, 1, 2, 9, 10), status("OHT-0001", 3, T0 + 2, 1, 2, 0, 0),
                status("OHT-0001", 4, T0 + 3, 1, 2, 0, 0)));
        hub.flushNow();
        assertThat(mapper.readTree(hub.poll(cursor)).get("events")).as("1초 묶음이 닫히기 전에는 아직 없다").isEmpty();
        hub.flushPollNow();

        JsonNode all = mapper.readTree(hub.poll(cursor));
        assertThat(all.get("reset").asBoolean()).isFalse();
        assertThat(all.get("type").asString()).isEqualTo("poll");
        assertThat(all.get("streamId").asString()).isEqualTo(hub.streamId());
        JsonNode ev = all.get("events");
        assertThat(ev).as("주행 중간 송신(T0+1)만 빠짐").hasSize(4);
        assertThat(List.of(ev.get(0).get("eventTime").asLong(), ev.get(2).get("eventTime").asLong(), ev.get(3).get("eventTime").asLong()))
                .containsExactly(T0, T0 + 2, T0 + 3);
        assertThat(ev.get(1).get("deviceId").asString()).isEqualTo("OHT-0002");
        assertThat(ev.get(2).get("speedMmS").asDouble()).as("멈춤으로 바뀐 첫 송신").isZero();
        assertThat(ev.get(3).get("eventId").asString()).isNotBlank();

        long next = all.get("serverTime").asLong();
        Thread.sleep(5);
        JsonNode none = mapper.readTree(hub.poll(next));
        assertThat(none.get("events")).as("그 뒤 발행이 없으면 빈 배열").isEmpty();

        assertThat(mapper.readTree(hub.poll(next - LiveHub.POLL_WINDOW_MS - 1_000)).get("reset").asBoolean())
                .as("보관 범위보다 오래된 since").isTrue();
    }
}
