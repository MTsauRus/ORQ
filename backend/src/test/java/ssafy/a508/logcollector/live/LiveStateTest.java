package ssafy.a508.logcollector.live;

import static org.assertj.core.api.Assertions.assertThat;
import static ssafy.a508.logcollector.live.LiveTestEvents.SRC_SIDEA;
import static ssafy.a508.logcollector.live.LiveTestEvents.arrival;
import static ssafy.a508.logcollector.live.LiveTestEvents.go;
import static ssafy.a508.logcollector.live.LiveTestEvents.log;
import static ssafy.a508.logcollector.live.LiveTestEvents.passOk;
import static ssafy.a508.logcollector.live.LiveTestEvents.passWait;
import static ssafy.a508.logcollector.live.LiveTestEvents.path;
import static ssafy.a508.logcollector.live.LiveTestEvents.status;
import static ssafy.a508.logcollector.live.LiveTestEvents.through;
import static ssafy.a508.logcollector.live.LiveTestEvents.unrelated;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import tools.jackson.databind.json.JsonMapper;

import ssafy.a508.logcollector.pipeline.LogEvent;

/** 차량별 순번 · 중복 제거 · heard 합치기 · Snapshot 구성 규칙(계획 §3-3). */
class LiveStateTest {

    static final String V = "OHT-0001";
    static final long T0 = 1_900_000_000_000L;

    final LiveProperties props = new LiveProperties(true, "t", "b", Duration.ofMinutes(5), Duration.ofMillis(200),
            Duration.ofSeconds(2), 32, 4, 256, Duration.ofSeconds(2), Duration.ofMinutes(5), 8, 128, Duration.ofMillis(500),
            2000, 64);
    final LiveState state = new LiveState(new LiveNormalizer(JsonMapper.builder().build()), props);

    long now = T0;

    LiveEvent apply(LogEvent e) {
        return state.apply(e, now);
    }

    @SuppressWarnings("unchecked")
    List<Map<String, Object>> snapshotEvents(String device) {
        for (Map<String, Object> v : state.snapshotVehicles(now)) {
            if (device.equals(v.get("deviceId"))) {
                return (List<Map<String, Object>>) v.get("events");
            }
        }
        return null;
    }

    List<String> kinds(String device) {
        return snapshotEvents(device).stream().map(e -> (String) e.get("kind")).toList();
    }

    @Test
    @DisplayName("보내는 이벤트 기준으로 차량별 seq가 1부터 빈틈없이 늘고, eventId는 device|source|offset")
    void 순번() {
        LiveEvent a = apply(status(V, 100, T0, 1, 2, 500, 1000));
        LiveEvent b = apply(through(V, 200, T0 + 100, 12, 1, 2));
        assertThat(a.seq()).isEqualTo(1);
        assertThat(b.seq()).isEqualTo(2);
        assertThat(a.eventId()).isEqualTo(V + "|" + SRC_SIDEA + "|100");
        assertThat(a.wire()).containsEntry("kind", "status").containsEntry("curNode", 1).containsEntry("nextNode", 2)
                .containsEntry("remainMm", 500L).containsEntry("speedMmS", 1000L).containsEntry("destNode", null)
                .containsEntry("source", "SIDEA").containsEntry("eventTime", T0);
    }

    @Test
    @DisplayName("같은 identity(장비 · 파일 · offset)가 다시 오면 보내지 않고 seq도 늘지 않는다 — 늦게 온 다른 offset은 받는다")
    void 중복_제거() {
        assertThat(apply(status(V, 100, T0, 1, 2, 500, 1000))).isNotNull();
        assertThat(apply(status(V, 200, T0 + 200, 1, 2, 300, 1000))).isNotNull();
        assertThat(apply(status(V, 100, T0, 1, 2, 500, 1000))).as("재전송").isNull();
        assertThat(apply(status(V, 150, T0 + 100, 1, 2, 400, 1000))).as("늦게 온 다른 줄").isNotNull();
        assertThat(apply(status(V, 150, T0 + 100, 1, 2, 400, 1000))).as("그것의 재전송").isNull();
        assertThat(state.duplicates).isEqualTo(2);
        assertThat(apply(status(V, 300, T0 + 300, 1, 2, 200, 1000)).seq()).isEqualTo(4);
    }

    @Test
    @DisplayName("다른 파일의 같은 offset은 다른 줄이다")
    void 파일별_offset() {
        assertThat(apply(status(V, 100, T0, 1, 2, 500, 1000))).isNotNull();
        assertThat(apply(go(V, 100, T0, 2, 3))).isNotNull();
        assertThat(state.duplicates).isZero();
    }

    @Test
    @DisplayName("위치와 무관한 로그는 차량당 heard 간격에 1건만 heard로 나가고, 수신 시각은 모두 반영된다")
    void heard_합치기() {
        LiveEvent h1 = apply(unrelated(V, 1, T0));
        assertThat(h1).isNotNull();
        assertThat(h1.kind()).isEqualTo("heard");
        now += 500;
        assertThat(apply(unrelated(V, 2, T0 + 500))).isNull();
        now += 1_600;
        LiveEvent h2 = apply(unrelated(V, 3, T0 + 2_100));
        assertThat(h2).isNotNull();
        assertThat(h2.seq()).isEqualTo(2);
        // 위치 이벤트를 보낸 직후의 무관 로그도 합쳐진다
        now += 100;
        assertThat(apply(status(V, 4, T0 + 2_200, 1, 2, 10, 10))).isNotNull();
        assertThat(apply(unrelated(V, 5, T0 + 2_300))).isNull();
        Map<String, Object> v = state.snapshotVehicles(now).getFirst();
        assertThat(v.get("lastEventTime")).isEqualTo(T0 + 2_300);
        assertThat(v.get("seq")).isEqualTo(3L);
    }

    @Test
    @DisplayName("D4: 필수 필드 결함 줄은 보내지 않고(seq도 쓰지 않음) 수신 시각만 반영한다")
    void 결함_줄() {
        assertThat(apply(log(V, SRC_SIDEA, 1, T0, "MOT", "REACHED", "{\"dest\":true}"))).isNull();
        assertThat(state.invalid).isEqualTo(1);
        LiveEvent next = apply(status(V, 2, T0 + 5, 1, 2, 10, 10));
        assertThat(next.seq()).isEqualTo(1);
        now += 10;
        apply(log(V, SRC_SIDEA, 3, T0 + 900, "MOT", "REACHED", "{}"));
        assertThat(state.snapshotVehicles(now).getFirst()).containsEntry("lastEventTime", T0 + 900);
    }

    @Test
    @DisplayName("Snapshot: 마지막 status · 그 뒤 위치 관측 · 열린 대기 · go · path, 발생 시각 순")
    void snapshot_구성() {
        apply(path(V, 1, T0, "1, 2, 3, 4"));
        apply(go(V, 2, T0 + 10, 2, 3));
        apply(status(V, 3, T0 + 20, 1, 2, 500, 1000));
        apply(through(V, 4, T0 + 30, 12, 1, 2));
        apply(passWait(V, 5, T0 + 40, 23, 3));
        assertThat(kinds(V)).containsExactly("path", "go", "status", "through", "pass-wait");

        // 새 status가 오면 그 앞의 위치 관측은 빠진다. 링크 2→3 위의 status는 노드 2를 떠난 것이라 go(2→3)도 지운다
        apply(status(V, 6, T0 + 50, 2, 3, 400, 1000));
        assertThat(kinds(V)).containsExactly("path", "pass-wait", "status");
        // 아직 노드 2에 닿지 않은 status(링크 1→2 위)는 go(2→…)를 남긴다
        apply(go(V, 7, T0 + 60, 2, 9));
        apply(status(V, 8, T0 + 70, 1, 2, 100, 1000));
        assertThat(kinds(V)).containsExactly("path", "pass-wait", "go", "status");
    }

    @Test
    @DisplayName("D1: 맵이 있으면 남은 거리가 링크 길이 안일 때만 링크 위로 보고 go를 지운다 — 길이 밖 · 맵에 없는 링크 · 남은 거리 없음은 남긴다")
    void D1_링크_길이() {
        LiveState mapped = new LiveState(new LiveNormalizer(JsonMapper.builder().build()), props,
                LinkLengths.of(Map.of(LinkLengths.key(5, 6), 1000)));
        java.util.function.Supplier<List<String>> kinds = () -> {
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> ev = (List<Map<String, Object>>) mapped.snapshotVehicles(now).getFirst().get("events");
            return ev.stream().map(e -> (String) e.get("kind")).toList();
        };
        mapped.apply(go(V, 1, T0, 5, 6), now);
        mapped.apply(status(V, 2, T0 + 1, 5, 6, 1500, 1000), now);
        assertThat(kinds.get()).as("남은 거리 1,500 > 링크 1,000 → 노드 5 위").contains("go");
        mapped.apply(log(V, SRC_SIDEA, 3, T0 + 2, "COM", "UNIT_REPORT", "{\"at_point\":5,\"ahead_point\":6,\"vel\":1000}"), now);
        assertThat(kinds.get()).as("남은 거리 없음 → 노드 5 위").contains("go");
        mapped.apply(go(V, 4, T0 + 3, 7, 8), now);
        mapped.apply(status(V, 5, T0 + 4, 7, 8, 100, 1000), now);
        assertThat(kinds.get()).as("맵에 없는 링크 7→8 → 노드 7 위, go(7→8) 유지").contains("go");
        mapped.apply(status(V, 6, T0 + 5, 5, 6, 900, 1000), now);
        List<String> after = kinds.get();
        assertThat(after.stream().filter("go"::equals).count()).as("go(5→6)만 지워짐").isEqualTo(1);
    }

    @Test
    @DisplayName("D3: 같은 노드 허가 뒤 그보다 이르거나 같은 시각의 대기는 보내지 않고, 늦은 대기는 보낸다. 노드를 지나면 기억을 지운다")
    void D3_허가_뒤_대기() {
        assertThat(apply(passWait(V, 1, T0 + 100, 13, 14))).isNotNull();
        assertThat(apply(passOk(V, 2, T0 + 200, 13, 14))).isNotNull();
        assertThat(apply(passWait(V, 3, T0 + 150, 13, 14))).as("허가보다 이른 옛 대기").isNull();
        assertThat(apply(passWait(V, 4, T0 + 200, 13, 14))).as("허가와 같은 시각").isNull();
        assertThat(state.suppressedWaits).isEqualTo(2);
        assertThat(kinds(V)).doesNotContain("pass-wait");
        LiveEvent later = apply(passWait(V, 5, T0 + 300, 13, 14));
        assertThat(later).as("허가보다 늦은 대기 = 다시 대기").isNotNull();
        assertThat(later.seq()).isEqualTo(3);
        assertThat(kinds(V)).contains("pass-wait");
        // 다른 노드의 대기는 영향 없음
        assertThat(apply(passWait(V, 6, T0 + 150, 20, 21))).isNotNull();
        // 노드 14를 지나면 허가 기억을 지운다 — 그 뒤 같은 노드의 대기는 (다음 바퀴) 새 대기
        apply(through(V, 7, T0 + 400, 13, 13, 14));
        assertThat(apply(passWait(V, 8, T0 + 150, 13, 14))).isNotNull();
    }

    @Test
    @DisplayName("대기 닫기: pass-ok(같은 노드) · 그 노드 도착 · 그 노드에서 나가는 through · 그 노드를 지난 status")
    void 대기_닫기() {
        apply(passWait(V, 1, T0, 23, 3));
        assertThat(kinds(V)).contains("pass-wait");
        apply(passOk(V, 2, T0 + 1, 23, 3));
        assertThat(kinds(V)).doesNotContain("pass-wait");

        apply(passWait(V, 3, T0 + 2, 23, 3));
        apply(passOk(V, 4, T0 + 3, 23, 9));
        assertThat(kinds(V)).as("다른 노드 허가는 무시").contains("pass-wait");
        apply(arrival(V, 5, T0 + 4, 3));
        assertThat(kinds(V)).doesNotContain("pass-wait");

        apply(passWait(V, 6, T0 + 5, 23, 3));
        apply(through(V, 7, T0 + 6, 34, 3, 4));
        assertThat(kinds(V)).as("대기 노드에서 나가는 링크 통과").doesNotContain("pass-wait");

        apply(passWait(V, 8, T0 + 7, 23, 3));
        apply(status(V, 9, T0 + 8, 3, 4, 100, 100));
        assertThat(kinds(V)).as("cur가 대기 노드").doesNotContain("pass-wait");

        apply(passWait(V, 10, T0 + 9, 23, 3));
        apply(status(V, 11, T0 + 10, 2, 3, 100, 100));
        assertThat(kinds(V)).as("아직 닿지 않음").contains("pass-wait");
    }

    @Test
    @DisplayName("go 지우기: 출발 노드에서 나갈 때만(through.from · status cur ≠ next). arrival · 같은 노드 정차로는 지우지 않는다")
    void go_지우기() {
        apply(go(V, 1, T0, 5, 6));
        apply(arrival(V, 2, T0 + 1, 5));
        assertThat(kinds(V)).as("도착으로는 안 지움").contains("go");
        apply(status(V, 3, T0 + 2, 5, 5, 0, 0));
        assertThat(kinds(V)).as("노드 정차 status로는 안 지움").contains("go");
        apply(status(V, 4, T0 + 3, 5, 6, 900, 1000));
        assertThat(kinds(V)).as("링크 위 status").doesNotContain("go");

        apply(go(V, 5, T0 + 4, 7, 8));
        apply(through(V, 6, T0 + 5, 78, 7, 8));
        assertThat(kinds(V)).doesNotContain("go");

        // 같은 출발 노드의 새 go는 교체, 최대 goKeep개(오래된 것부터 제거)
        for (int i = 0; i < 10; i++) {
            apply(go(V, 100 + i, T0 + 100 + i, 10 + i, 11 + i));
        }
        apply(go(V, 200, T0 + 200, 19, 99));
        List<Map<String, Object>> gos = snapshotEvents(V).stream().filter(e -> "go".equals(e.get("kind"))).toList();
        assertThat(gos).hasSize(8);
        assertThat(gos.getLast()).containsEntry("fromNode", 19).containsEntry("toNode", 99);
        assertThat(gos.getFirst()).containsEntry("fromNode", 12);
    }

    @Test
    @DisplayName("go · path는 유효 기간(5분)이 지나면 Snapshot에서 빠진다")
    void 유효_기간() {
        apply(go(V, 1, T0, 5, 6));
        apply(path(V, 2, T0, "5, 6, 7"));
        now = T0 + Duration.ofMinutes(5).toMillis();
        assertThat(kinds(V)).containsExactly("go", "path");
        now += 1;
        assertThat(kinds(V)).isEmpty();
    }

    @Test
    @DisplayName("같은 streamId 안에서는 차량을 빼지 않고 seq도 되돌리지 않는다")
    void 차량_유지() {
        apply(status(V, 1, T0, 1, 2, 10, 10));
        apply(status("OHT-0002", 1, T0, 1, 2, 10, 10));
        now = T0 + Duration.ofHours(3).toMillis();
        assertThat(state.snapshotVehicles(now)).hasSize(2);
        assertThat(apply(status(V, 2, now, 2, 3, 10, 10)).seq()).isEqualTo(2);
    }

    @Test
    @DisplayName("D4: pause(계약에 없는 종류)는 보내지 않고 수신 시각만 반영한다")
    void pause() {
        assertThat(apply(log(V, SRC_SIDEA, 1, T0, "MOT", "HALT", "{\"phase\":\"start\",\"reason\":\"lidar\"}"))).isNull();
        assertThat(state.unsupported).isEqualTo(1);
    }

    @Test
    @DisplayName("같은 원본 줄의 재전송은 위치와 무관한 줄이어도 다시 heard로 나가지 않는다")
    void 무관_줄_중복() {
        LiveState noMerge = new LiveState(new LiveNormalizer(JsonMapper.builder().build()), new LiveProperties(true, "t", "b",
                Duration.ofMinutes(5), Duration.ofMillis(200), Duration.ofSeconds(2), 32, 4, 256, Duration.ZERO,
                Duration.ofMinutes(5), 8, 128, Duration.ofMillis(500), 2000, 64));
        assertThat(noMerge.apply(unrelated(V, 1, T0), now)).isNotNull();
        assertThat(noMerge.apply(unrelated(V, 1, T0), now)).isNull();
        assertThat(noMerge.apply(unrelated(V, 2, T0 + 1), now).seq()).as("합치기 0이면 매 줄 heard").isEqualTo(2);
    }

    @Test
    @DisplayName("DSH-505 수신 기록: 봉투의 received_at 최댓값(중복 · 위치 무관 줄 포함), 발생 시각은 따로, 모르는 값은 null")
    void 수신_기록() {
        apply(received(status(V, 1, T0, 1, 2, 500, 1000), T0 + 2_500));
        apply(received(unrelated(V, 2, T0 + 100), T0 + 3_000));
        apply(received(unrelated(V, 2, T0 + 100), T0 + 9_000)); // 같은 줄 재전송 — 그래도 받은 것
        apply(received(unrelated(V, 3, T0 + 50), T0 + 4_000)); // 늦게 처리된 묶음은 앞당기지 않는다

        LiveState.Receipt r = state.receipts().getFirst();
        assertThat(r.deviceId()).isEqualTo(V);
        assertThat(r.lastReceivedAt()).isEqualTo(T0 + 9_000);
        assertThat(r.lastEventAt()).isEqualTo(T0 + 100);
    }

    /** 같은 줄을 받은 시각만 바꿔서 */
    static LogEvent received(LogEvent e, long receivedAtMs) {
        return new LogEvent(e.schemaVersion(), e.deviceId(), e.source(), e.offset(), e.logFamily(), e.logType(),
                e.collectedAt(), Instant.ofEpochMilli(receivedAtMs), e.eventTime(), e.eventTimeSource(), e.level(),
                e.eventGroup(), e.eventName(), e.dataJson(), e.parseStatus(), e.parseError(), e.raw());
    }

    @Test
    @DisplayName("DSH-524 상태 신호: 마지막 MAIN 상태 · 그 시각과 알람 발생 시각을 남기고, 화면에는 보내지 않는다(heard 로 합침)")
    void 상태_신호_기록() {
        apply(status(V, 1, T0, 1, 2, 500, 1000));
        LiveEvent a = apply(LiveTestEvents.log(V, LiveTestEvents.SRC_SIDEA, 2, T0 + 1_000, "SEQ", "PHASE_SHIFT",
                "{\"mth\":\"MainTask\",\"from\":\"DRIVING\",\"to\":\"READY\"}"));
        apply(LiveTestEvents.log(V, LiveTestEvents.SRC_SIDEA, 3, T0 + 2_000, "ALM", "ALARM", "{\"code\":\"9007\",\"state\":\"set\"}"));
        apply(LiveTestEvents.log(V, LiveTestEvents.SRC_SIDEA, 4, T0 + 2_000, "SEQ", "PHASE_SHIFT",
                "{\"mth\":\"MainTask\",\"from\":\"READY\",\"to\":\"STOP\"}"));
        // 하위 시퀀스 변경은 MAIN 상태를 바꾸지 않는다
        apply(LiveTestEvents.log(V, LiveTestEvents.SRC_SIDEA, 5, T0 + 3_000, "SEQ", "PHASE_SHIFT",
                "{\"mth\":\"SideTask\",\"to\":\"SIDE_INIT\"}"));
        // 늦게 온 옛 MAIN 변경은 더 늦은 상태를 덮지 않는다
        apply(LiveTestEvents.log(V, LiveTestEvents.SRC_SIDEA, 6, T0 + 500, "SEQ", "PHASE_SHIFT",
                "{\"mth\":\"MainTask\",\"to\":\"DRIVING\"}"));
        // 같은 줄 재전송은 알람을 두 번 세지 않는다
        apply(LiveTestEvents.log(V, LiveTestEvents.SRC_SIDEA, 3, T0 + 2_000, "ALM", "ALARM", "{\"code\":\"9007\",\"state\":\"set\"}"));

        LiveState.Receipt r = state.receipts().getFirst();
        assertThat(r.mainState()).isEqualTo("STOP");
        assertThat(r.mainStateAt()).isEqualTo(T0 + 2_000);
        assertThat(r.alarmsRaised()).containsExactly(T0 + 2_000);
        assertThat(a == null || "heard".equals(a.body().kind())).as("화면 계약 밖 종류를 보내지 않는다").isTrue();
        assertThat(state.unsupported).isZero();
    }

    @Test
    @DisplayName("DSH-524 오류 비율: 줄마다 하나(ERROR · FATAL 은 오류), 수신 요약은 실어 온 줄 수로, 같은 줄 재전송 · 창 밖은 빼고 수신 시각 1초 칸으로 센다")
    void 오류_비율_건수() {
        java.util.function.BiFunction<LogEvent, String, LogEvent> lv = (e, level) -> new LogEvent(e.schemaVersion(), e.deviceId(),
                e.source(), e.offset(), e.logFamily(), e.logType(), e.collectedAt(), e.receivedAt(), e.eventTime(), e.eventTimeSource(),
                level, e.eventGroup(), e.eventName(), e.dataJson(), e.parseStatus(), e.parseError(), e.raw());
        LogEvent pos = status(V, 1, T0, 1, 2, 500, 1000);
        apply(lv.apply(pos, "ERROR"));
        apply(lv.apply(pos, "ERROR")); // 재전송
        apply(log(V, SRC_SIDEA, 2, T0, "HTH", "VITALS", "{\"heard_lines\":40,\"heard_errors\":2}"));
        apply(lv.apply(log(V, SRC_SIDEA, 3, T0, "ALM", "ALARM", "{\"code\":\"9007\",\"state\":\"set\"}"), "FATAL"));

        long recv = pos.receivedAt().toEpochMilli();
        LiveState.Receipt r = state.receipts(recv, 30_000).getFirst();
        assertThat(r.recentLines()).isEqualTo(42);
        assertThat(r.recentErrorLines()).isEqualTo(4);
        assertThat(state.receipts(recv + 31_000, 30_000).getFirst().recentLines()).as("30초 지나면 창 밖").isZero();
        assertThat(state.receipts().getFirst().recentLines()).as("창 없이 부르면 세지 않음").isZero();
    }

    @Test
    @DisplayName("DSH-524 구간 대기: 통과 대기가 열리면 수신 기록에 구간 대기, 같은 노드 통과 허락이 오면 닫힘")
    void 구간_대기_기록() {
        apply(status(V, 1, T0, 1, 2, 500, 0));
        apply(passWait(V, 2, T0 + 1_000, 12, 2));
        assertThat(state.receipts().getFirst().sectionWait()).isTrue();
        apply(passOk(V, 3, T0 + 2_000, 12, 2));
        assertThat(state.receipts().getFirst().sectionWait()).isFalse();
    }

    @Test
    @DisplayName("DSH-527 알람 기록: 코드별 발생 · 해제 짝, 이미 열린 코드의 재발생은 새로 열지 않음, 발생보다 이른 해제 · 열린 적 없는 코드 해제는 무시")
    void 알람_기록() {
        apply(status(V, 1, T0, 1, 2, 500, 1000));
        apply(LiveTestEvents.log(V, LiveTestEvents.SRC_SIDEA, 2, T0 + 1_000, "ALM", "ALARM", "{\"code\":9007,\"state\":\"set\"}"));
        apply(LiveTestEvents.log(V, LiveTestEvents.SRC_SIDEA, 3, T0 + 2_000, "ALM", "ALARM", "{\"code\":9004,\"state\":\"set\"}"));
        apply(LiveTestEvents.log(V, LiveTestEvents.SRC_SIDEA, 4, T0 + 500, "ALM", "ALARM", "{\"code\":9004,\"state\":\"clear\"}"));
        apply(LiveTestEvents.log(V, LiveTestEvents.SRC_SIDEA, 5, T0 + 3_000, "ALM", "ALARM", "{\"code\":9007,\"state\":\"clear\",\"lasted_ms\":2000}"));
        apply(LiveTestEvents.log(V, LiveTestEvents.SRC_SIDEA, 6, T0 + 4_000, "ALM", "ALARM", "{\"code\":9004,\"state\":\"set\"}"));
        apply(LiveTestEvents.log(V, LiveTestEvents.SRC_SIDEA, 7, T0 + 4_500, "ALM", "ALARM", "{\"code\":9001,\"state\":\"clear\"}"));
        apply(LiveTestEvents.log(V, LiveTestEvents.SRC_SIDEA, 8, T0 + 5_000, "ALM", "ALARM", "{\"code\":9007,\"state\":\"set\"}"));

        assertThat(state.receipts().getFirst().alarms()).containsExactly(
                new LiveAlarm("9007", T0 + 1_000, T0 + 3_000),
                new LiveAlarm("9004", T0 + 4_000, null),
                new LiveAlarm("9007", T0 + 5_000, null));
    }

    @Test
    @DisplayName("DSH-527 알람 기록은 차량당 32건까지 — 넘치면 해제된 것부터 버리고 열린 알람은 남긴다")
    void 알람_기록_상한() {
        apply(status(V, 1, T0, 1, 2, 500, 1000));
        apply(LiveTestEvents.log(V, LiveTestEvents.SRC_SIDEA, 2, T0, "ALM", "ALARM", "{\"code\":9001,\"state\":\"set\"}"));
        long off = 3;
        for (int i = 0; i < 40; i++) {
            long t = T0 + 1_000L * (i + 1);
            apply(LiveTestEvents.log(V, LiveTestEvents.SRC_SIDEA, off++, t, "ALM", "ALARM", "{\"code\":9007,\"state\":\"set\"}"));
            apply(LiveTestEvents.log(V, LiveTestEvents.SRC_SIDEA, off++, t + 500, "ALM", "ALARM", "{\"code\":9007,\"state\":\"clear\"}"));
        }
        java.util.List<LiveAlarm> alarms = state.receipts().getFirst().alarms();
        assertThat(alarms).hasSize(32);
        assertThat(alarms.getFirst()).isEqualTo(new LiveAlarm("9001", T0, null));
        assertThat(alarms.getLast()).isEqualTo(new LiveAlarm("9007", T0 + 40_000, T0 + 40_500));
    }
}
