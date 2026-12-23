package ssafy.a508.logcollector.device;

import static org.assertj.core.api.Assertions.assertThat;
import static ssafy.a508.logcollector.device.DeviceStatusJudge.Status.ERROR;
import static ssafy.a508.logcollector.device.DeviceStatusJudge.Status.HOLD;
import static ssafy.a508.logcollector.device.DeviceStatusJudge.Status.RECEIVING;
import static ssafy.a508.logcollector.device.DeviceStatusJudge.Status.SILENT;
import static ssafy.a508.logcollector.device.DeviceStatusJudge.Status.UNKNOWN;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import ssafy.a508.logcollector.device.DeviceStatusJudge.Input;
import ssafy.a508.logcollector.device.DeviceStatusJudge.Report;
import ssafy.a508.logcollector.device.DeviceStatusJudge.Status;
import ssafy.a508.logcollector.live.LiveHub.Source;

/** DSH-505 판정 규칙(계획 §3-2): 무수신과 저장 지연을 서로 다른 출처로 가른다. */
class DeviceStatusJudgeTest {

    static final long NOW = 1_900_000_000_000L;
    static final DeviceProperties PROPS = new DeviceProperties(Duration.ofSeconds(10), Duration.ofSeconds(30),
            Duration.ofMinutes(15), Duration.ofMinutes(5), Duration.ofSeconds(2), Duration.ofMinutes(30), 2, Duration.ofSeconds(5), Duration.ofSeconds(30), 0.002, 100, Duration.ofMinutes(5));

    /** 실시간으로 ago ms 전에 받고, 저장 쪽은 storedAgo ms 전 수신분까지 들어간 장비 */
    static Input dev(String id, Long ago, Long storedAgo, long errors) {
        Long live = ago == null ? null : NOW - ago;
        Long store = storedAgo == null ? null : NOW - storedAgo;
        return new Input(id, live, live == null ? null : live - 300, store, store == null ? null : store + 500,
                store == null ? null : store - 300, errors);
    }

    static Status status(Report r, String id) {
        return r.devices().stream().filter(d -> d.deviceId().equals(id)).findFirst().orElseThrow().status();
    }

    @Test
    @DisplayName("실시간: 최근 수신은 수신 중, silent(10초)를 넘으면 무수신(경계 포함 안 함), 최근 오류는 이상, 수신 기록 없음 · 5분 넘게 조용하면 뺀다")
    void 기본_판정() {
        Report r = DeviceStatusJudge.judge(Source.READY, NOW, List.of(
                dev("A", 1_000L, 1_500L, 0),
                dev("B", 10_000L, 10_500L, 0),
                dev("C", 10_001L, 10_500L, 0),
                dev("D", 1_000L, 1_500L, 3),
                dev("E", 60_000L, 60_000L, 2),
                new Input("F", null, null, null, null, null, 1),
                dev("G", 300_000L, null, 0),
                dev("H", 300_001L, 300_001L, 1)), PROPS);

        assertThat(status(r, "A")).isEqualTo(RECEIVING);
        assertThat(status(r, "B")).as("정확히 10초는 아직 수신 중").isEqualTo(RECEIVING);
        assertThat(status(r, "C")).isEqualTo(SILENT);
        assertThat(status(r, "D")).isEqualTo(ERROR);
        assertThat(status(r, "E")).as("무수신이 오류보다 앞선다").isEqualTo(SILENT);
        assertThat(status(r, "G")).as("정확히 5분은 아직 무수신으로 남음").isEqualTo(SILENT);
        assertThat(r.judgement()).isEqualTo("ok");
        assertThat(r.receiptSource()).isEqualTo("live");
        assertThat(r.counts()).containsEntry(RECEIVING, 2).containsEntry(SILENT, 3).containsEntry(ERROR, 1)
                .containsEntry(UNKNOWN, 0).containsEntry(HOLD, 0);
        assertThat(r.devices()).extracting(d -> d.deviceId()).as("F(오류 줄만) · H(5분 넘게 조용)는 뺀다")
                .containsExactly("A", "B", "C", "D", "E", "G");
    }

    @Test
    @DisplayName("저장 지연: 저장 워커가 2분 밀려도 실시간으로 받는 장비는 수신 중 그대로, storeDelayed만 켜진다")
    void 저장_지연은_무수신이_아님() {
        Report r = DeviceStatusJudge.judge(Source.READY, NOW, List.of(
                dev("A", 500L, 120_000L, 0),
                dev("B", 800L, 121_000L, 0)), PROPS);

        assertThat(r.devices()).allMatch(d -> d.status() == RECEIVING);
        assertThat(r.storeDelayed()).isTrue();
        assertThat(r.storeLagMs()).isEqualTo(119_500L);
        assertThat(r.storeWatermark()).isEqualTo(Instant.ofEpochMilli(NOW - 120_000));
        assertThat(r.judgement()).isEqualTo("ok");
    }

    @Test
    @DisplayName("저장 창(5분)에 줄이 하나도 없는데 실시간으로 받고 있으면 저장 지연(얼마인지 모름 — null)")
    void 저장_창이_비어_있음() {
        Report r = DeviceStatusJudge.judge(Source.READY, NOW, List.of(dev("A", 500L, null, 0)), PROPS);
        assertThat(r.storeDelayed()).isTrue();
        assertThat(r.storeLagMs()).isNull();
        assertThat(status(r, "A")).isEqualTo(RECEIVING);
    }

    @Test
    @DisplayName("저장 지연 경계: 30초는 정상, 넘으면 지연")
    void 저장_지연_경계() {
        assertThat(DeviceStatusJudge.judge(Source.READY, NOW, List.of(dev("A", 0L, 30_000L, 0)), PROPS).storeDelayed())
                .isFalse();
        assertThat(DeviceStatusJudge.judge(Source.READY, NOW, List.of(dev("A", 0L, 30_001L, 0)), PROPS).storeDelayed())
                .isTrue();
    }

    @Test
    @DisplayName("실시간 재생 중 · 소비 중단이면 모든 장비 판정 보류(무수신으로 단정하지 않음)")
    void 실시간_보류() {
        for (Source s : List.of(Source.WARMING_UP, Source.DOWN)) {
            Report r = DeviceStatusJudge.judge(s, NOW, List.of(dev("A", 60_000L, 60_000L, 0), dev("B", 500L, 900L, 1)), PROPS);
            assertThat(r.judgement()).as(s.name()).isEqualTo("hold");
            assertThat(r.devices()).allMatch(d -> d.status() == HOLD);
            assertThat(r.counts()).containsEntry(HOLD, 2);
        }
    }

    @Test
    @DisplayName("실시간에 없는 장비(재생 창보다 오래 조용함)는 저장 쪽 수신 시각으로 판정한다")
    void 저장에만_있는_장비() {
        Report r = DeviceStatusJudge.judge(Source.READY, NOW, List.of(
                dev("A", 500L, 900L, 0),
                new Input("Z", null, null, NOW - 200_000, NOW - 199_000, NOW - 200_300, 0)), PROPS);
        assertThat(status(r, "Z")).isEqualTo(SILENT);
        assertThat(r.devices().get(1).lastReceivedAt()).isEqualTo(Instant.ofEpochMilli(NOW - 200_000));
    }

    @Test
    @DisplayName("실시간이 꺼진 배포: 기준 시각을 저장 워터마크로 — 저장이 20초 밀려도 무수신으로 오판하지 않는다")
    void 실시간_꺼짐_워터마크_기준() {
        Report r = DeviceStatusJudge.judge(Source.DISABLED, NOW, List.of(
                dev("A", null, 20_000L, 0),
                dev("B", null, 21_000L, 0),
                dev("C", null, 35_000L, 0)), PROPS);

        assertThat(r.receiptSource()).isEqualTo("store");
        assertThat(r.storeLagMs()).isEqualTo(20_000L);
        assertThat(r.storeDelayed()).isFalse();
        assertThat(status(r, "A")).isEqualTo(RECEIVING);
        assertThat(status(r, "B")).isEqualTo(RECEIVING);
        assertThat(status(r, "C")).as("워터마크보다 15초 뒤처짐").isEqualTo(SILENT);
    }

    @Test
    @DisplayName("실시간이 꺼진 배포에서 저장이 30초 넘게 밀리면 무수신과 구분할 수 없어 판정 보류")
    void 실시간_꺼짐_보류() {
        Report r = DeviceStatusJudge.judge(Source.DISABLED, NOW, List.of(dev("A", null, 40_000L, 0)), PROPS);
        assertThat(r.judgement()).isEqualTo("hold");
        assertThat(r.storeDelayed()).isTrue();
        assertThat(status(r, "A")).isEqualTo(HOLD);
    }

    @Test
    @DisplayName("실시간 소비가 밀림(READY인데 실시간 수신이 저장보다 60초 늦음): 저장 기준으로 낮춰 멀쩡한 장비를 무수신으로 만들지 않는다")
    void 실시간_소비_밀림은_저장_기준() {
        Report r = DeviceStatusJudge.judge(Source.READY, NOW, List.of(
                dev("A", 60_000L, 2_000L, 0),
                dev("B", 61_000L, 2_500L, 1),
                dev("C", 70_000L, 40_000L, 0)), PROPS);

        assertThat(r.liveFallback()).isTrue();
        assertThat(r.receiptSource()).isEqualTo("store");
        assertThat(r.judgement()).isEqualTo("ok");
        assertThat(r.storeLagMs()).isEqualTo(2_000L);
        assertThat(status(r, "A")).isEqualTo(RECEIVING);
        assertThat(status(r, "B")).isEqualTo(ERROR);
        assertThat(status(r, "C")).as("워터마크보다 38초 뒤처짐 — 실제 무수신").isEqualTo(SILENT);
    }

    @Test
    @DisplayName("위치 토픽 복사가 비어 있음(READY인데 실시간 수신 없음) + 저장 20초 지연: 무수신으로 오판하지 않는다")
    void 실시간_비어_있음_저장_지연() {
        Report r = DeviceStatusJudge.judge(Source.READY, NOW, List.of(
                dev("A", null, 20_000L, 0),
                dev("B", null, 21_000L, 0),
                dev("C", null, 35_000L, 0)), PROPS);

        assertThat(r.liveFallback()).isTrue();
        assertThat(r.receiptSource()).isEqualTo("store");
        assertThat(r.storeLagMs()).as("0이 아니라 실제 지연").isEqualTo(20_000L);
        assertThat(r.storeDelayed()).isFalse();
        assertThat(status(r, "A")).isEqualTo(RECEIVING);
        assertThat(status(r, "B")).isEqualTo(RECEIVING);
        assertThat(status(r, "C")).isEqualTo(SILENT);
    }

    @Test
    @DisplayName("위치 토픽 복사가 비어 있고 저장이 30초 넘게 밀리면 판정 보류")
    void 실시간_비어_있음_저장_크게_지연은_보류() {
        Report r = DeviceStatusJudge.judge(Source.READY, NOW, List.of(dev("A", null, 40_000L, 0)), PROPS);
        assertThat(r.liveFallback()).isTrue();
        assertThat(r.judgement()).isEqualTo("hold");
        assertThat(r.storeDelayed()).isTrue();
        assertThat(status(r, "A")).isEqualTo(HOLD);
    }

    @Test
    @DisplayName("실시간이 저장보다 정확히 silent(10초) 늦은 것까지는 실시간 기준 그대로")
    void 실시간_밀림_경계() {
        Report edge = DeviceStatusJudge.judge(Source.READY, NOW, List.of(dev("A", 12_000L, 2_000L, 0)), PROPS);
        assertThat(edge.liveFallback()).isFalse();
        assertThat(edge.receiptSource()).isEqualTo("live");
        Report over = DeviceStatusJudge.judge(Source.READY, NOW, List.of(dev("A", 12_001L, 2_000L, 0)), PROPS);
        assertThat(over.liveFallback()).isTrue();
    }

    @Test
    @DisplayName("모든 장비가 실제로 멈춤(실시간 · 저장 모두 1분 전에서 멈춤)은 저장 기준으로 낮추지 않고 무수신")
    void 전부_멈춤은_무수신() {
        Report r = DeviceStatusJudge.judge(Source.READY, NOW, List.of(
                dev("A", 60_000L, 61_000L, 0),
                dev("B", 60_500L, 62_000L, 0)), PROPS);
        assertThat(r.liveFallback()).isFalse();
        assertThat(r.devices()).allMatch(d -> d.status() == SILENT);
    }

    @Test
    @DisplayName("실시간 허브를 읽지 못하면 저장 기준으로 판정한다")
    void 실시간_읽기_실패는_저장_기준() {
        Report r = DeviceStatusJudge.judge(Source.DOWN, true, NOW, List.of(dev("A", null, 3_000L, 0)), PROPS);
        assertThat(r.liveFallback()).isTrue();
        assertThat(r.receiptSource()).isEqualTo("store");
        assertThat(r.judgement()).isEqualTo("ok");
        assertThat(status(r, "A")).isEqualTo(RECEIVING);
    }

    @Test
    @DisplayName("시각: 수신은 실시간 · 저장 중 늦은 쪽, 발생은 둘 중 늦은 쪽, 저장은 저장 쪽 값")
    void 시각_합치기() {
        Input in = new Input("A", NOW - 1_000, NOW - 1_300, NOW - 900, NOW - 400, NOW - 1_200, 0);
        DeviceStatusJudge.Device d = DeviceStatusJudge.judge(Source.READY, NOW, List.of(in), PROPS).devices().getFirst();
        assertThat(d.lastReceivedAt()).isEqualTo(Instant.ofEpochMilli(NOW - 900));
        assertThat(d.lastEventAt()).isEqualTo(Instant.ofEpochMilli(NOW - 1_200));
        assertThat(d.lastStoredAt()).isEqualTo(Instant.ofEpochMilli(NOW - 400));
    }

    @Test
    @DisplayName("장비가 없으면 건수 0, 판정 ok")
    void 빈_목록() {
        Report r = DeviceStatusJudge.judge(Source.READY, NOW, List.of(), PROPS);
        assertThat(r.devices()).isEmpty();
        assertThat(r.judgement()).isEqualTo("ok");
        assertThat(r.storeDelayed()).isFalse();
        assertThat(r.counts().values()).allMatch(n -> n == 0);
    }

    /** DSH-524: 실시간으로 1초 전에 받은 장비 + MAIN 상태 · 변경 시각 · 최근 알람 횟수 */
    static Input main(String id, String state, Long agoMs, int alarms) {
        return new Input(id, NOW - 1_000, NOW - 1_300, NOW - 1_500, NOW - 1_000, NOW - 1_800, 0, null, state,
                agoMs == null ? null : NOW - agoMs, alarms);
    }

    @Test
    @DisplayName("DSH-524 관제 상태: 이상(무수신 · 알람 정지 STOP) > 주의(30분 알람 2회+) > 대기(READY 5초+) > 정상, 보류 · 미확인은 세지 않음")
    void 관제_상태() {
        Report r = DeviceStatusJudge.judge(Source.READY, NOW, List.of(
                main("STOP", "STOP", 1_000L, 0),
                main("STOP2", "STOP", 1_000L, 3),
                dev("SILENT", 20_000L, 20_000L, 0),
                main("REPEAT", "DRIVING", 60_000L, 2),
                main("REPEAT_READY", "READY", 60_000L, 2),
                main("IDLE", "READY", 5_000L, 1),
                main("BRIEF_READY", "READY", 4_999L, 0),
                main("DRIVING", "DRIVING", 60_000L, 1),
                main("NO_MAIN", null, null, 0),
                dev("GONE", null, null, 0)), PROPS);
        java.util.Map<String, DeviceStatusJudge.Device> by = new java.util.HashMap<>();
        r.devices().forEach(d -> by.put(d.deviceId(), d));
        assertThat(by.get("STOP").health()).isEqualTo(DeviceStatusJudge.Health.ABNORMAL);
        assertThat(by.get("STOP").healthReason()).isEqualTo("alarm-stop");
        assertThat(by.get("STOP2").health()).as("알람 정지가 반복보다 먼저").isEqualTo(DeviceStatusJudge.Health.ABNORMAL);
        assertThat(by.get("SILENT").health()).isEqualTo(DeviceStatusJudge.Health.ABNORMAL);
        assertThat(by.get("SILENT").healthReason()).isEqualTo("silent");
        assertThat(by.get("REPEAT").health()).isEqualTo(DeviceStatusJudge.Health.CAUTION);
        assertThat(by.get("REPEAT_READY").health()).as("반복 알람이 대기보다 먼저").isEqualTo(DeviceStatusJudge.Health.CAUTION);
        assertThat(by.get("IDLE").health()).isEqualTo(DeviceStatusJudge.Health.IDLE);
        assertThat(by.get("IDLE").mainState()).isEqualTo("READY");
        assertThat(by.get("BRIEF_READY").health()).as("작업 사이 짧은 READY 는 정상").isEqualTo(DeviceStatusJudge.Health.NORMAL);
        assertThat(by.get("DRIVING").health()).isEqualTo(DeviceStatusJudge.Health.NORMAL);
        assertThat(by.get("NO_MAIN").health()).as("MAIN 상태를 모르면 정상").isEqualTo(DeviceStatusJudge.Health.NORMAL);
        assertThat(by).as("수신 기록 없는 장비는 빠진다").doesNotContainKey("GONE");
        assertThat(r.healthCounts()).containsEntry(DeviceStatusJudge.Health.ABNORMAL, 3)
                .containsEntry(DeviceStatusJudge.Health.CAUTION, 2).containsEntry(DeviceStatusJudge.Health.IDLE, 1)
                .containsEntry(DeviceStatusJudge.Health.NORMAL, 3);

        Report held = DeviceStatusJudge.judge(Source.WARMING_UP, NOW, List.of(main("STOP", "STOP", 1_000L, 0)), PROPS);
        assertThat(held.devices().getFirst().health()).as("판정 보류면 세지 않는다").isNull();
    }

    @Test
    @DisplayName("DSH-524 이상(오류 비율): 30초 안 ERROR 줄이 0.2% 이상이면 이상, 줄이 100 미만이면 보지 않음, 알람 정지 · 무수신이 이유로 먼저")
    void 오류_비율() {
        java.util.function.Function<Input, Input> base = in -> in;
        Input high = new Input("HIGH", NOW - 1_000, NOW - 1_300, NOW - 1_500, NOW - 1_000, NOW - 1_800, 0, null, "DRIVING",
                NOW - 60_000, 0, 1_200, 3);
        Input low = new Input("LOW", NOW - 1_000, NOW - 1_300, NOW - 1_500, NOW - 1_000, NOW - 1_800, 0, null, "DRIVING",
                NOW - 60_000, 0, 1_200, 2);
        Input few = new Input("FEW", NOW - 1_000, NOW - 1_300, NOW - 1_500, NOW - 1_000, NOW - 1_800, 0, null, "READY",
                NOW - 60_000, 0, 99, 50);
        Input stop = new Input("STOP", NOW - 1_000, NOW - 1_300, NOW - 1_500, NOW - 1_000, NOW - 1_800, 0, null, "STOP",
                NOW - 1_000, 0, 1_200, 30);
        Report r = DeviceStatusJudge.judge(Source.READY, NOW, List.of(base.apply(high), low, few, stop), PROPS);
        java.util.Map<String, DeviceStatusJudge.Device> by = new java.util.HashMap<>();
        r.devices().forEach(d -> by.put(d.deviceId(), d));
        assertThat(by.get("HIGH").health()).isEqualTo(DeviceStatusJudge.Health.ABNORMAL);
        assertThat(by.get("HIGH").healthReason()).isEqualTo("error-rate");
        assertThat(by.get("LOW").health()).as("1,200줄 중 2줄 = 0.17%").isEqualTo(DeviceStatusJudge.Health.NORMAL);
        assertThat(by.get("FEW").health()).as("99줄이면 비율을 보지 않음 — READY 1분 = 대기").isEqualTo(DeviceStatusJudge.Health.IDLE);
        assertThat(by.get("STOP").healthReason()).isEqualTo("alarm-stop");
    }

    @Test
    @DisplayName("DSH-524 대기에 구간 대기 포함: 구간 대기 중이면 대기(이유 section-wait), READY 5초+ 면 이유 ready, 이상 · 주의가 먼저")
    void 구간_대기() {
        java.util.function.BiFunction<String, String, Input> in = (id, state) -> new Input(id, NOW - 1_000, NOW - 1_300, NOW - 1_500,
                NOW - 1_000, NOW - 1_800, 0, null, state, NOW - 1_000, 0, 1_000, 0, true);
        Input stop = in.apply("STOP", "STOP");
        Input repeat = new Input("REPEAT", NOW - 1_000, NOW - 1_300, NOW - 1_500, NOW - 1_000, NOW - 1_800, 0, null, "DRIVING",
                NOW - 1_000, 2, 1_000, 0, true);
        Input driving = in.apply("DRIVING", "DRIVING");
        Input readyLong = new Input("READY", NOW - 1_000, NOW - 1_300, NOW - 1_500, NOW - 1_000, NOW - 1_800, 0, null, "READY",
                NOW - 60_000, 0, 1_000, 0, true);
        Report r = DeviceStatusJudge.judge(Source.READY, NOW, List.of(stop, repeat, driving, readyLong), PROPS);
        java.util.Map<String, DeviceStatusJudge.Device> by = new java.util.HashMap<>();
        r.devices().forEach(d -> by.put(d.deviceId(), d));
        assertThat(by.get("STOP").health()).isEqualTo(DeviceStatusJudge.Health.ABNORMAL);
        assertThat(by.get("REPEAT").health()).isEqualTo(DeviceStatusJudge.Health.CAUTION);
        assertThat(by.get("DRIVING").health()).isEqualTo(DeviceStatusJudge.Health.IDLE);
        assertThat(by.get("DRIVING").healthReason()).isEqualTo("section-wait");
        assertThat(by.get("READY").healthReason()).isEqualTo("ready");
    }

    @Test
    @DisplayName("DSH-524 구간 대기 표시: 구간 대기 중이고 이상이 아닌 장비만(주의여도 표시), 이상 · 판정 보류면 표시 안 함, 건수")
    void 구간_대기_표시() {
        java.util.function.BiFunction<String, String, Input> in = (id, state) -> new Input(id, NOW - 1_000, NOW - 1_300, NOW - 1_500,
                NOW - 1_000, NOW - 1_800, 0, null, state, NOW - 1_000, 0, 1_000, 0, true);
        Input caution = new Input("CAUTION", NOW - 1_000, NOW - 1_300, NOW - 1_500, NOW - 1_000, NOW - 1_800, 0, null, "DRIVING",
                NOW - 1_000, 2, 1_000, 0, true);
        Input notWaiting = new Input("NOWAIT", NOW - 1_000, NOW - 1_300, NOW - 1_500, NOW - 1_000, NOW - 1_800, 0, null, "DRIVING",
                NOW - 1_000, 0, 1_000, 0, false);
        Report r = DeviceStatusJudge.judge(Source.READY, NOW, List.of(in.apply("STOP", "STOP"), caution, in.apply("WAIT", "DRIVING"), notWaiting), PROPS);
        java.util.Map<String, DeviceStatusJudge.Device> by = new java.util.HashMap<>();
        r.devices().forEach(d -> by.put(d.deviceId(), d));
        assertThat(by.get("STOP").sectionWait()).as("이상이 먼저").isFalse();
        assertThat(by.get("CAUTION").sectionWait()).isTrue();
        assertThat(by.get("WAIT").sectionWait()).isTrue();
        assertThat(by.get("NOWAIT").sectionWait()).isFalse();
        assertThat(r.sectionWaitCount()).isEqualTo(2);
        Report held = DeviceStatusJudge.judge(Source.WARMING_UP, NOW, List.of(in.apply("WAIT", "DRIVING")), PROPS);
        assertThat(held.sectionWaitCount()).isZero();
    }
}
