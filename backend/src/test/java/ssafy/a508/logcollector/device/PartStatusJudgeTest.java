package ssafy.a508.logcollector.device;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import ssafy.a508.logcollector.device.DeviceStatusJudge.Device;
import ssafy.a508.logcollector.device.DeviceStatusJudge.Report;
import ssafy.a508.logcollector.device.DeviceStatusJudge.Status;
import ssafy.a508.logcollector.device.PartStatusJudge.Part;
import ssafy.a508.logcollector.device.PartStatusJudge.PartState;
import ssafy.a508.logcollector.device.PartStatusJudge.Result;
import ssafy.a508.logcollector.live.LiveAlarm;
import ssafy.a508.logcollector.live.LiveState.Receipt;

/** DSH-527 부품 상태: 알람 코드 → 부품, 해제 전 = 이상, 창 안 해제 = 주의, 기기 단위로 모르면 모두 확인 불가 */
class PartStatusJudgeTest {

    static final long NOW = 1_900_000_000_000L;
    static final Duration WINDOW = Duration.ofMinutes(30);
    static final String ID = "TEST-0001";

    static Report report(String judgement, String source, Device... devices) {
        Map<Status, Integer> counts = new EnumMap<>(Status.class);
        return new Report(Instant.ofEpochMilli(NOW), source, false, judgement, false, null, null, counts, List.of(devices), Map.of());
    }

    static Device device(Status status) {
        return new Device(ID, status, Instant.ofEpochMilli(NOW - 800), Instant.ofEpochMilli(NOW - 1_000), null, 0, "INFO");
    }

    static Receipt receipt(LiveAlarm... alarms) {
        return new Receipt(ID, NOW - 800, NOW - 1_000, "DRIVING", NOW - 60_000, List.of(), 0, 0, false, List.of(alarms));
    }

    static Part part(Result r, String id) {
        return r.parts().stream().filter(p -> p.id().equals(id)).findFirst().orElseThrow();
    }

    @Test
    @DisplayName("부품 6개를 늘 같은 순서로, 열린 알람 = 이상, 창 안 해제 = 주의, 창 밖 해제 · 알람 없음 = 정상(근거 시각 포함)")
    void 알람_기준_판정() {
        Result r = PartStatusJudge.judge(ID, report("ok", "live", device(Status.RECEIVING)), receipt(
                new LiveAlarm("9007", NOW - 5_000, null),
                new LiveAlarm("9004", NOW - 600_000, NOW - 540_000),
                new LiveAlarm("9003", NOW - 3_600_000, NOW - 3_500_000)), NOW, WINDOW);

        assertThat(r.reason()).isNull();
        assertThat(r.parts()).extracting(Part::id).containsExactly("drive", "hoist", "gripper", "sensor", "comm", "control");
        Part gripper = part(r, "gripper");
        assertThat(gripper.state()).isEqualTo(PartState.ERROR);
        assertThat(gripper.reason()).isEqualTo("alarm-active");
        assertThat(gripper.updatedAt()).isEqualTo(Instant.ofEpochMilli(NOW - 5_000));
        assertThat(gripper.active()).singleElement().satisfies(a -> {
            assertThat(a.code()).isEqualTo("9007");
            assertThat(a.name()).isEqualTo("SAMPLE_CLAW_TIMEOUT");
            assertThat(a.clearedAt()).isNull();
        });
        Part hoist = part(r, "hoist");
        assertThat(hoist.state()).isEqualTo(PartState.WARN);
        assertThat(hoist.reason()).isEqualTo("recent-alarm");
        assertThat(hoist.updatedAt()).isEqualTo(Instant.ofEpochMilli(NOW - 540_000));
        assertThat(hoist.last().code()).isEqualTo("9004");
        Part drive = part(r, "drive");
        assertThat(drive.state()).as("30분보다 오래 전에 해제").isEqualTo(PartState.OK);
        assertThat(drive.last().code()).isEqualTo("9003");
        Part sensor = part(r, "sensor");
        assertThat(sensor.state()).isEqualTo(PartState.OK);
        assertThat(sensor.reason()).isEqualTo("no-alarm");
        assertThat(sensor.updatedAt()).isEqualTo(Instant.ofEpochMilli(NOW - 800));
        assertThat(sensor.last()).isNull();
    }

    @Test
    @DisplayName("같은 부품에 열린 알람이 있으면 다른 해제 알람보다 이상이 먼저, 대응표에 없는 코드는 부품에 잇지 않고 otherAlarms")
    void 같은_부품_여러_알람과_모르는_코드() {
        Result r = PartStatusJudge.judge(ID, report("ok", "live", device(Status.RECEIVING)), receipt(
                new LiveAlarm("9005", NOW - 20_000, NOW - 10_000),
                new LiveAlarm("9006", NOW - 30_000, null),
                new LiveAlarm("9999", NOW - 1_000, null),
                new LiveAlarm("8888", NOW - 2_000, NOW - 1_500)), NOW, WINDOW);
        Part comm = part(r, "comm");
        assertThat(comm.state()).isEqualTo(PartState.ERROR);
        assertThat(comm.active()).extracting(PartStatusJudge.Alarm::code).containsExactly("9006");
        assertThat(comm.last().code()).as("가장 최근에 바뀐 알람").isEqualTo("9005");
        assertThat(r.otherAlarms()).extracting(PartStatusJudge.Alarm::code).containsExactly("9999");
        assertThat(r.otherAlarms().getFirst().name()).isNull();
        assertThat(r.parts()).filteredOn(p -> !p.id().equals("comm")).allMatch(p -> p.state() == PartState.OK);
    }

    @Test
    @DisplayName("기기 단위로 모르면 부품 모두 확인 불가: 판정 보류 · 목록에 없음 · 무수신 · 실시간 기록 없음 · 저장 기준 판정")
    void 확인_불가() {
        Receipt withAlarm = receipt(new LiveAlarm("9007", NOW - 5_000, null));
        assertThat(PartStatusJudge.judge(ID, report("hold", "live", device(Status.HOLD)), withAlarm, NOW, WINDOW).reason()).isEqualTo("hold");
        assertThat(PartStatusJudge.judge(ID, report("ok", "live"), withAlarm, NOW, WINDOW).reason()).isEqualTo("inactive");
        assertThat(PartStatusJudge.judge(ID, report("ok", "live", device(Status.SILENT)), withAlarm, NOW, WINDOW).reason()).isEqualTo("silent");
        assertThat(PartStatusJudge.judge(ID, report("ok", "live", device(Status.RECEIVING)), null, NOW, WINDOW).reason()).isEqualTo("no-live");
        Result store = PartStatusJudge.judge(ID, report("ok", "store", device(Status.RECEIVING)), withAlarm, NOW, WINDOW);
        assertThat(store.reason()).isEqualTo("no-live");
        assertThat(store.parts()).allMatch(p -> p.state() == PartState.UNKNOWN && p.updatedAt() == null && p.active().isEmpty());
        assertThat(store.otherAlarms()).isEmpty();
        assertThat(part(store, "gripper").last().code()).as("최근 알람은 그대로 알려 준다").isEqualTo("9007");
    }

    @Test
    @DisplayName("최근 오류 줄이 있는 기기(수신 상태 error)도 수신 중이면 부품을 판정한다")
    void 오류_상태_기기() {
        Result r = PartStatusJudge.judge(ID, report("ok", "live", device(Status.ERROR)), receipt(), NOW, WINDOW);
        assertThat(r.reason()).isNull();
        assertThat(r.parts()).allMatch(p -> p.state() == PartState.OK);
    }
}
