package ssafy.a508.logcollector.device;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import ssafy.a508.logcollector.live.LiveAlarm;
import ssafy.a508.logcollector.live.LiveState;
import ssafy.a508.logcollector.schema.SchemaFiles;
import tools.jackson.databind.json.JsonMapper;

/**
 * DSH-527 기기 한 대의 부품 상태 6개 판정. 근거는 실시간 허브가 들고 있는 최근 알람(ALM/ALARM 발생 · 해제)뿐이다 — DB를 읽지 않는다.
 *
 * <ul>
 *   <li><b>이상(error)</b>: 그 부품에 이어진 알람이 해제 전</li>
 *   <li><b>주의(warn)</b>: 그 부품 알람이 recentWindow 안에 발생 · 해제됨(지금은 해제됨)</li>
 *   <li><b>정상(ok)</b>: 수신 중이고 위에 해당 없음</li>
 *   <li><b>확인 불가(unknown)</b>: 기기 단위로 판정 보류 · 무수신 · 목록에 없음(5분 넘게 조용) · 실시간 기록 없음</li>
 * </ul>
 *
 * <p>알람 코드 → 부품 대응은 {@link #ALARMS}(알람 이름으로 정한 잠정 표). 표에 없는 코드는
 * 부품에 잇지 않고 {@code otherAlarms}로 따로 준다. 시각은 로그 발생 시각(차량 시계) — 관제 상태의 반복 알람과 같은 기준.
 */
public final class PartStatusJudge {

    /** 부품 ID(화면 · 3D 모델과 같은 계약 — frontend oht3d/ohtParts.ts OHT_PART_IDS) */
    public static final List<String> PARTS = List.of("drive", "hoist", "gripper", "sensor", "comm", "control");

    /** 알람 코드 하나: 이름 · 부품 */
    public record AlarmInfo(String name, String part) {
    }

    /** 알람 코드 → 이름 · 부품(alarms.json — 저장소의 값은 지어낸 샘플) */
    public static final Map<String, AlarmInfo> ALARMS = alarms();

    private static Map<String, AlarmInfo> alarms() {
        Map<String, AlarmInfo> out = new LinkedHashMap<>();
        JsonMapper.builder().build().readTree(SchemaFiles.read("alarms.json")).properties().forEach(e ->
                out.put(e.getKey(), new AlarmInfo(e.getValue().get("name").asString(), e.getValue().get("part").asString())));
        return Map.copyOf(out);
    }

    public enum PartState {
        OK, WARN, ERROR, UNKNOWN;

        public String wire() {
            return name().toLowerCase();
        }
    }

    /** 알람 한 건(name: 표에 없으면 null). 시각은 차량 시계 */
    public record Alarm(String code, String name, Instant raisedAt, Instant clearedAt) {
    }

    /**
     * @param reason    alarm-active · recent-alarm · no-alarm(부품별) 또는 기기 단위 hold · silent · inactive · no-live
     * @param updatedAt 이 상태의 근거 시각(이상: 열린 알람 발생, 주의: 마지막 알람 해제, 정상: 마지막 수신, 확인 불가: null)
     * @param active    지금 열린 그 부품 알람(오래된 순)
     * @param last      그 부품의 가장 최근 알람(창 밖이어도, 허브가 기억하는 범위에서). 없으면 null
     */
    public record Part(String id, PartState state, String reason, Instant updatedAt, List<Alarm> active, Alarm last) {
    }

    /**
     * @param reason      기기 단위로 판정할 수 없는 이유(hold · silent · inactive · no-live). 판정했으면 null
     * @param otherAlarms 부품 대응표에 없는 코드의 열린 알람
     */
    public record Result(String deviceId, Instant asOf, String reason, List<Part> parts, List<Alarm> otherAlarms) {
    }

    private PartStatusJudge() {
    }

    /**
     * @param report       장비 상태 판정 결과(판정 보류 · 무수신 · 목록 여부)
     * @param receipt      실시간 허브의 그 차량 기록(없으면 null)
     * @param recentWindow 주의로 보는 창(장비 상태의 반복 알람 창 alarmWindow)
     */
    public static Result judge(String deviceId, DeviceStatusJudge.Report report, LiveState.Receipt receipt, long nowMs,
                               java.time.Duration recentWindow) {
        Instant asOf = Instant.ofEpochMilli(nowMs);
        DeviceStatusJudge.Device device = report.devices().stream().filter(d -> d.deviceId().equals(deviceId)).findFirst().orElse(null);
        String unknown = null;
        if ("hold".equals(report.judgement())) {
            unknown = "hold";
        } else if (device == null) {
            unknown = "inactive";
        } else if (device.status() == DeviceStatusJudge.Status.SILENT) {
            unknown = "silent";
        } else if (receipt == null || !"live".equals(report.receiptSource())) {
            unknown = "no-live";
        }

        List<LiveAlarm> alarms = receipt == null ? List.of() : receipt.alarms();
        Map<String, List<LiveAlarm>> byPart = new LinkedHashMap<>();
        List<Alarm> other = new ArrayList<>();
        for (LiveAlarm a : alarms) {
            AlarmInfo info = ALARMS.get(a.code());
            if (info == null) {
                if (a.active()) {
                    other.add(alarm(a));
                }
                continue;
            }
            byPart.computeIfAbsent(info.part(), k -> new ArrayList<>()).add(a);
        }

        long since = nowMs - recentWindow.toMillis();
        List<Part> parts = new ArrayList<>(PARTS.size());
        for (String id : PARTS) {
            List<LiveAlarm> mine = byPart.getOrDefault(id, List.of());
            LiveAlarm latest = null;
            List<Alarm> active = new ArrayList<>();
            for (LiveAlarm a : mine) {
                if (a.active()) {
                    active.add(alarm(a));
                }
                if (latest == null || a.lastChangedAt() >= latest.lastChangedAt()) {
                    latest = a;
                }
            }
            Alarm last = latest == null ? null : alarm(latest);
            if (unknown != null) {
                parts.add(new Part(id, PartState.UNKNOWN, unknown, null, List.of(), last));
            } else if (!active.isEmpty()) {
                parts.add(new Part(id, PartState.ERROR, "alarm-active", active.getLast().raisedAt(), active, last));
            } else if (latest != null && latest.lastChangedAt() >= since) {
                parts.add(new Part(id, PartState.WARN, "recent-alarm", Instant.ofEpochMilli(latest.lastChangedAt()), List.of(), last));
            } else {
                parts.add(new Part(id, PartState.OK, "no-alarm", device.lastReceivedAt(), List.of(), last));
            }
        }
        return new Result(deviceId, asOf, unknown, parts, unknown != null ? List.of() : other);
    }

    private static Alarm alarm(LiveAlarm a) {
        AlarmInfo info = ALARMS.get(a.code());
        return new Alarm(a.code(), info == null ? null : info.name(), Instant.ofEpochMilli(a.raisedAt()),
                a.clearedAt() == null ? null : Instant.ofEpochMilli(a.clearedAt()));
    }
}
