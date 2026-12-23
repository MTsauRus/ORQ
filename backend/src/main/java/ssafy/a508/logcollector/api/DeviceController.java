package ssafy.a508.logcollector.api;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import ssafy.a508.logcollector.device.DeviceProperties;
import ssafy.a508.logcollector.device.DeviceStatusJudge;
import ssafy.a508.logcollector.device.DeviceStatusService;
import ssafy.a508.logcollector.device.PartStatusJudge;
import ssafy.a508.logcollector.role.ApiRole;

/**
 * DSH-505 장비 목록 · 상태. 전체 장비를 한 번에 준다(5,000대 ≈ 1 MB) — 페이지 · 검색 · 정렬은 화면에서 한다.
 * 장비 목록은 "로그를 보낸 장비"뿐이다(장비 등록부 없음). 시각은 UTC ISO 8601.
 */
@RestController
@ApiRole
@RequestMapping("/api/v1/devices")
public class DeviceController {

    /** 장비 ID 형식(OpenAPI components.schemas.DeviceId · LB 경로 규칙과 같다) */
    static final java.util.regex.Pattern DEVICE_ID = java.util.regex.Pattern.compile("^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$");

    private final DeviceStatusService service;
    private final DeviceProperties props;

    public DeviceController(DeviceStatusService service, DeviceProperties props) {
        this.service = service;
        this.props = props;
    }

    @GetMapping
    public DevicesResponse list() {
        DeviceStatusJudge.Report r = service.report();
        List<DeviceRow> rows = r.devices().stream()
                .map(d -> new DeviceRow(d.deviceId(), d.status().wire(), d.lastReceivedAt(), d.lastEventAt(),
                        d.lastStoredAt(), d.errors(), d.lastLevel(), d.health() == null ? null : d.health().wire(), d.healthReason(),
                        d.mainState(), d.sectionWait()))
                .toList();
        return new DevicesResponse(r.asOf(), r.receiptSource(), r.liveFallback(), r.judgement(), r.storeDelayed(), r.storeLagMs(),
                r.storeWatermark(), thresholds(), counts(r), healthCounts(r), r.sectionWaitCount(), rows);
    }

    /** 상단 현황용(모든 화면) — 장비 행 없이 건수 · 판정만 */
    @GetMapping("/summary")
    public SummaryResponse summary() {
        DeviceStatusJudge.Report r = service.report();
        return new SummaryResponse(r.asOf(), r.receiptSource(), r.liveFallback(), r.judgement(), r.storeDelayed(), r.storeLagMs(),
                counts(r), healthCounts(r), r.sectionWaitCount(), thresholds());
    }

    /**
     * DSH-527 기기 한 대의 부품 상태 6개(알람 코드 → 부품). 목록에 없는 기기도 404 가 아니라 모두 확인 불가(reason inactive)로 준다 —
     * 지도에는 보이지만 5분 넘게 조용해 목록에서 빠진 기기를 상세 화면이 열 수 있다.
     */
    @GetMapping("/{deviceId}/parts")
    public PartsResponse parts(@PathVariable String deviceId) {
        if (!DEVICE_ID.matcher(deviceId).matches()) {
            throw new BadQueryException("deviceId must match " + DEVICE_ID.pattern());
        }
        PartStatusJudge.Result r = service.parts(deviceId);
        List<PartRow> parts = r.parts().stream()
                .map(p -> new PartRow(p.id(), p.state().wire(), p.reason(), p.updatedAt(), p.active().stream().map(DeviceController::alarm).toList(),
                        p.last() == null ? null : alarm(p.last())))
                .toList();
        return new PartsResponse(r.deviceId(), r.asOf(), r.reason(), parts, r.otherAlarms().stream().map(DeviceController::alarm).toList(),
                props.alarmWindow().toMillis());
    }

    private static AlarmRow alarm(PartStatusJudge.Alarm a) {
        return new AlarmRow(a.code(), a.name(), a.raisedAt(), a.clearedAt());
    }

    private Thresholds thresholds() {
        return new Thresholds(props.silent().toMillis(), props.storeLagHold().toMillis(),
                props.errorWindow().toMillis(), props.storeWindow().toMillis(), props.alarmWindow().toMillis(),
                props.repeatAlarms(), props.readyIdleAfter().toMillis(), props.errorRateWindow().toMillis(), props.errorRate(),
                props.errorRateMinLines(), props.activeWindow().toMillis());
    }

    /** DSH-524 관제 상태별 건수(abnormal · caution · idle · normal 네 키를 늘 담는다, 판정 보류 · 미확인 장비는 빠진다) */
    private static Map<String, Integer> healthCounts(DeviceStatusJudge.Report r) {
        Map<String, Integer> out = new LinkedHashMap<>();
        for (DeviceStatusJudge.Health h : DeviceStatusJudge.Health.values()) {
            out.put(h.wire(), r.healthCounts().getOrDefault(h, 0));
        }
        return out;
    }

    /** total과 상태별 건수(모든 상태 키를 늘 담는다) */
    private static Map<String, Integer> counts(DeviceStatusJudge.Report r) {
        Map<String, Integer> out = new LinkedHashMap<>();
        out.put("total", r.devices().size());
        r.counts().forEach((s, n) -> out.put(s.wire(), n));
        return out;
    }

    /**
     * @param receiptSource  수신 시각의 출처 — live(실시간 API, Kafka 기준) · store(실시간이 꺼졌거나 믿을 수 없어 DB에서 읽음)
     * @param liveFallback   실시간이 켜져 있지만 수신이 저장보다 늦거나(소비 밀림 · 위치 토픽 복사 비어 있음) 읽을 수 없어 store로 판정함
     * @param judgement      ok · hold(판정 보류 — 모든 장비가 hold)
     * @param storeDelayed   저장이 수신보다 storeLagHoldMs 넘게 늦음(장비 상태는 그대로 — 화면 띠)
     * @param storeLagMs     마지막 수신(전체)과 저장 워터마크의 차이. 저장 창에 줄이 없어 알 수 없으면 null
     * @param storeWatermark 저장된 줄의 가장 늦은 수신 시각(저장 창 안). 없으면 null
     */
    public record DevicesResponse(Instant asOf, String receiptSource, boolean liveFallback, String judgement, boolean storeDelayed,
                                  Long storeLagMs, Instant storeWatermark, Thresholds thresholds,
                                  Map<String, Integer> counts, Map<String, Integer> health, int sectionWait, List<DeviceRow> devices) {
    }

    public record SummaryResponse(Instant asOf, String receiptSource, boolean liveFallback, String judgement, boolean storeDelayed,
                                  Long storeLagMs, Map<String, Integer> counts, Map<String, Integer> health, int sectionWait,
                                  Thresholds thresholds) {
    }

    /**
     * DSH-524: alarmWindowMs 안 알람 repeatAlarms 회 이상 = 주의, MAIN READY 로 readyIdleAfterMs 넘게 = 대기,
     * errorRateWindowMs 안 ERROR 줄 비율 errorRate 이상(그 창에 errorRateMinLines 줄 이상) = 이상,
     * activeWindowMs 넘게 아무것도 받지 않은 장비는 목록 · 건수에서 뺀다
     */
    public record Thresholds(long silentMs, long storeLagHoldMs, long errorWindowMs, long storeWindowMs, long alarmWindowMs,
                             int repeatAlarms, long readyIdleAfterMs, long errorRateWindowMs, double errorRate,
                             int errorRateMinLines, long activeWindowMs) {
    }

    /**
     * @param status         receiving · silent · error · unknown · hold
     * @param lastReceivedAt 수집 서버가 마지막으로 받은 시각(서버 시계)
     * @param lastEventAt    그 장비 로그의 가장 늦은 발생 시각(차량 시계)
     * @param lastStoredAt   저장 창 안의 마지막 저장 시각(창에 없으면 null)
     * @param recentErrors   오류 창(errorWindowMs) 안의 ERROR · FATAL 줄 수(재전송 중복 1건)
     * @param lastLevel      저장 창(storeWindowMs) 안에서 가장 늦게 발생한 줄의 레벨(DSH-524 '최신 로그 상태', 창에 줄이 없으면 null)
     * @param health         DSH-524 관제 상태 abnormal(무수신 · 알람 정지) · caution(반복 알람) · idle(명령 기다림) · normal, 판정 보류 · 미확인이면 null
     * @param healthReason   그 이유 silent · alarm-stop · error-rate · repeat-alarm · ready · section-wait(정상 · 모름은 null)
     * @param mainState      실시간이 아는 마지막 MAIN 시퀀스 상태(READY · DRIVING · LOADING · UNLOADING · STOP …, 모르면 null)
     * @param sectionWait    DSH-524 구간(통과) 대기 중이고 이상이 아님(화면의 노란 '구간 대기')
     */
    /**
     * DSH-527 부품 상태 응답.
     *
     * @param reason            기기 단위로 판정할 수 없는 이유 hold · silent · inactive · no-live(이때 부품은 모두 unknown), 판정했으면 null
     * @param otherAlarms       부품 대응표에 없는 코드의 열린 알람
     * @param recentAlarmWindowMs 해제된 알람을 주의로 보는 창(장비 상태의 alarmWindowMs)
     */
    public record PartsResponse(String deviceId, Instant asOf, String reason, List<PartRow> parts, List<AlarmRow> otherAlarms,
                                long recentAlarmWindowMs) {
    }

    /**
     * @param id        drive · hoist · gripper · sensor · comm · control
     * @param status    ok · warn · error · unknown
     * @param reason    alarm-active · recent-alarm · no-alarm, 또는 기기 단위 이유(hold · silent · inactive · no-live)
     * @param updatedAt 근거 시각(error: 열린 알람 발생, warn: 마지막 알람 해제, ok: 마지막 수신, unknown: null)
     * @param activeAlarms 지금 열린 그 부품 알람
     * @param lastAlarm    그 부품의 가장 최근 알람(없으면 null)
     */
    public record PartRow(String id, String status, String reason, Instant updatedAt, List<AlarmRow> activeAlarms, AlarmRow lastAlarm) {
    }

    /** 알람 한 건 — 시각은 로그 발생 시각(차량 시계), name 은 대응표에 없으면 null, 해제 전이면 clearedAt null */
    public record AlarmRow(String code, String name, Instant raisedAt, Instant clearedAt) {
    }

    public record DeviceRow(String deviceId, String status, Instant lastReceivedAt, Instant lastEventAt,
                            Instant lastStoredAt, long recentErrors, String lastLevel, String health, String healthReason,
                            String mainState, boolean sectionWait) {
    }
}
