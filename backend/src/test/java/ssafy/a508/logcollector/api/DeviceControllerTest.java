package ssafy.a508.logcollector.api;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Duration;
import java.time.Instant;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import ssafy.a508.logcollector.device.DeviceProperties;
import ssafy.a508.logcollector.device.DeviceStatusJudge;
import ssafy.a508.logcollector.device.DeviceStatusJudge.Status;
import ssafy.a508.logcollector.device.DeviceStatusService;
import ssafy.a508.logcollector.device.PartStatusJudge;
import ssafy.a508.logcollector.store.StoreException;

class DeviceControllerTest {

    static final Instant AS_OF = Instant.parse("2030-01-01T00:00:00Z");

    DeviceStatusService service;
    MockMvc mvc;

    @BeforeEach
    void setUp() {
        service = mock(DeviceStatusService.class);
        DeviceProperties props = new DeviceProperties(Duration.ofSeconds(10), Duration.ofSeconds(30),
                Duration.ofMinutes(15), Duration.ofMinutes(5), Duration.ofSeconds(2), Duration.ofMinutes(30), 2, Duration.ofSeconds(5), Duration.ofSeconds(30), 0.002, 100, Duration.ofMinutes(5));
        mvc = MockMvcBuilders.standaloneSetup(new DeviceController(service, props))
                .setControllerAdvice(new ApiExceptionHandler()).build();
    }

    static DeviceStatusJudge.Report report() {
        Map<Status, Integer> counts = new EnumMap<>(Status.class);
        for (Status s : Status.values()) {
            counts.put(s, 0);
        }
        counts.put(Status.RECEIVING, 1);
        counts.put(Status.SILENT, 1);
        Map<DeviceStatusJudge.Health, Integer> health = new EnumMap<>(DeviceStatusJudge.Health.class);
        health.put(DeviceStatusJudge.Health.ABNORMAL, 1);
        health.put(DeviceStatusJudge.Health.IDLE, 1);
        return new DeviceStatusJudge.Report(AS_OF, "live", false, "ok", true, 45_000L, AS_OF.minusSeconds(45), counts, List.of(
                new DeviceStatusJudge.Device("TEST-0001", Status.RECEIVING, AS_OF.minusMillis(800),
                        AS_OF.minusMillis(1_100), AS_OF.minusSeconds(46), 0, "INFO", DeviceStatusJudge.Health.IDLE, "ready", "READY"),
                new DeviceStatusJudge.Device("TEST-0002", Status.SILENT, AS_OF.minusSeconds(40), null, null, 2, null,
                        DeviceStatusJudge.Health.ABNORMAL, "silent", null)), health);
    }

    @Test
    @DisplayName("목록: 판정 · 기준값 · 상태별 건수(모든 키) · 장비 행(상태는 소문자, 없는 시각은 null)")
    void 목록() throws Exception {
        when(service.report()).thenReturn(report());
        mvc.perform(get("/api/v1/devices"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.receiptSource").value("live"))
                .andExpect(jsonPath("$.liveFallback").value(false))
                .andExpect(jsonPath("$.judgement").value("ok"))
                .andExpect(jsonPath("$.storeDelayed").value(true))
                .andExpect(jsonPath("$.storeLagMs").value(45_000))
                .andExpect(jsonPath("$.thresholds.silentMs").value(10_000))
                .andExpect(jsonPath("$.thresholds.errorWindowMs").value(900_000))
                .andExpect(jsonPath("$.counts.total").value(2))
                .andExpect(jsonPath("$.counts.receiving").value(1))
                .andExpect(jsonPath("$.counts.silent").value(1))
                .andExpect(jsonPath("$.counts.hold").value(0))
                .andExpect(jsonPath("$.devices[0].deviceId").value("TEST-0001"))
                .andExpect(jsonPath("$.devices[0].status").value("receiving"))
                .andExpect(jsonPath("$.devices[1].status").value("silent"))
                .andExpect(jsonPath("$.devices[1].recentErrors").value(2))
                .andExpect(jsonPath("$.devices[1].lastEventAt").doesNotExist())
                .andExpect(jsonPath("$.devices[0].lastLevel").value("INFO"))
                .andExpect(jsonPath("$.devices[1].lastLevel").doesNotExist())
                .andExpect(jsonPath("$.health.abnormal").value(1))
                .andExpect(jsonPath("$.health.caution").value(0))
                .andExpect(jsonPath("$.health.idle").value(1))
                .andExpect(jsonPath("$.health.normal").value(0))
                .andExpect(jsonPath("$.devices[0].health").value("idle"))
                .andExpect(jsonPath("$.devices[0].healthReason").value("ready"))
                .andExpect(jsonPath("$.devices[0].mainState").value("READY"))
                .andExpect(jsonPath("$.devices[1].health").value("abnormal"))
                .andExpect(jsonPath("$.devices[1].healthReason").value("silent"))
                .andExpect(jsonPath("$.thresholds.alarmWindowMs").value(1_800_000))
                .andExpect(jsonPath("$.thresholds.repeatAlarms").value(2))
                .andExpect(jsonPath("$.thresholds.readyIdleAfterMs").value(5_000))
                .andExpect(jsonPath("$.thresholds.errorRateWindowMs").value(30_000))
                .andExpect(jsonPath("$.thresholds.errorRate").value(0.002))
                .andExpect(jsonPath("$.thresholds.errorRateMinLines").value(100))
                .andExpect(jsonPath("$.thresholds.activeWindowMs").value(300_000))
                .andExpect(jsonPath("$.sectionWait").value(0))
                .andExpect(jsonPath("$.devices[0].sectionWait").value(false));
    }

    @Test
    @DisplayName("요약: 장비 행 없이 건수 · 판정만")
    void 요약() throws Exception {
        when(service.report()).thenReturn(report());
        mvc.perform(get("/api/v1/devices/summary"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.counts.total").value(2))
                .andExpect(jsonPath("$.storeDelayed").value(true))
                .andExpect(jsonPath("$.devices").doesNotExist())
                .andExpect(jsonPath("$.health.abnormal").value(1))
                .andExpect(jsonPath("$.health.idle").value(1))
                .andExpect(jsonPath("$.thresholds.repeatAlarms").value(2));
    }

    @Test
    @DisplayName("DB 조회 실패는 기존 조회 API와 같은 503")
    void 저장소_실패() throws Exception {
        when(service.report()).thenThrow(new StoreException("query failed"));
        mvc.perform(get("/api/v1/devices")).andExpect(status().isServiceUnavailable());
    }

    @Test
    @DisplayName("DSH-527 부품 상태: 부품 6개 · 상태 소문자 · 열린 알람 · 최근 알람 · 대응표 밖 알람 · 주의 창")
    void 부품_상태() throws Exception {
        PartStatusJudge.Alarm grip = new PartStatusJudge.Alarm("9007", "SAMPLE_CLAW_TIMEOUT", AS_OF.minusSeconds(5), null);
        List<PartStatusJudge.Part> parts = new java.util.ArrayList<>();
        for (String id : PartStatusJudge.PARTS) {
            parts.add(id.equals("gripper")
                    ? new PartStatusJudge.Part(id, PartStatusJudge.PartState.ERROR, "alarm-active", grip.raisedAt(), List.of(grip), grip)
                    : new PartStatusJudge.Part(id, PartStatusJudge.PartState.OK, "no-alarm", AS_OF.minusMillis(800), List.of(), null));
        }
        when(service.parts("TEST-0001")).thenReturn(new PartStatusJudge.Result("TEST-0001", AS_OF, null, parts,
                List.of(new PartStatusJudge.Alarm("9999", null, AS_OF.minusSeconds(1), null))));
        mvc.perform(get("/api/v1/devices/TEST-0001/parts"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.deviceId").value("TEST-0001"))
                .andExpect(jsonPath("$.reason").doesNotExist())
                .andExpect(jsonPath("$.parts.length()").value(6))
                .andExpect(jsonPath("$.parts[0].id").value("drive"))
                .andExpect(jsonPath("$.parts[0].status").value("ok"))
                .andExpect(jsonPath("$.parts[0].lastAlarm").doesNotExist())
                .andExpect(jsonPath("$.parts[2].id").value("gripper"))
                .andExpect(jsonPath("$.parts[2].status").value("error"))
                .andExpect(jsonPath("$.parts[2].reason").value("alarm-active"))
                .andExpect(jsonPath("$.parts[2].activeAlarms[0].code").value("9007"))
                .andExpect(jsonPath("$.parts[2].activeAlarms[0].name").value("SAMPLE_CLAW_TIMEOUT"))
                .andExpect(jsonPath("$.parts[2].lastAlarm.code").value("9007"))
                .andExpect(jsonPath("$.otherAlarms[0].code").value("9999"))
                .andExpect(jsonPath("$.recentAlarmWindowMs").value(1_800_000));
    }

    @Test
    @DisplayName("DSH-527 부품 상태: 장비 ID 형식이 틀리면 400, DB 조회 실패는 503")
    void 부품_상태_오류() throws Exception {
        mvc.perform(get("/api/v1/devices/-bad/parts")).andExpect(status().isBadRequest());
        when(service.parts("TEST-0002")).thenThrow(new StoreException("query failed"));
        mvc.perform(get("/api/v1/devices/TEST-0002/parts")).andExpect(status().isServiceUnavailable());
    }
}
