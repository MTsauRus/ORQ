package ssafy.a508.logcollector.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Clock;
import java.time.Duration;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import ssafy.a508.logcollector.live.LiveHub;
import ssafy.a508.logcollector.live.LiveNormalizer;
import ssafy.a508.logcollector.live.LiveProperties;
import ssafy.a508.logcollector.live.LiveState;
import ssafy.a508.logcollector.pipeline.LogEvent;

/** 계약 §3-5 오류 응답 · 헤더 · 연결 한도. 스트림 본문은 LiveHub 시험과 E2E가 맡는다. */
class LiveControllerTest {

    final ObjectMapper mapper = JsonMapper.builder().build();
    final LiveProperties props = new LiveProperties(true, "t", "b", Duration.ofMinutes(5), Duration.ofHours(1),
            Duration.ofHours(1), 1, 4, 256, Duration.ofSeconds(2), Duration.ofMinutes(5), 8, 128, Duration.ofMillis(500),
            2000, 64);
    LiveHub hub;
    LiveController controller;
    MockMvc mvc;

    @BeforeEach
    void setUp() {
        hub = new LiveHub(new LiveState(new LiveNormalizer(mapper), props), props, mapper, Clock.systemUTC(), null);
        controller = new LiveController(hub, props);
        mvc = MockMvcBuilders.standaloneSetup(controller).setControllerAdvice(new ApiExceptionHandler()).build();
    }

    @AfterEach
    void tearDown() {
        controller.shutdown();
        hub.close();
    }

    @Test
    @DisplayName("재생 중 Snapshot은 503 LIVE_WARMING_UP + Retry-After")
    void warming_up() throws Exception {
        mvc.perform(get("/api/v1/live/snapshot")).andExpect(status().isServiceUnavailable())
                .andExpect(header().string("Retry-After", "2"))
                .andExpect(jsonPath("$.error").value("LIVE_WARMING_UP"));
    }

    @Test
    @DisplayName("준비되면 Snapshot JSON(no-store) — type · streamId · streamSeq · serverTime · vehicles")
    void snapshot() throws Exception {
        hub.markReady();
        LogEvent e = new LogEvent(1, "OHT-0001", "run/OHT-0001/SideLogger/SIDEA_20300101_00.jsonl", 10, "normalized", "SIDEA",
                java.time.Instant.ofEpochMilli(1_900_000_000_000L), java.time.Instant.ofEpochMilli(1_900_000_000_000L),
                java.time.Instant.ofEpochMilli(1_900_000_000_000L), "raw", "INFO", "COM", "UNIT_REPORT",
                "{\"at_point\":1,\"ahead_point\":2,\"gap_mm\":10,\"vel\":5}", "VALID", null, "{}");
        hub.offer(List.of(e));
        hub.flushNow();
        mvc.perform(get("/api/v1/live/snapshot")).andExpect(status().isOk())
                .andExpect(header().string("Cache-Control", "no-store"))
                .andExpect(jsonPath("$.type").value("snapshot"))
                .andExpect(jsonPath("$.streamId").value(hub.streamId()))
                .andExpect(jsonPath("$.streamSeq").value(1))
                .andExpect(jsonPath("$.vehicles[0].deviceId").value("OHT-0001"))
                .andExpect(jsonPath("$.vehicles[0].seq").value(1))
                .andExpect(jsonPath("$.vehicles[0].events[0].kind").value("status"))
                .andExpect(jsonPath("$.vehicles[0].events[0].eventId").value("OHT-0001|run/OHT-0001/SideLogger/SIDEA_20300101_00.jsonl|10"));
    }

    @Test
    @DisplayName("DSH-530 snapshot=true 스트림: 준비 전이면 열지 않고 Snapshot과 같은 503 LIVE_WARMING_UP, 준비 뒤에는 열린다")
    void stream_snapshot_first_not_ready() throws Exception {
        mvc.perform(get("/api/v1/live/stream").param("snapshot", "true")).andExpect(status().isServiceUnavailable())
                .andExpect(header().string("Retry-After", "2"))
                .andExpect(jsonPath("$.error").value("LIVE_WARMING_UP"));
        hub.markReady();
        hub.drain();
        mvc.perform(get("/api/v1/live/stream").param("snapshot", "true")).andExpect(request().asyncStarted());
    }

    @Test
    @DisplayName("DSH-530 실시간이 꺼진 인스턴스는 스트림도 503(하트비트만 보내며 열어 두지 않는다)")
    void stream_disabled() throws Exception {
        LiveProperties off = new LiveProperties(false, "t", "b", Duration.ofMinutes(5), Duration.ofHours(1),
                Duration.ofHours(1), 1, 4, 256, Duration.ofSeconds(2), Duration.ofMinutes(5), 8, 128, Duration.ofMillis(500),
                2000, 64);
        LiveHub offHub = new LiveHub(new LiveState(new LiveNormalizer(mapper), off), off, mapper, Clock.systemUTC(), null);
        LiveController offController = new LiveController(offHub, off);
        try {
            MockMvc offMvc = MockMvcBuilders.standaloneSetup(offController).setControllerAdvice(new ApiExceptionHandler()).build();
            offMvc.perform(get("/api/v1/live/stream")).andExpect(status().isServiceUnavailable())
                    .andExpect(jsonPath("$.error").value("LIVE_UNAVAILABLE"));
        } finally {
            offController.shutdown();
            offHub.close();
        }
    }

    @Test
    @DisplayName("스트림은 text/event-stream · no-cache · X-Accel-Buffering no로 열리고, 연결 한도를 넘으면 503 LIVE_BUSY")
    void stream() throws Exception {
        MvcResult open = mvc.perform(get("/api/v1/live/stream")).andExpect(request().asyncStarted())
                .andExpect(header().string("Cache-Control", "no-cache, no-transform"))
                .andExpect(header().string("X-Accel-Buffering", "no"))
                .andReturn();
        assertThat(open.getResponse().getContentType()).startsWith("text/event-stream");
        mvc.perform(get("/api/v1/live/stream")).andExpect(status().isServiceUnavailable())
                .andExpect(header().string("Retry-After", "5"))
                .andExpect(jsonPath("$.error").value("LIVE_BUSY"));
    }

    @Test
    @DisplayName("스트림 첫 메시지는 heartbeat SSE 이벤트(event:heartbeat · data:JSON 한 줄 · 빈 줄)")
    void stream_first_frame_bytes() throws Exception {
        MvcResult open = mvc.perform(get("/api/v1/live/stream")).andExpect(request().asyncStarted()).andReturn();
        String body = "";
        for (int i = 0; i < 100 && !body.endsWith("\n\n"); i++) {
            Thread.sleep(20);
            body = open.getResponse().getContentAsString(java.nio.charset.StandardCharsets.UTF_8);
        }
        assertThat(body).matches("event:heartbeat\ndata:\\{\"type\":\"heartbeat\",\"streamId\":\""
                + java.util.regex.Pattern.quote(hub.streamId()) + "\",\"streamSeq\":0,\"serverTime\":\\d+}\n\n");
    }
}
