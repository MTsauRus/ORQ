package ssafy.a508.logcollector.api;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import ssafy.a508.logcollector.store.LogSearchReader;
import ssafy.a508.logcollector.store.LogSearchReader.Context;
import ssafy.a508.logcollector.store.LogSearchReader.Criteria;
import ssafy.a508.logcollector.store.LogSearchReader.Detail;
import ssafy.a508.logcollector.store.LogSearchReader.ListItem;
import ssafy.a508.logcollector.store.LogSearchReader.Page;
import ssafy.a508.logcollector.store.LogSearchReader.Position;
import ssafy.a508.logcollector.store.StoreException;

class LogSearchControllerTest {

    private static final Instant FROM = Instant.parse("2030-01-01T00:00:00Z");
    private static final Instant TO = Instant.parse("2030-01-01T01:00:00Z");
    private static final Instant NOW = Instant.parse("2030-01-01T02:00:00Z");
    private static final Clock CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);

    private LogSearchReader reader;
    private MockMvc mvc;

    @BeforeEach
    void setUp() {
        reader = mock(LogSearchReader.class);
        mvc = MockMvcBuilders.standaloneSetup(new LogSearchController(reader, CLOCK))
                .setControllerAdvice(new ApiExceptionHandler()).build();
    }

    @Test
    void 조건을_넘기고_다음_커서를_불투명_문자열로_준다() throws Exception {
        ListItem row = new ListItem("TEST-0002", "run-a/TEST-0002/SideLogger/SIDEA_20300101_00.jsonl", 42,
                Instant.parse("2030-01-01T00:10:00.123Z"), "raw", "SideLogger", "SIDEA", "ERROR", "DEV", "NOTES", "VALID", "",
                "mth=Fake");
        Position next = new Position(row.eventTime(), row.deviceId(), row.source(), row.offset());
        Criteria expected = new Criteria(List.of("TEST-0001", "TEST-0002"), FROM, TO, List.of(), List.of(),
                List.of("ERROR"), true, 1, null);
        when(reader.search(expected)).thenReturn(new Page(List.of(row), next));

        mvc.perform(get("/api/v1/logs/search").param("deviceIds", "TEST-0001", "TEST-0002")
                        .param("from", "2030-01-01T00:00:00Z").param("to", "2030-01-01T01:00:00Z")
                        .param("levels", "ERROR").param("limit", "1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.order").value("desc"))
                .andExpect(jsonPath("$.count").value(1))
                .andExpect(jsonPath("$.items[0].eventTime").value("2030-01-01T00:10:00.123Z"))
                .andExpect(jsonPath("$.items[0].raw").doesNotExist())
                .andExpect(jsonPath("$.items[0].summary").value("mth=Fake"))
                .andExpect(jsonPath("$.nextCursor").value(SearchCursor.encode(true, next)));
    }

    @Test
    void 마지막_페이지는_nextCursor가_null() throws Exception {
        when(reader.search(any())).thenReturn(new Page(List.of(), null));
        mvc.perform(get("/api/v1/logs/search").param("deviceIds", "TEST-0001")
                        .param("from", "2030-01-01T00:00:00Z").param("to", "2030-01-01T01:00:00Z").param("order", "asc"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.order").value("asc"))
                .andExpect(jsonPath("$.nextCursor").isEmpty());
    }

    @Test
    void 장비_없이_1시간을_넘기면_DB를_부르지_않고_400() throws Exception {
        mvc.perform(get("/api/v1/logs/search")
                        .param("from", "2030-01-01T00:00:00Z").param("to", "2030-01-01T02:00:00Z"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("INVALID_QUERY"));
        verify(reader, never()).search(any());
    }

    @Test
    void 저장소_실패는_503() throws Exception {
        when(reader.search(any())).thenThrow(new StoreException("query failed: SQLException"));
        mvc.perform(get("/api/v1/logs/search").param("deviceIds", "TEST-0001")
                        .param("from", "2030-01-01T00:00:00Z").param("to", "2030-01-01T01:00:00Z"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.error").value("STORE_UNAVAILABLE"));
    }

    private static ListItem item(String time, long offset) {
        return new ListItem("TEST-0001", "run-a/TEST-0001/SideLogger/SIDEA_20300101_00.jsonl", offset, Instant.parse(time),
                "raw", "SideLogger", "SIDEA", "INFO", "DEV", "NOTES", "VALID", "", "");
    }

    @Test
    void 앞뒤_보기는_기준_줄_상세와_시간순_앞뒤_목록을_준다() throws Exception {
        ListItem a = item("2030-01-01T00:10:00Z", 200);
        Detail anchor = new Detail(a, Instant.parse("2030-01-01T00:10:00.000001Z"), Instant.parse("2030-01-01T00:10:01Z"),
                Instant.parse("2030-01-01T00:10:02Z"), "{\"k\":1}", "{\"합성\":\"줄\"}");
        when(reader.context("TEST-0001", a.source(), 200, 2, 50, Duration.ofHours(24))).thenReturn(new Context(anchor,
                List.of(item("2030-01-01T00:09:00Z", 0), item("2030-01-01T00:09:30Z", 100)),
                List.of(item("2030-01-01T00:10:30Z", 300)), true, false));

        mvc.perform(get("/api/v1/logs/context").param("deviceId", "TEST-0001").param("source", a.source())
                        .param("offset", "200").param("before", "2"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.anchor.offset").value(200))
                .andExpect(jsonPath("$.anchor.collectedAt").value("2030-01-01T00:10:00.000001Z"))
                .andExpect(jsonPath("$.anchor.raw").value("{\"합성\":\"줄\"}"))
                .andExpect(jsonPath("$.before[0].offset").value(0))
                .andExpect(jsonPath("$.before[1].offset").value(100))
                .andExpect(jsonPath("$.after[0].offset").value(300))
                .andExpect(jsonPath("$.moreBefore").value(true))
                .andExpect(jsonPath("$.moreAfter").value(false));
    }

    @Test
    void 기준_줄이_없으면_404() throws Exception {
        when(reader.context(anyString(), anyString(), anyLong(), anyInt(), anyInt(), any())).thenReturn(null);
        mvc.perform(get("/api/v1/logs/context").param("deviceId", "TEST-0001").param("source", "a.jsonl")
                        .param("offset", "1"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.error").value("LOG_NOT_FOUND"));
    }

    @Test
    void page_번호_방식은_없앴다_page나_asOf를_보내면_400() throws Exception {
        for (String[] p : new String[][] {{"page", "3"}, {"asOf", "2030-01-01T00:30:00Z"}}) {
            mvc.perform(get("/api/v1/logs/search").param("deviceIds", "TEST-0001")
                            .param("from", "2030-01-01T00:00:00Z").param("to", "2030-01-01T01:00:00Z").param(p[0], p[1]))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.message").value("page mode was removed; use cursor (nextCursor)"));
        }
        verifyNoInteractions(reader);
    }

    @Test
    void 응답에_page_totalCount_totalPages_asOf가_없다() throws Exception {
        when(reader.search(any())).thenReturn(new Page(List.of(), null));
        mvc.perform(get("/api/v1/logs/search").param("deviceIds", "TEST-0001")
                        .param("from", "2030-01-01T00:00:00Z").param("to", "2030-01-01T01:00:00Z"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.page").doesNotExist())
                .andExpect(jsonPath("$.totalCount").doesNotExist())
                .andExpect(jsonPath("$.totalPages").doesNotExist())
                .andExpect(jsonPath("$.asOf").doesNotExist());
    }
}

