package ssafy.a508.logcollector.api;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import ssafy.a508.logcollector.pipeline.NoiseFilter;
import ssafy.a508.logcollector.role.ApiRole;
import ssafy.a508.logcollector.store.LogReader;
import ssafy.a508.logcollector.store.LogReader.StoredLog;
import ssafy.a508.logcollector.store.NoiseReader;
import ssafy.a508.logcollector.store.NoiseReader.NoiseGroup;
import ssafy.a508.logcollector.store.NoiseReader.NoiseSummary;

/**
 * 조회 API. 결과는 같은 줄(device_id, source, offset)당 한 행이며(FINAL 없이 앱에서 사본을 거름, 결정 0055)
 * event_time · source · offset 오름차순.
 * 응답의 시각은 모두 UTC ISO 8601이다(화면에서 표시 시간대를 따로 붙인다).
 *
 * <p>BUF-304: 목록은 noise(include 기본 · exclude · only)로 노이즈를 거를 수 있고, 행마다 noiseClass가 붙는다.
 * summary.total의 뜻은 그대로(기간의 논리 행 전부)이며 /noise는 숨기는 줄의 요약이다.
 */
@RestController
@ApiRole
@RequestMapping("/api/v1/logs")
public class LogQueryController {

    private final LogReader reader;
    private final NoiseReader noiseReader;

    public LogQueryController(LogReader reader, NoiseReader noiseReader) {
        this.reader = reader;
        this.noiseReader = noiseReader;
    }

    @GetMapping
    public LogPage find(@RequestParam(required = false) String deviceId,
                        @RequestParam(required = false) String from,
                        @RequestParam(required = false) String to,
                        @RequestParam(required = false) String limit,
                        @RequestParam(required = false) String noise) {
        LogQuery q = LogQuery.of(deviceId, from, to, limit);
        NoiseFilter filter = LogQuery.noise(noise);
        List<StoredLog> items = reader.find(q.deviceId(), q.from(), q.to(), q.limit(), filter);
        return new LogPage(q.deviceId(), q.from(), q.to(), q.limit(), filter.value(), items.size(), items);
    }

    @GetMapping("/summary")
    public LogSummaryResponse summary(@RequestParam(required = false) String deviceId,
                                      @RequestParam(required = false) String from,
                                      @RequestParam(required = false) String to) {
        LogQuery q = LogQuery.of(deviceId, from, to, null);
        LogReader.LogSummary s = reader.summarize(q.deviceId(), q.from(), q.to());
        return new LogSummaryResponse(q.deviceId(), q.from(), q.to(), s.total(), s.byParseStatus(),
                s.noiseRules(), s.byNoiseClass(), s.byLevel());
    }

    @GetMapping("/noise")
    public NoiseSummaryResponse noise(@RequestParam(required = false) String deviceId,
                                      @RequestParam(required = false) String from,
                                      @RequestParam(required = false) String to) {
        LogQuery q = LogQuery.of(deviceId, from, to, null);
        NoiseSummary s = noiseReader.summarize(q.deviceId(), q.from(), q.to());
        return new NoiseSummaryResponse(q.deviceId(), q.from(), q.to(), s.noiseRules(), s.total(), s.hidden(),
                s.groups());
    }

    /** count = 이번 응답의 행 수(limit 이하). 기간 전체 논리 건수는 summary.total. noise = 적용한 노이즈 조건. */
    public record LogPage(String deviceId, Instant from, Instant to, int limit, String noise, int count,
                          List<StoredLog> items) {
    }

    /**
     * total · byParseStatus는 노이즈와 무관하게 기간 전부. byNoiseClass(none · periodic · repeat)의 합도 total.
     * byLevel(DSH-524): 레벨별 건수(INFO · WARN · ERROR · FATAL · DEBUG …, 레벨 없는 줄은 NONE), 합은 total.
     */
    public record LogSummaryResponse(String deviceId, Instant from, Instant to, long total,
                                     Map<String, Long> byParseStatus, String noiseRules,
                                     Map<String, Long> byNoiseClass, Map<String, Long> byLevel) {
    }

    /** hidden = 기본 화면(noise=exclude)이 숨기는 줄 수. groups는 그 줄들을 종류별로 묶은 요약. */
    public record NoiseSummaryResponse(String deviceId, Instant from, Instant to, String noiseRules, long total,
                                       long hidden, List<NoiseGroup> groups) {
    }
}
