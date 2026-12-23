package ssafy.a508.logcollector.api;

import java.time.Clock;
import java.util.Map;

import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ssafy.a508.logcollector.role.ApiRole;
import ssafy.a508.logcollector.store.LogStatsReader;

/** DSH-525: 검색 조건 그대로의 정확한 건수(전체 · 장비별 · 시간대별, 실패 트랙은 실패 사유별). 목록 검색과 별도 요청이다. */
@RestController
@ApiRole
public class LogStatsController {
    private final LogStatsReader reader;
    private final Clock clock;

    public LogStatsController(LogStatsReader reader, Clock clock) { this.reader = reader; this.clock = clock; }

    @PostMapping(path = "/api/v1/logs/search/stats", consumes = "application/json", produces = "application/json")
    public Map<String, Object> stats(@RequestBody LogStatsQuery.Request request) {
        return reader.stats(LogStatsQuery.of(request, clock), false);
    }

    @PostMapping(path = "/api/v1/logs/failures/search/stats", consumes = "application/json", produces = "application/json")
    public Map<String, Object> failures(@RequestBody LogStatsQuery.Request request) {
        return reader.stats(LogStatsQuery.of(request, clock), true);
    }
}
