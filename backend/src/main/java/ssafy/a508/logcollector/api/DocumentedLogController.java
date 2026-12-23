package ssafy.a508.logcollector.api;

import java.time.Clock;
import java.time.temporal.ChronoUnit;
import java.util.Map;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import ssafy.a508.logcollector.cache.QueryCache;
import ssafy.a508.logcollector.role.ApiRole;
import ssafy.a508.logcollector.store.DocumentedLogReader;

@RestController
@ApiRole
public class DocumentedLogController {
    private final DocumentedLogReader reader;
    private final Clock clock;
    private final LogSearchCache searches;
    public DocumentedLogController(DocumentedLogReader reader, Clock clock, QueryCache cache) {
        this.reader = reader; this.clock = clock; this.searches = new LogSearchCache(cache, reader);
    }

    // DSH-530: 검색은 1초 캐시(동시 실행 상한 앞). to 가 없으면 지금 시각을 초로 내려 같은 초의 요청이 키를 나눈다.

    @PostMapping(path = "/api/v1/logs/search", consumes = "application/json", produces = "application/json")
    public DocumentedLogReader.Page search(@RequestBody DocumentedLogQuery.Request request) {
        return searches.search(DocumentedLogQuery.of(request, clock, ChronoUnit.SECONDS), false);
    }
    @PostMapping(path = "/api/v1/logs/failures/search", consumes = "application/json", produces = "application/json")
    public DocumentedLogReader.Page failures(@RequestBody DocumentedLogQuery.Request request) {
        return searches.search(DocumentedLogQuery.of(request, clock, ChronoUnit.SECONDS), true);
    }
    @GetMapping(path = "/api/v1/logs/detail", produces = "application/json")
    public Map<String, Object> detail(@RequestParam String device_id, @RequestParam String source, @RequestParam String offset,
                                     @RequestParam(required = false) String storage_status) {
        if (storage_status != null && !java.util.Set.of("stored", "failed").contains(storage_status))
            throw new BadQueryException("storage_status must be stored or failed");
        var identity = LogContextQuery.of(device_id, source, offset, "0", "0");
        return reader.detail(identity.deviceId(), identity.source(), identity.offset(), storage_status);
    }
}
