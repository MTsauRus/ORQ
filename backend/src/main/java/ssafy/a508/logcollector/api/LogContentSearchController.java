package ssafy.a508.logcollector.api;

import java.time.Clock;
import java.time.Instant;
import java.util.List;

import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ssafy.a508.logcollector.role.ApiRole;
import ssafy.a508.logcollector.store.LogReader.StoredLog;
import ssafy.a508.logcollector.store.LogContentSearchReader;

/** DSH-511 JSON 문자열 값·필드 조건 검색. GET 조건 목록·앞뒤 조회와 별도로 POST 검색 계약을 제공한다. */
@RestController
@ApiRole
public class LogContentSearchController {
    private final LogContentSearchReader reader;
    private final LogCursorCodec cursors;
    private final Clock clock;

    public LogContentSearchController(LogContentSearchReader reader, LogCursorCodec cursors, Clock clock) {
        this.reader = reader;
        this.cursors = cursors;
        this.clock = clock;
    }

    @PostMapping(path = "/api/v1/logs/search/legacy", consumes = "application/json", produces = "application/json")
    public SearchPage<StoredLog> search(@RequestBody LogSearchQuery.Request request) {
        LogSearchQuery q = LogSearchQuery.of(request, clock);
        var cursor = cursors.decode(q);
        List<StoredLog> found = reader.search(q, cursor);
        boolean more = found.size() > q.limit();
        List<StoredLog> items = more ? List.copyOf(found.subList(0, q.limit())) : found;
        return new SearchPage<>(q.from(), q.to(), q.limit(), items.size(), items,
                more ? cursors.encode(q, items.getLast()) : null);
    }

    public record SearchPage<T>(Instant from, Instant to, int limit, int count, List<T> items, String nextCursor) { }
}
