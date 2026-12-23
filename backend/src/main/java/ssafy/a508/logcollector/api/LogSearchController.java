package ssafy.a508.logcollector.api;

import java.time.Clock;
import java.time.Instant;
import java.util.List;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import ssafy.a508.logcollector.role.ApiRole;
import ssafy.a508.logcollector.store.LogSearchReader;
import ssafy.a508.logcollector.store.LogSearchReader.Context;
import ssafy.a508.logcollector.store.LogSearchReader.Detail;
import ssafy.a508.logcollector.store.LogSearchReader.ListItem;
import ssafy.a508.logcollector.store.LogSearchReader.Page;

/**
 * DSH-503 조건 목록. 고른 장비(비우면 전체 차량)의 로그를 한 시간축에 최신순(기본)으로 보여 주고, nextCursor로 다음 페이지를 읽는다.
 * 같은 조건으로 nextCursor만 붙여 다시 부르면 빠짐 · 겹침 없이 이어진다. 건수는 주지 않는다(count는 이번 응답의 행 수).
 * page 번호 방식(totalCount · totalPages · asOf)은 없앴다(DSH-501): page · asOf를 보내면 400이다.
 * 목록에서 한 줄을 고르면 /context로 그 줄의 원문과 같은 장비의 앞뒤 로그를 본다.
 */
@RestController
@ApiRole
@RequestMapping("/api/v1/logs")
public class LogSearchController {

    private final LogSearchReader reader;
    private final Clock clock;

    public LogSearchController(LogSearchReader reader, Clock clock) {
        this.reader = reader;
        this.clock = clock;
    }

    @GetMapping("/search")
    public SearchPage search(@RequestParam(required = false) List<String> deviceIds,
                             @RequestParam(required = false) String from,
                             @RequestParam(required = false) String to,
                             @RequestParam(required = false) List<String> logFamilies,
                             @RequestParam(required = false) List<String> logTypes,
                             @RequestParam(required = false) List<String> levels,
                             @RequestParam(required = false) String order,
                             @RequestParam(required = false) String limit,
                             @RequestParam(required = false) String cursor,
                             @RequestParam(required = false) String page,
                             @RequestParam(required = false) String asOf) {
        LogSearch q = LogSearch.of(deviceIds, from, to, logFamilies, logTypes, levels, order, limit, cursor,
                page, asOf);
        Page result = reader.search(q.criteria());
        String next = result.next() == null ? null : SearchCursor.encode(q.descending(), result.next());
        return new SearchPage(q.deviceIds(), q.from(), q.to(), q.descending() ? "desc" : "asc", q.limit(),
                result.items().size(), result.items(), next);
    }

    @GetMapping("/context")
    public ContextView context(@RequestParam(required = false) String deviceId,
                               @RequestParam(required = false) String source,
                               @RequestParam(required = false) String offset,
                               @RequestParam(required = false) String before,
                               @RequestParam(required = false) String after) {
        LogContextQuery q = LogContextQuery.of(deviceId, source, offset, before, after);
        Context c = reader.context(q.deviceId(), q.source(), q.offset(), q.before(), q.after(), LogContextQuery.WINDOW);
        if (c == null) {
            throw new LogNotFoundException("no stored log at this deviceId, source and offset");
        }
        return new ContextView(AnchorView.of(c.anchor()), c.before(), c.after(), c.moreBefore(), c.moreAfter());
    }

    /**
     * nextCursor가 null이면 마지막 페이지. deviceIds가 비어 있으면 전체 차량 조회다.
     */
    public record SearchPage(List<String> deviceIds, Instant from, Instant to, String order, int limit, int count,
                             List<ListItem> items, String nextCursor) {
    }

    /** before · after 모두 시간순. more*가 true면 ±24시간 안에 더 있다(가장 끝 줄로 다시 부르면 이어진다). */
    public record ContextView(AnchorView anchor, List<ListItem> before, List<ListItem> after, boolean moreBefore,
                              boolean moreAfter) {
    }

    /** 고른 줄. 목록 필드에 수집 · 수신 · 저장 시각과 data · 원문을 더한다. */
    public record AnchorView(String deviceId, String source, long offset, Instant eventTime, String eventTimeSource,
                             String logFamily, String logType, String level, String eventGroup, String eventName,
                             String parseStatus, String parseError, String summary, Instant collectedAt,
                             Instant receivedAt, Instant storedAt, String dataJson, String raw) {

        static AnchorView of(Detail d) {
            ListItem i = d.item();
            return new AnchorView(i.deviceId(), i.source(), i.offset(), i.eventTime(), i.eventTimeSource(),
                    i.logFamily(), i.logType(), i.level(), i.eventGroup(), i.eventName(), i.parseStatus(),
                    i.parseError(), i.summary(), d.collectedAt(), d.receivedAt(), d.storedAt(), d.dataJson(), d.raw());
        }
    }
}
