package ssafy.a508.logcollector.live;

import java.time.Clock;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import ssafy.a508.logcollector.map.MapService;
import ssafy.a508.logcollector.map.MapUnavailableException;
import ssafy.a508.logcollector.map.RailMap;

/**
 * api 역할의 레일 맵(DSH-514 {@link MapService})에서 링크 길이를 읽는다. {@code MapService.current()}는 파일 상태를 확인하므로
 * 매번 부르지 않고 {@code refresh}마다 한 번만 확인해 표를 다시 만든다(맵 객체가 같으면 그대로). 맵이 설정되지 않았거나 읽을 수 없으면
 * {@link #available()} false — 대안 규칙을 쓴다. 허브 스레드 하나에서만 부른다(동기화 없음).
 *
 * <p>처음 확인 · 맵 파일이 바뀐 직후에는 변환(수 초 이내)이 허브 스레드에서 일어난다 — 그동안 Delta가 늦게 나간다.
 */
final class MapLinkLengths implements LinkLengths {

    private static final Logger log = LoggerFactory.getLogger(MapLinkLengths.class);

    private final MapService maps;
    private final Clock clock;
    private final long refreshMs;
    private long checkedAt = Long.MIN_VALUE;
    private RailMap source;
    private Map<Long, Integer> lengths;
    private String lastProblem;

    MapLinkLengths(MapService maps, Clock clock, Duration refresh) {
        this.maps = maps;
        this.clock = clock;
        this.refreshMs = refresh.toMillis();
    }

    @Override
    public boolean available() {
        refreshIfDue();
        return lengths != null;
    }

    @Override
    public int lengthMm(int from, int to) {
        Map<Long, Integer> l = lengths;
        if (l == null) {
            return -1;
        }
        Integer v = l.get(LinkLengths.key(from, to));
        return v == null ? -1 : v;
    }

    private void refreshIfDue() {
        long now = clock.millis();
        if (checkedAt != Long.MIN_VALUE && now - checkedAt < refreshMs) {
            return;
        }
        checkedAt = now;
        try {
            RailMap map = maps.current();
            if (map != source) {
                Map<Long, Integer> next = new HashMap<>(map.links().size() * 2);
                for (RailMap.Link l : map.links()) {
                    next.put(LinkLengths.key(l.from(), l.to()), l.length());
                }
                source = map;
                lengths = next;
                log.info("live: rail map link lengths loaded ({} links) — D1 rule uses link length", next.size());
            }
            lastProblem = null;
        } catch (RuntimeException e) {
            String problem = e instanceof MapUnavailableException m ? m.code() : e.getClass().getSimpleName();
            if (!problem.equals(lastProblem)) {
                log.warn("live: rail map not available ({}) — D1 falls back to 'remainMm present'", problem);
            }
            lastProblem = problem;
            source = null;
            lengths = null;
        }
    }
}
