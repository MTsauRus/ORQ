package ssafy.a508.logcollector.device;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

import ssafy.a508.logcollector.cache.CacheType;
import ssafy.a508.logcollector.cache.InMemoryQueryCache;
import ssafy.a508.logcollector.cache.QueryCache;
import ssafy.a508.logcollector.live.LiveHub;
import ssafy.a508.logcollector.live.LiveState;
import ssafy.a508.logcollector.live.LiveUnavailableException;
import ssafy.a508.logcollector.store.DeviceStatusReader;
import ssafy.a508.logcollector.store.StoreException;

/**
 * DSH-505 장비 상태. 실시간 허브의 차량별 수신과 저장 쪽 최근 값 · 오류 수를 장비 ID로 합쳐 {@link DeviceStatusJudge}로 판정한다.
 * 결과는 {@code cacheTtl} 동안 다시 쓴다 — 상단 현황(모든 화면)과 기기 상태 표가 함께 불러도 DB 조회는 한 번.
 * DB 조회가 실패({@link StoreException})해도 실패한 때부터 {@code cacheTtl} 동안은 같은 실패를 돌려준다(폴링마다 막힌 DB를
 * 다시 두드리지 않게). StoreException은 스택 · suppressed를 남기지 않아 같은 인스턴스를 다시 던져도 된다.
 * 실시간 허브를 읽지 못하면 API 전체를 실패시키지 않고 저장 기준으로 판정한다.
 *
 * <p>DSH-530 캐시는 공용 {@link QueryCache}(키 {@value #CACHE_KEY})에 둔다. 판정과 그때의 실시간 기록을 한 {@link Snapshot}으로 담아
 * 부품 상태가 늘 같은 시점을 본다. 동시에 부르면 조회는 한 번만 하고 나머지는 그 결과를 기다린다(이전의 synchronized 대신).
 */
public class DeviceStatusService {

    private static final Logger log = LoggerFactory.getLogger(DeviceStatusService.class);

    private final LiveHub hub;
    private final DeviceStatusReader reader;
    private final DeviceProperties props;
    private final Clock clock;
    private final QueryCache cache;

    /** 캐시 키(조회가 하나뿐이라 파라미터 없음). 앞부분 devices 가 캐시 지표의 cache 태그 */
    static final String CACHE_KEY = "devices|status";
    private static final CacheType<Snapshot> SNAPSHOT = CacheType.of(Snapshot.class);

    /**
     * 캐시에 담는 한 시점.
     *
     * @param report 장비 상태 판정
     * @param live   DSH-527 그 판정에 쓴 실시간 차량 기록(장비 ID → 기록) — 부품 상태가 같은 시점을 본다
     */
    record Snapshot(DeviceStatusJudge.Report report, Map<String, LiveState.Receipt> live) {
    }

    /** 이 서비스만 쓰는 메모리 캐시로 만든다(단위 시험용). 운영 구성({@link DeviceConfig})은 공용 {@link QueryCache}를 넘긴다. */
    public DeviceStatusService(LiveHub hub, DeviceStatusReader reader, DeviceProperties props, Clock clock) {
        this(hub, reader, props, clock, new InMemoryQueryCache(clock, 1, new SimpleMeterRegistry()));
    }

    public DeviceStatusService(LiveHub hub, DeviceStatusReader reader, DeviceProperties props, Clock clock, QueryCache cache) {
        this.hub = hub;
        this.reader = reader;
        this.props = props;
        this.clock = clock;
        this.cache = cache;
    }

    public DeviceStatusJudge.Report report() {
        return snapshot().report();
    }

    /** 성공은 조회를 시작한 때부터, StoreException 은 실패한 때부터 cacheTtl 동안 다시 쓴다(느리게 실패해도 바로 다시 부르지 않게) */
    private Snapshot snapshot() {
        return cache.get(CACHE_KEY, props.cacheTtl(), SNAPSHOT, this::build, e -> e instanceof StoreException);
    }

    private Snapshot build() {
        Instant now = clock.instant();
        LiveHub.Receipts live;
        boolean liveUnreadable = false;
        try {
            live = hub.receipts(props.errorRateWindow().toMillis());
        } catch (LiveUnavailableException e) {
            log.warn("device status: live receipts unavailable ({}); judging from store", e.getMessage());
            live = new LiveHub.Receipts(LiveHub.Source.DOWN, now.toEpochMilli(), List.of());
            liveUnreadable = true;
        }
        Map<String, DeviceStatusReader.Latest> stored = reader.latest(now.minus(props.storeWindow()));
        Map<String, Long> errors = reader.errors(now.minus(props.errorWindow()));

        Set<String> seen = new HashSet<>();
        List<DeviceStatusJudge.Input> inputs = new ArrayList<>();
        Map<String, LiveState.Receipt> byId = new java.util.HashMap<>(live.vehicles().size() * 2);
        for (LiveState.Receipt r : live.vehicles()) {
            seen.add(r.deviceId());
            byId.put(r.deviceId(), r);
            inputs.add(input(r.deviceId(), r, stored.get(r.deviceId()), errors, now));
        }
        // 실시간에 없는 장비(재생 창보다 오래 조용했거나 실시간이 꺼짐)도 저장 · 오류에 있으면 넣는다
        for (String id : stored.keySet()) {
            if (seen.add(id)) {
                inputs.add(input(id, null, stored.get(id), errors, now));
            }
        }
        for (String id : errors.keySet()) {
            if (seen.add(id)) {
                inputs.add(input(id, null, null, errors, now));
            }
        }
        return new Snapshot(DeviceStatusJudge.judge(live.source(), liveUnreadable, now.toEpochMilli(), inputs, props), byId);
    }

    /**
     * DSH-527 기기 한 대의 부품 상태. 장비 상태와 같은 캐시 시점(report)의 판정 · 실시간 기록으로 정한다 — 상단 현황과 어긋나지 않게.
     * 저장 조회 실패는 장비 상태와 같이 StoreException.
     */
    public PartStatusJudge.Result parts(String deviceId) {
        Snapshot s = snapshot();
        DeviceStatusJudge.Report r = s.report();
        return PartStatusJudge.judge(deviceId, r, s.live().get(deviceId), r.asOf().toEpochMilli(), props.alarmWindow());
    }

    private DeviceStatusJudge.Input input(String id, LiveState.Receipt live, DeviceStatusReader.Latest store,
                                          Map<String, Long> errors, Instant now) {
        // DSH-524 반복 알람: 실시간이 아는 최근 알람 발생 시각 중 alarmWindow 안(차량 시계 기준)
        long since = now.minus(props.alarmWindow()).toEpochMilli();
        int recentAlarms = live == null ? 0 : (int) live.alarmsRaised().stream().filter(t -> t >= since).count();
        return new DeviceStatusJudge.Input(id,
                live == null ? null : live.lastReceivedAt(),
                live == null ? null : live.lastEventAt(),
                store == null ? null : store.receivedAt(),
                store == null ? null : store.storedAt(),
                store == null ? null : store.eventAt(),
                errors.getOrDefault(id, 0L),
                store == null ? null : store.lastLevel(),
                live == null ? null : live.mainState(),
                live == null ? null : live.mainStateAt(),
                recentAlarms,
                live == null ? 0 : live.recentLines(),
                live == null ? 0 : live.recentErrorLines(),
                live != null && live.sectionWait());
    }
}
