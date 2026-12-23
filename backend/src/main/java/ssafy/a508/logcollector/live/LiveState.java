package ssafy.a508.logcollector.live;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import ssafy.a508.logcollector.pipeline.LogEvent;

/**
 * 모든 차량의 처음 상태 + 변환 · 중복 제거 · 순번. 단일 스레드(허브)에서만 호출한다.
 *
 * <p>한 줄의 처리 순서(공통 검증 데이터 {@code live-contract-vectors.json}의 서버 참고 구현 {@code toWire.ts}와 같다):
 * <ol>
 *   <li>같은 원본 줄(identity = device_id · source · offset)이 다시 오면 보내지 않는다(§6-3).</li>
 *   <li>변환({@link LiveNormalizer}). 필수 필드 결함 줄 · 계약에 없는 종류(MOT/HALT)는 <b>보내지 않는다</b>(D4) — 차량이 보낸 줄이므로
 *       무수신 판단용 수신 시각({@code lastEventTime})에는 반영한다.</li>
 *   <li>위치와 무관한 줄 · 위치를 못 만드는 상태 송신(at_point 없음)은 {@code heard}(D4). 차량당 {@code heardInterval}에 1건으로 합친다
 *       (0이면 합치지 않음 — 공통 검증 데이터의 변환 기준선).</li>
 *   <li>D3: 같은 노드 허가 뒤의 옛 대기는 보내지 않는다({@link VehicleState#suppressed}).</li>
 *   <li>보내는 이벤트에만 차량별 seq를 매긴다.</li>
 * </ol>
 *
 * <p>같은 streamId 안에서는 차량을 빼지 않는다(§5-2 8b). 오래 소식 없는 차량도 남겨 두어야 돌아왔을 때 프론트가 빈틈으로 오판해
 * 재동기화를 몰아 하지 않는다. 완전히 지우는 것은 서버 재시작(새 streamId)뿐이다.
 */
public final class LiveState {

    private final LiveNormalizer normalizer;
    private final LiveProperties props;
    private final LinkLengths links;
    private final Map<String, VehicleState> vehicles = new HashMap<>();

    long received;
    long duplicates;
    long invalid;
    /** 보내지 않은 계약 밖 종류(MOT/HALT) */
    long unsupported;
    /** D3로 거른 옛 대기 */
    long suppressedWaits;

    public LiveState(LiveNormalizer normalizer, LiveProperties props) {
        this(normalizer, props, LinkLengths.NONE);
    }

    public LiveState(LiveNormalizer normalizer, LiveProperties props, LinkLengths links) {
        this.normalizer = normalizer;
        this.props = props;
        this.links = links;
    }

    private VehicleState vehicle(String deviceId) {
        return vehicles.computeIfAbsent(deviceId, id -> new VehicleState(id, props.goKeep(), props.dedupeRing(), links));
    }

    /** 이 차량에 지금 heard를 한 건 보낼 차례인가(마지막 전송 뒤 heard 간격이 지났거나, 아직 보낸 적 없음). */
    private boolean heardDue(VehicleState v, long nowMs) {
        long interval = props.heardInterval().toMillis();
        return interval <= 0 || v.lastSentWallMs == Long.MIN_VALUE || nowMs - v.lastSentWallMs >= interval;
    }

    /**
     * 로그 한 줄을 반영한다. 스트림으로 보낼 이벤트가 생기면 돌려주고, 아니면 null(중복 · 결함 · 계약 밖 · D3 · heard 합침 · 무관).
     *
     * @param nowMs 서버 시각(heard 합치기 기준)
     */
    public LiveEvent apply(LogEvent log, long nowMs) {
        received++;
        VehicleState v = vehicle(log.deviceId());
        long t = log.eventTime().toEpochMilli();
        // 중복 · 결함 줄도 수집 서버가 받은 것이다(장비가 보내고 있음) — 위치 처리와 무관하게 먼저 남긴다
        if (log.receivedAt() != null) {
            v.received(log.receivedAt().toEpochMilli());
        }
        if (v.seen(log.source(), log.offset())) {
            duplicates++;
            v.heard(t);
            return null;
        }
        // DSH-524 오류 비율: 줄마다 한 줄(ERROR · FATAL 이면 오류 하나), ingest 수신 요약이면 그 요청에서 요약된 줄 수를 그대로
        int[] counts = normalizer.heardCounts(log.dataJson());
        long countAt = log.receivedAt() != null ? log.receivedAt().toEpochMilli() : nowMs;
        if (counts != null) {
            v.lines.add(countAt, counts[0], counts[1]);
        } else {
            v.lines.add(countAt, 1, LiveNormalizer.isErrorLevel(log.level()) ? 1 : 0);
        }
        // DSH-524 상태 신호(MAIN 상태 변경 · 알람): 차량 상태만 남기고, 화면으로는 다른 무관한 줄과 같이 heard 로 합친다
        LiveNormalizer.StatusSignal signal = normalizer.statusSignal(log.eventGroup(), log.eventName(), log.dataJson());
        if (signal != null) {
            v.signal(signal, t);
        }
        LiveNormalizer.Result r = normalizer.normalize(log.eventGroup(), log.eventName(), log.dataJson());
        switch (r) {
            case LiveNormalizer.Invalid i -> {
                invalid++;
                v.heard(t);
                return null;
            }
            case LiveNormalizer.Event e when !e.body().sendable() -> {
                unsupported++;
                v.heard(t);
                return null;
            }
            case LiveNormalizer.Event e -> {
                if (v.suppressed(e.body(), t)) {
                    suppressedWaits++;
                    v.heard(t);
                    return null;
                }
                LiveEvent out = v.accept(eventId(log), t, log.logType(), e.body());
                v.lastSentWallMs = nowMs;
                return out;
            }
            case LiveNormalizer.Heard h -> {
                return heard(v, t, nowMs, log);
            }
            case LiveNormalizer.Unrelated u -> {
                return heard(v, t, nowMs, log);
            }
        }
    }

    /** 위치 정보 없는 줄: 수신 시각만 반영하고, 마지막 전송 뒤 heard 간격이 지났으면 heard 한 건을 보낸다. */
    private LiveEvent heard(VehicleState v, long t, long nowMs, LogEvent log) {
        v.heard(t);
        if (!heardDue(v, nowMs)) {
            return null;
        }
        LiveEvent e = v.accept(eventId(log), t, log.logType(), LiveBody.Heard.INSTANCE);
        v.lastSentWallMs = nowMs;
        return e;
    }

    static String eventId(LogEvent log) {
        return log.deviceId() + "|" + log.source() + "|" + log.offset();
    }

    /** Snapshot의 vehicles(계약 {@code LiveWireVehicle[]}). 허브 스레드에서 복사해 요청 스레드가 직렬화한다. */
    public List<Map<String, Object>> snapshotVehicles(long serverTime) {
        List<Map<String, Object>> out = new ArrayList<>(vehicles.size());
        long valid = props.commandValid().toMillis();
        for (VehicleState v : vehicles.values()) {
            if (v.seq > 0) {
                out.add(v.snapshot(serverTime, valid));
            }
        }
        return out;
    }

    public int vehicleCount() {
        return vehicles.size();
    }

    /** 차량마다 마지막 수신 · 발생 시각(DSH-505 장비 상태). 허브 스레드에서 복사한다. 아직 모르는 값은 null */
    public List<Receipt> receipts() {
        return receipts(0, 0);
    }

    /**
     * @param nowMs        오류 비율 창의 끝(서버 시각)
     * @param rateWindowMs DSH-524 오류 비율 창(0 이면 세지 않음). 수신 시각 1초 칸으로 센다
     */
    public List<Receipt> receipts(long nowMs, long rateWindowMs) {
        List<Receipt> out = new ArrayList<>(vehicles.size());
        for (VehicleState v : vehicles.values()) {
            int[] c = rateWindowMs > 0 ? v.lines.sum(nowMs, rateWindowMs) : new int[2];
            out.add(new Receipt(v.deviceId, v.lastReceivedAt == Long.MIN_VALUE ? null : v.lastReceivedAt,
                    v.lastEventTime == Long.MIN_VALUE ? null : v.lastEventTime, v.mainState,
                    v.mainStateAt == Long.MIN_VALUE ? null : v.mainStateAt, List.copyOf(v.alarmsRaised), c[0], c[1], v.sectionWaiting(),
                    v.alarms()));
        }
        return out;
    }

    /**
     * 한 차량의 마지막 수신(서버 시계) · 발생(차량 시계) 시각, epoch ms. DSH-524: 마지막 MAIN 상태 · 그 변경 시각(차량 시계) ·
     * 최근 알람 발생 시각들(오래된 순, 최대 16개) · 오류 비율 창 안 줄 수와 ERROR 줄 수 · 구간(통과) 대기 중인지.
     * DSH-527: 최근 알람(코드 · 발생 · 해제, 오래된 순, 최대 32건) — 부품 상태 판정용
     */
    public record Receipt(String deviceId, Long lastReceivedAt, Long lastEventAt, String mainState, Long mainStateAt,
                          List<Long> alarmsRaised, int recentLines, int recentErrorLines, boolean sectionWait, List<LiveAlarm> alarms) {
        public Receipt(String deviceId, Long lastReceivedAt, Long lastEventAt, String mainState, Long mainStateAt,
                       List<Long> alarmsRaised, int recentLines, int recentErrorLines, boolean sectionWait) {
            this(deviceId, lastReceivedAt, lastEventAt, mainState, mainStateAt, alarmsRaised, recentLines, recentErrorLines, sectionWait, List.of());
        }

        public Receipt(String deviceId, Long lastReceivedAt, Long lastEventAt, String mainState, Long mainStateAt,
                       List<Long> alarmsRaised, int recentLines, int recentErrorLines) {
            this(deviceId, lastReceivedAt, lastEventAt, mainState, mainStateAt, alarmsRaised, recentLines, recentErrorLines, false);
        }

        public Receipt(String deviceId, Long lastReceivedAt, Long lastEventAt, String mainState, Long mainStateAt,
                       List<Long> alarmsRaised) {
            this(deviceId, lastReceivedAt, lastEventAt, mainState, mainStateAt, alarmsRaised, 0, 0);
        }

        public Receipt(String deviceId, Long lastReceivedAt, Long lastEventAt) {
            this(deviceId, lastReceivedAt, lastEventAt, null, null, List.of());
        }
    }
}
