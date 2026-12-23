package ssafy.a508.logcollector.live;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 차량 하나의 "처음 상태"(Snapshot용)와 차량별 순번. 허브 스레드에서만 쓴다.
 *
 * <p>Snapshot {@code events}에 넣는 것(§3-4): ① 마지막 status ② 그 뒤에 온 위치 관측(through · arrival · at-node) 마지막 1건
 * ③ 열린 pass-wait ④ 아직 쓰지 않은 분기의 go(최근 N건 · 유효 기간 안) ⑤ 마지막 path(유효 기간 안). 발생 시각 · seq 순으로 낸다.
 * 대기를 닫고 go를 지우는 기준은 프론트 계산기({@code live.ts})와 같아야 한다 — 이미 닫힌 대기를 넣으면 프론트가 다시 닫을 근거가 없고,
 * 분기 노드의 go를 미리 지우면 차량이 노드에서 멈춰 보인다.
 *
 * <p>계약 v0.3 검토 초안 반영(서버 담당 수락, 2026-11-02):
 * <ul>
 *   <li><b>D1</b> 출발 노드 X의 go는 차량이 X에서 <b>나갈 때만</b> 지운다 — {@code through.fromNode = X}, 또는 상태 송신이 X에서 나가는
 *       링크 위 자리({@code nextNode ≠ curNode = X}, {@code 0 ≤ remainMm ≤ 그 링크 길이}). 맵이 없으면 길이 확인 없이 "remainMm가 있으면"
 *       ({@link LinkLengths}). 도착 · 노드 위 상태 송신으로는 지우지 않는다.</li>
 *   <li><b>D3</b> 같은 노드 pass-ok 뒤, 그 허가보다 발생 시각이 이르거나 같은 pass-wait(재전송 · 정렬 지연)는 보내지 않는다
 *       ({@link #suppressed}). 허가보다 늦은 대기는 새 대기로 보낸다. 그 노드에 닿거나 지나면(through.toNode · arrival · at-node ·
 *       status.curNode) 허가 기억을 지운다.</li>
 * </ul>
 */
final class VehicleState {

    private static final Comparator<LiveEvent> BY_TIME_SEQ =
            Comparator.comparingLong(LiveEvent::eventTime).thenComparingLong(LiveEvent::seq);

    final String deviceId;
    private final int goKeep;
    private final LiveDedup dedup;
    private final LinkLengths links;

    long seq;
    /** 이 차량의 마지막 로그 발생 시각(heard · 보내지 않은 줄 포함). 무수신 판단용 */
    long lastEventTime = Long.MIN_VALUE;
    /** 마지막으로 이벤트(heard 포함)를 내보낸 서버 시각(wall clock ms). heard 합치기 기준 */
    long lastSentWallMs = Long.MIN_VALUE;
    /** 이 차량 로그를 수집 서버가 마지막으로 받은 시각(봉투의 received_at, 서버 시계). DSH-505 무수신 판정용 */
    long lastReceivedAt = Long.MIN_VALUE;
    /** DSH-524 마지막 MAIN 시퀀스 상태와 그 변경 발생 시각(모르면 null · MIN_VALUE) */
    String mainState;
    long mainStateAt = Long.MIN_VALUE;
    /** DSH-524 최근 알람 발생 시각(오래된 순, 최대 ALARM_KEEP 개) — 반복 알람 판정용 */
    final java.util.ArrayDeque<Long> alarmsRaised = new java.util.ArrayDeque<>(4);
    static final int ALARM_KEEP = 16;
    /** DSH-527 최근 알람(코드 · 발생 · 해제, 오래된 순, 최대 ALARM_LOG_KEEP 건) — 부품 상태 판정용. 넘치면 해제된 것부터 버린다 */
    private final java.util.ArrayDeque<AlarmEntry> alarmLog = new java.util.ArrayDeque<>(4);
    static final int ALARM_LOG_KEEP = 32;
    /** DSH-524 최근 줄 수 · ERROR 줄 수(수신 시각 1초 칸) — 오류 비율 판정용 */
    final LineCounts lines = new LineCounts();

    private LiveEvent lastStatus;
    private LiveEvent lastPos;
    private LiveEvent openWait;
    private LiveEvent lastPath;
    /** 출발 노드 → go. 삽입 순서 = 오래된 순(프론트 goNext와 같은 교체 규칙) */
    private final LinkedHashMap<Integer, LiveEvent> goByFrom = new LinkedHashMap<>();
    /** D3: 노드 → 마지막으로 보낸 pass-ok의 발생 시각. 그 노드에 닿거나 지나면 지운다 */
    private final Map<Integer, Long> passOkAt = new HashMap<>(4);

    VehicleState(String deviceId, int goKeep, int dedupeRing, LinkLengths links) {
        this.deviceId = deviceId;
        this.goKeep = goKeep;
        this.dedup = new LiveDedup(dedupeRing);
        this.links = links;
    }

    boolean seen(String source, long offset) {
        return dedup.seen(source, offset);
    }

    void heard(long eventTime) {
        if (eventTime > lastEventTime) {
            lastEventTime = eventTime;
        }
    }

    /** DSH-524 상태 신호 반영. 늦게 온 옛 MAIN 변경은 더 늦은 상태를 덮지 않는다 */
    void signal(LiveNormalizer.StatusSignal s, long eventTime) {
        switch (s) {
            case LiveNormalizer.MainState m -> {
                if (eventTime >= mainStateAt) {
                    mainState = m.state();
                    mainStateAt = eventTime;
                }
            }
            case LiveNormalizer.AlarmRaised a -> {
                alarmsRaised.addLast(eventTime);
                while (alarmsRaised.size() > ALARM_KEEP) {
                    alarmsRaised.removeFirst();
                }
                if (a.code() != null) {
                    raiseAlarm(a.code(), eventTime);
                }
            }
            case LiveNormalizer.AlarmCleared c -> {
                // 관제 상태는 해제를 MAIN 상태(STOP → READY)로 본다. DSH-527 부품 상태는 같은 코드의 발생을 닫는다
                if (c.code() != null) {
                    clearAlarm(c.code(), eventTime);
                }
            }
        }
    }

    /** DSH-527 같은 코드가 이미 열려 있으면(재발생 · 해제 유실 뒤 재발생) 새로 열지 않고 발생 시각만 늦춘다 */
    private void raiseAlarm(String code, long eventTime) {
        for (AlarmEntry e : alarmLog) {
            if (e.clearedAt == null && e.code.equals(code)) {
                if (eventTime > e.raisedAt) {
                    e.raisedAt = eventTime;
                }
                return;
            }
        }
        alarmLog.addLast(new AlarmEntry(code, eventTime));
        if (alarmLog.size() > ALARM_LOG_KEEP) {
            AlarmEntry drop = null;
            for (AlarmEntry e : alarmLog) {
                if (e.clearedAt != null) {
                    drop = e;
                    break;
                }
            }
            alarmLog.remove(drop != null ? drop : alarmLog.peekFirst());
        }
    }

    /** DSH-527 같은 코드의 열린 발생을 닫는다. 발생보다 이른 해제(늦게 온 옛 줄)는 무시 */
    private void clearAlarm(String code, long eventTime) {
        for (java.util.Iterator<AlarmEntry> it = alarmLog.descendingIterator(); it.hasNext(); ) {
            AlarmEntry e = it.next();
            if (e.clearedAt == null && e.code.equals(code)) {
                if (eventTime >= e.raisedAt) {
                    e.clearedAt = eventTime;
                }
                return;
            }
        }
    }

    /** DSH-527 최근 알람 복사(오래된 순) */
    List<LiveAlarm> alarms() {
        List<LiveAlarm> out = new ArrayList<>(alarmLog.size());
        for (AlarmEntry e : alarmLog) {
            out.add(new LiveAlarm(e.code, e.raisedAt, e.clearedAt));
        }
        return out;
    }

    private static final class AlarmEntry {
        final String code;
        long raisedAt;
        Long clearedAt;

        AlarmEntry(String code, long raisedAt) {
            this.code = code;
            this.raisedAt = raisedAt;
        }
    }

    void received(long receivedAt) {
        if (receivedAt > lastReceivedAt) {
            lastReceivedAt = receivedAt;
        }
    }

    /** D3: 이 이벤트를 보내지 않아야 하는가(같은 노드 허가 이후의 옛 대기). */
    boolean suppressed(LiveBody body, long eventTime) {
        if (body instanceof LiveBody.PassWait w) {
            Long ok = passOkAt.get(w.node());
            return ok != null && eventTime <= ok;
        }
        return false;
    }

    /** 다음 순번을 붙여 이벤트를 만들고 처음 상태를 갱신한다. */
    LiveEvent accept(String eventId, long eventTime, String source, LiveBody body) {
        LiveEvent e = new LiveEvent(eventId, deviceId, ++seq, eventTime, source, body);
        heard(eventTime);
        switch (body) {
            case LiveBody.Status s -> {
                lastStatus = e;
                lastPos = null;
                // D1: X에서 나가는 링크 위 자리일 때만 X의 go를 지운다
                if (onLinkFromCur(s)) {
                    goByFrom.remove(s.curNode());
                }
                // 노드 위든 그 노드에서 나가는 링크 위든 curNode에 닿은 것(계산기 reached)
                closeWaitIf(s.curNode());
                passOkAt.remove(s.curNode());
            }
            case LiveBody.Through t -> {
                lastPos = e;
                goByFrom.remove(t.fromNode());
                closeWaitIf(t.toNode());
                closeWaitIf(t.fromNode());
                passOkAt.remove(t.toNode());
            }
            case LiveBody.Arrival a -> {
                lastPos = e;
                closeWaitIf(a.node());
                passOkAt.remove(a.node());
            }
            case LiveBody.AtNode n -> {
                lastPos = e;
                closeWaitIf(n.node());
                passOkAt.remove(n.node());
            }
            case LiveBody.PassWait w -> openWait = e;
            case LiveBody.PassOk ok -> {
                passOkAt.put(ok.node(), eventTime);
                if (openWait != null && ((LiveBody.PassWait) openWait.body()).node() == ok.node()) {
                    openWait = null;
                }
            }
            case LiveBody.Go g -> {
                goByFrom.remove(g.fromNode());
                goByFrom.put(g.fromNode(), e);
                if (goByFrom.size() > goKeep) {
                    Iterator<Integer> it = goByFrom.keySet().iterator();
                    it.next();
                    it.remove();
                }
            }
            case LiveBody.Path p -> lastPath = e;
            case LiveBody.Pause p -> {
                // 보내지 않는 종류(sendable=false)는 여기 오지 않는다
            }
            case LiveBody.Heard h -> {
                // 수신 기록만
            }
            case LiveBody.Hoist h -> {
                // 이재 호이스트: 상태(Snapshot)에 남기지 않고 Delta 로만 넘긴다(지나간 진행은 다시 그릴 필요가 없다)
            }
        }
        return e;
    }

    /**
     * D1: 상태 송신이 curNode에서 나가는 링크 위 자리인가(프론트 placeOf와 같은 기준). 맵이 없으면 길이 확인 없이 remainMm만 본다.
     */
    private boolean onLinkFromCur(LiveBody.Status s) {
        Integer next = s.nextNode();
        Double remain = s.remainMm();
        if (next == null || next == s.curNode() || remain == null || remain < 0) {
            return false;
        }
        if (!links.available()) {
            return true;
        }
        int len = links.lengthMm(s.curNode(), next);
        return len >= 0 && remain <= len;
    }

    /** DSH-524 구간(통과) 대기 중: 통과 대기가 열려 있고 그 노드의 통과 허락 · 도착 · 노드 도달로 아직 닫히지 않음(지도의 노란 '구간 대기'와 같은 근거) */
    boolean sectionWaiting() {
        return openWait != null;
    }

    private void closeWaitIf(int node) {
        if (openWait != null && ((LiveBody.PassWait) openWait.body()).node() == node) {
            openWait = null;
        }
    }

    /** Snapshot 한 차량 분(계약 {@code LiveWireVehicle}). 유효 기간 밖의 go · path는 뺀다. 이벤트는 발생 시각 · seq 순. */
    Map<String, Object> snapshot(long serverTime, long commandValidMs) {
        List<LiveEvent> picked = new ArrayList<>(goByFrom.size() + 4);
        for (LiveEvent g : goByFrom.values()) {
            if (serverTime - g.eventTime() <= commandValidMs) {
                picked.add(g);
            }
        }
        if (lastPath != null && serverTime - lastPath.eventTime() <= commandValidMs) {
            picked.add(lastPath);
        }
        if (lastStatus != null) {
            picked.add(lastStatus);
        }
        if (lastPos != null) {
            picked.add(lastPos);
        }
        if (openWait != null) {
            picked.add(openWait);
        }
        picked.sort(BY_TIME_SEQ);
        List<Map<String, Object>> events = new ArrayList<>(picked.size());
        for (LiveEvent e : picked) {
            events.add(e.wire());
        }
        Map<String, Object> out = new LinkedHashMap<>(6);
        out.put("deviceId", deviceId);
        out.put("seq", seq);
        out.put("lastEventTime", lastEventTime == Long.MIN_VALUE ? 0L : lastEventTime);
        out.put("events", events);
        return out;
    }
}
