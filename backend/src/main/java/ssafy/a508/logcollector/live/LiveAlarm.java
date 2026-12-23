package ssafy.a508.logcollector.live;

/**
 * DSH-527 차량 하나의 알람 한 건(ALM/ALARM 발생 · 해제 짝). 시각은 로그 발생 시각(차량 시계) epoch ms.
 *
 * @param code      알람 코드(로그 data.code, 숫자를 문자열로)
 * @param raisedAt  발생 시각
 * @param clearedAt 해제 시각(아직 해제 전이면 null)
 */
public record LiveAlarm(String code, long raisedAt, Long clearedAt) {

    public boolean active() {
        return clearedAt == null;
    }

    /** 마지막으로 바뀐 시각(해제됐으면 해제 시각) */
    public long lastChangedAt() {
        return clearedAt == null ? raisedAt : clearedAt;
    }
}
