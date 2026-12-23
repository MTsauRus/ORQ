package ssafy.a508.logcollector.live;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 스트림 · Snapshot에 실리는 이벤트 한 건(계약 v0.2 {@code LiveWireEvent}).
 *
 * @param eventId   원본 identity {@code device_id|source|offset}(Q8). 같은 원본 줄이면 항상 같은 값. 프론트는 진단용
 * @param deviceId  차량 ID(로그 device_id)
 * @param seq       차량별 순번. streamId 안에서 1부터 빈틈없이 +1 — 서버가 걸러서 보내는 이벤트 기준
 * @param eventTime 로그 발생 시각(UTC epoch ms). 수집 · 저장 시각이 아니다
 * @param source    원본 로그 종류(log_type: SIDEA · SIDEB …)
 * @param body      종류별 필드
 */
public record LiveEvent(String eventId, String deviceId, long seq, long eventTime, String source, LiveBody body) {

    public String kind() {
        return body.kind();
    }

    /** 전송 JSON 모양(필드 순서 고정, null 포함). */
    public Map<String, Object> wire() {
        Map<String, Object> out = new LinkedHashMap<>(16);
        out.put("eventId", eventId);
        out.put("deviceId", deviceId);
        out.put("seq", seq);
        out.put("eventTime", eventTime);
        out.put("source", source);
        out.put("kind", body.kind());
        body.writeTo(out);
        return out;
    }
}
