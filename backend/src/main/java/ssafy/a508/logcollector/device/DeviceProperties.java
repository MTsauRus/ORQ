package ssafy.a508.logcollector.device;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * DSH-505 장비 상태 판정 설정({@code oht.devices.*}). 기본값은 착수 계획의 제안값이며 시험 뒤 조정한다.
 *
 * @param silent        마지막 수신 뒤 이 시간이 지나면 무수신(주기 로그 최대 간격 2초 · 수집 묶음 1초보다 넉넉하게)
 * @param storeLagHold  수신과 저장 워터마크의 차이가 이보다 크면 저장 지연(화면 띠). 실시간이 꺼졌으면 판정 보류
 * @param errorWindow   최근 오류 수를 세는 창
 * @param storeWindow   저장 쪽 마지막 시각을 읽는 창(이 창에 줄이 없으면 저장이 그만큼 멈춘 것으로 본다)
 * @param cacheTtl      같은 결과를 다시 쓰는 시간 — 여러 화면이 동시에 불러도 DB 조회는 한 번
 * @param alarmWindow   DSH-524 반복 알람을 세는 창(이 안에 repeatAlarms 번 이상 알람이 나면 주의)
 * @param repeatAlarms  DSH-524 반복 알람으로 보는 횟수
 * @param readyIdleAfter DSH-524 MAIN 상태 READY 로 이만큼 머물면 대기(명령 기다림). 작업 사이 짧은 READY 는 빼려고
 * @param errorRateWindow DSH-524 오류 비율을 세는 창(수신 시각 1초 칸, 최대 60초)
 * @param errorRate      DSH-524 이 창 안 ERROR · FATAL 줄 비율이 이 값 이상이면 이상
 * @param errorRateMinLines DSH-524 창 안 줄이 이보다 적으면 비율을 보지 않는다(받은 줄이 적을 때 한두 줄로 튀지 않게)
 * @param activeWindow   DSH-524 마지막 수신이 이보다 오래된 장비(수신 기록이 없는 장비 포함)는 목록 · 건수에서 뺀다 — 시험이 끝나 아무것도
 *                       받지 않는데 전체 차량이 그대로 남고 모두 무수신(이상)으로 세지 않게. silent 보다 길어야 한다
 */
@ConfigurationProperties("oht.devices")
public record DeviceProperties(
        @DefaultValue("10s") Duration silent,
        @DefaultValue("30s") Duration storeLagHold,
        @DefaultValue("15m") Duration errorWindow,
        @DefaultValue("5m") Duration storeWindow,
        @DefaultValue("2s") Duration cacheTtl,
        @DefaultValue("30m") Duration alarmWindow,
        @DefaultValue("2") int repeatAlarms,
        @DefaultValue("5s") Duration readyIdleAfter,
        @DefaultValue("30s") Duration errorRateWindow,
        @DefaultValue("0.002") double errorRate,
        @DefaultValue("100") int errorRateMinLines,
        @DefaultValue("5m") Duration activeWindow) {

    public DeviceProperties {
        require(silent.isPositive(), "silent must be positive");
        require(storeLagHold.isPositive(), "store-lag-hold must be positive");
        require(errorWindow.isPositive(), "error-window must be positive");
        require(storeWindow.isPositive(), "store-window must be positive");
        require(!cacheTtl.isNegative(), "cache-ttl must not be negative");
        require(alarmWindow.isPositive(), "alarm-window must be positive");
        require(repeatAlarms >= 1, "repeat-alarms must be at least 1");
        require(!readyIdleAfter.isNegative(), "ready-idle-after must not be negative");
        require(errorRateWindow.isPositive() && errorRateWindow.toSeconds() <= 60, "error-rate-window must be 1s..60s");
        require(errorRate > 0 && errorRate <= 1, "error-rate must be in (0, 1]");
        require(errorRateMinLines >= 1, "error-rate-min-lines must be at least 1");
        require(activeWindow.compareTo(silent) > 0, "active-window must be longer than silent");
    }

    private static void require(boolean ok, String message) {
        if (!ok) {
            throw new IllegalArgumentException("oht.devices." + message);
        }
    }
}
