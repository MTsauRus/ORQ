package ssafy.a508.logcollector.device;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;

import ssafy.a508.logcollector.live.LiveHub;

/**
 * DSH-505 장비 상태 판정(순수 함수 — 시각은 인자로 받는다).
 *
 * <p>무수신과 저장 지연을 <b>서로 다른 출처</b>로 가른다. 수신은 실시간 API 메모리(Kafka에서 읽은 봉투의 received_at)이고 저장은 DB다.
 * 그래서 저장 워커가 밀려도 장비 상태는 바뀌지 않고 {@code storeDelayed}만 켜진다. 실시간이 꺼진 배포에서는 수신도 DB에서 읽으므로
 * 판정 기준 시각을 저장 워터마크로 잡고, 저장이 멈춘 것처럼 보이면 무수신으로 단정하지 않고 판정을 보류한다.
 *
 * <p>실시간이 READY여도 믿지 않는 경우가 있다: 실시간 소비가 밀렸거나(READY는 poll 성공만 뜻한다) 위치 전용 토픽 복사가 비어 있으면
 * (best-effort 복사 유실 · 복사 끔 · 복사하지 않는 ingest) 실시간 수신이 저장 워터마크보다 늦다. 이때 지금 시각을 기준으로 두면
 * 멀쩡한 장비가 한꺼번에 무수신이 되므로, 실시간이 꺼진 배포와 같은 저장 기준 판정으로 낮춘다({@code liveFallback}).
 */
public final class DeviceStatusJudge {

    public enum Status {
        /** 최근에 받고 있고 최근 오류 없음 */
        RECEIVING,
        /** 마지막 수신 뒤 silent가 지남 */
        SILENT,
        /** 받고 있지만 최근 오류 줄이 있음 */
        ERROR,
        /** 받은 기록이 없음(실시간 재시작 뒤 아직 못 봄 등) */
        UNKNOWN,
        /** 판정 기준을 믿을 수 없음(실시간 재생 중 · 소비 중단, 실시간 없이 저장이 멈춤) */
        HOLD;

        public String wire() {
            return name().toLowerCase();
        }
    }

    /** 한 장비에 대해 모은 값. 실시간 · 저장에서 보지 못한 값은 null */
    /**
     * lastLevel(DSH-524): 저장 창 안에서 가장 늦게 발생한 줄의 레벨(판정에는 쓰지 않고 화면에 넘긴다, 없으면 null).
     * mainState · mainStateAt · recentAlarms(DSH-524): 실시간(위치 토픽의 상태 신호)이 아는 마지막 MAIN 상태 · 그 변경 시각(차량 시계) ·
     * alarmWindow 안 알람 발생 횟수. recentLines · recentErrorLines(DSH-524): 실시간이 errorRateWindow 안에 받은 줄 수 · ERROR 줄 수.
     * sectionWait(DSH-524): 실시간이 아는 구간(통과) 대기 중. 모르면 null · 0 · false
     */
    public record Input(String deviceId, Long liveReceivedAt, Long liveEventAt, Long storeReceivedAt,
                        Long storeStoredAt, Long storeEventAt, long errors, String lastLevel,
                        String mainState, Long mainStateAt, int recentAlarms, int recentLines, int recentErrorLines,
                        boolean sectionWait) {
        public Input(String deviceId, Long liveReceivedAt, Long liveEventAt, Long storeReceivedAt,
                     Long storeStoredAt, Long storeEventAt, long errors, String lastLevel,
                     String mainState, Long mainStateAt, int recentAlarms, int recentLines, int recentErrorLines) {
            this(deviceId, liveReceivedAt, liveEventAt, storeReceivedAt, storeStoredAt, storeEventAt, errors, lastLevel,
                    mainState, mainStateAt, recentAlarms, recentLines, recentErrorLines, false);
        }

        public Input(String deviceId, Long liveReceivedAt, Long liveEventAt, Long storeReceivedAt,
                     Long storeStoredAt, Long storeEventAt, long errors, String lastLevel,
                     String mainState, Long mainStateAt, int recentAlarms) {
            this(deviceId, liveReceivedAt, liveEventAt, storeReceivedAt, storeStoredAt, storeEventAt, errors, lastLevel,
                    mainState, mainStateAt, recentAlarms, 0, 0);
        }

        public Input(String deviceId, Long liveReceivedAt, Long liveEventAt, Long storeReceivedAt,
                     Long storeStoredAt, Long storeEventAt, long errors, String lastLevel) {
            this(deviceId, liveReceivedAt, liveEventAt, storeReceivedAt, storeStoredAt, storeEventAt, errors, lastLevel, null, null, 0);
        }

        public Input(String deviceId, Long liveReceivedAt, Long liveEventAt, Long storeReceivedAt,
                     Long storeStoredAt, Long storeEventAt, long errors) {
            this(deviceId, liveReceivedAt, liveEventAt, storeReceivedAt, storeStoredAt, storeEventAt, errors, null);
        }
    }

    /**
     * DSH-524 관제 상태(상단 바 이상 · 주의 · 정상 · 대기). 위에서부터 먼저 걸리는 하나:
     * 이상 = 무수신 또는 알람 정지 중(마지막 MAIN 상태 STOP — 알람이 나면 STOP, 해제되면 READY) 또는
     * errorRateWindow 안 ERROR · FATAL 줄 비율 errorRate 이상(그 창에 errorRateMinLines 줄 이상 받았을 때) ·
     * 주의 = alarmWindow 안 알람 repeatAlarms 회 이상(같은 차량 반복) · 대기 = MAIN READY 로 readyIdleAfter 넘게(명령 기다림) 또는
     * 구간(통과) 대기 중(지도의 노란 '구간 대기') · 정상 = 나머지.
     * 판정 보류 · 미확인 장비는 세지 않는다(null).
     */
    public enum Health {
        ABNORMAL, CAUTION, IDLE, NORMAL;

        public String wire() {
            return name().toLowerCase();
        }
    }

    /** healthReason: 관제 상태가 그렇게 된 이유(화면 툴팁) silent · alarm-stop · error-rate · repeat-alarm · ready · section-wait, 정상 · 모름은 null */
    /** sectionWait(DSH-524): 구간(통과) 대기 중이고 이상(무수신 · 알람 정지 · 오류 비율)이 아님 — 화면의 노란 '구간 대기' */
    public record Device(String deviceId, Status status, Instant lastReceivedAt, Instant lastEventAt,
                         Instant lastStoredAt, long errors, String lastLevel, Health health, String healthReason,
                         String mainState, boolean sectionWait) {
        public Device(String deviceId, Status status, Instant lastReceivedAt, Instant lastEventAt,
                      Instant lastStoredAt, long errors, String lastLevel, Health health, String healthReason,
                      String mainState) {
            this(deviceId, status, lastReceivedAt, lastEventAt, lastStoredAt, errors, lastLevel, health, healthReason, mainState, false);
        }

        public Device(String deviceId, Status status, Instant lastReceivedAt, Instant lastEventAt,
                      Instant lastStoredAt, long errors, String lastLevel) {
            this(deviceId, status, lastReceivedAt, lastEventAt, lastStoredAt, errors, lastLevel, null, null, null);
        }
    }

    /** DSH-524 오류 비율 이상: 창 안 줄이 errorRateMinLines 이상이고 ERROR 비율이 errorRate 이상 */
    static boolean errorRateHigh(Input in, DeviceProperties props) {
        return in.recentLines() >= props.errorRateMinLines()
                && (double) in.recentErrorLines() / in.recentLines() >= props.errorRate();
    }

    /** DSH-524 관제 상태 판정(순수 함수). 판정 보류 · 미확인이면 null */
    static Health health(Status status, Input in, long now, DeviceProperties props) {
        return switch (status) {
            case HOLD, UNKNOWN -> null;
            case SILENT -> Health.ABNORMAL;
            default -> {
                if ("STOP".equals(in.mainState()) || errorRateHigh(in, props)) {
                    yield Health.ABNORMAL;
                }
                if (in.recentAlarms() >= props.repeatAlarms()) {
                    yield Health.CAUTION;
                }
                if (readyIdle(in, now, props) || in.sectionWait()) {
                    yield Health.IDLE;
                }
                yield Health.NORMAL;
            }
        };
    }

    /** DSH-524 명령 기다림: MAIN 상태 READY 로 readyIdleAfter 넘게 */
    static boolean readyIdle(Input in, long now, DeviceProperties props) {
        return "READY".equals(in.mainState()) && in.mainStateAt() != null
                && now - in.mainStateAt() >= props.readyIdleAfter().toMillis();
    }

    static String healthReason(Health h, Status status, Input in, long now, DeviceProperties props) {
        if (h == null) {
            return null;
        }
        return switch (h) {
            case ABNORMAL -> status == Status.SILENT ? "silent" : "STOP".equals(in.mainState()) ? "alarm-stop" : "error-rate";
            case CAUTION -> "repeat-alarm";
            case IDLE -> readyIdle(in, now, props) ? "ready" : "section-wait";
            case NORMAL -> null;
        };
    }

    /**
     * @param receiptSource  수신 시각의 출처(live · store)
     * @param liveFallback   실시간이 켜져 있지만 수신이 저장보다 늦거나 읽을 수 없어 저장 기준(store)으로 판정함
     * @param judgement      ok · hold
     * @param storeLagMs     마지막 수신(전체)과 저장 워터마크의 차이. 저장 창에 줄이 없어 알 수 없으면 null
     * @param storeWatermark 저장된 줄의 가장 늦은 수신 시각(저장 창 안). 없으면 null
     */
    /** sectionWaitCount(DSH-524): 구간 대기 중이고 이상이 아닌 장비 수(Device.sectionWait 인 장비) */
    public record Report(Instant asOf, String receiptSource, boolean liveFallback, String judgement, boolean storeDelayed, Long storeLagMs,
                         Instant storeWatermark, Map<Status, Integer> counts, List<Device> devices, Map<Health, Integer> healthCounts,
                         int sectionWaitCount) {
        public Report(Instant asOf, String receiptSource, boolean liveFallback, String judgement, boolean storeDelayed, Long storeLagMs,
                      Instant storeWatermark, Map<Status, Integer> counts, List<Device> devices, Map<Health, Integer> healthCounts) {
            this(asOf, receiptSource, liveFallback, judgement, storeDelayed, storeLagMs, storeWatermark, counts, devices, healthCounts, 0);
        }

        public Report(Instant asOf, String receiptSource, boolean liveFallback, String judgement, boolean storeDelayed, Long storeLagMs,
                      Instant storeWatermark, Map<Status, Integer> counts, List<Device> devices) {
            this(asOf, receiptSource, liveFallback, judgement, storeDelayed, storeLagMs, storeWatermark, counts, devices,
                    new EnumMap<>(Health.class));
        }
    }

    private DeviceStatusJudge() {
    }

    public static Report judge(LiveHub.Source source, long now, List<Input> inputs, DeviceProperties props) {
        return judge(source, false, now, inputs, props);
    }

    /**
     * @param liveUnreadable 실시간 허브에서 수신 기록을 읽지 못함(허브 오류) — 저장 기준으로 판정한다
     */
    public static Report judge(LiveHub.Source source, boolean liveUnreadable, long now, List<Input> inputs,
                               DeviceProperties props) {
        boolean liveOn = source != LiveHub.Source.DISABLED;
        long silent = props.silent().toMillis();
        long lagHold = props.storeLagHold().toMillis();

        Long watermark = null;
        Long liveLatest = null;
        for (Input in : inputs) {
            watermark = max(watermark, in.storeReceivedAt());
            liveLatest = max(liveLatest, in.liveReceivedAt());
        }

        // 저장에는 실시간이 본 것보다 silent 넘게 늦은 수신이 있다 = 실시간 소비가 밀렸거나 복사가 비어 있음
        boolean liveBehind = source == LiveHub.Source.READY && watermark != null
                && (liveLatest == null || watermark - liveLatest > silent);
        boolean liveFallback = liveOn && (liveUnreadable || liveBehind);
        boolean live = liveOn && !liveFallback;

        Long storeLagMs;
        boolean storeDelayed;
        boolean hold;
        long reference;
        if (live) {
            // 저장 창에 줄이 없는데 실시간으로는 받고 있다 = 저장이 창 길이 넘게 멈춤(얼마나인지는 모름)
            storeLagMs = watermark == null ? null : liveLatest == null ? 0L : Math.max(0L, liveLatest - watermark);
            storeDelayed = watermark == null ? liveLatest != null : storeLagMs > lagHold;
            hold = source != LiveHub.Source.READY;
            reference = now;
        } else {
            // 실시간이 꺼졌거나 믿을 수 없음 — 수신을 DB 기준으로 본다: 저장이 밀리면 수신 시각도 같이 낡으므로 기준 시각을 워터마크로 잡고, 크게 밀리면 보류
            storeLagMs = watermark == null ? null : Math.max(0L, now - watermark);
            storeDelayed = watermark != null && storeLagMs > lagHold;
            hold = storeDelayed;
            reference = watermark == null ? now : watermark;
        }

        Map<Status, Integer> counts = new EnumMap<>(Status.class);
        for (Status s : Status.values()) {
            counts.put(s, 0);
        }
        Map<Health, Integer> healthCounts = new EnumMap<>(Health.class);
        for (Health h : Health.values()) {
            healthCounts.put(h, 0);
        }
        long active = props.activeWindow().toMillis();
        int sectionWaitCount = 0;
        List<Device> devices = new ArrayList<>(inputs.size());
        for (Input in : inputs) {
            // 저장 기준으로 낮췄을 때도 실시간 값이 더 늦으면 그 장비는 받고 있는 것이므로 함께 본다
            Long received = liveOn ? max(in.liveReceivedAt(), in.storeReceivedAt()) : in.storeReceivedAt();
            // DSH-524 activeWindow 넘게 아무것도 받지 않은 장비(수신 기록 없음 포함)는 지금 운행하지 않는 것으로 보고 뺀다
            if (received == null || reference - received > active) {
                continue;
            }
            Status status;
            if (hold) {
                status = Status.HOLD;
            } else if (received == null) {
                status = Status.UNKNOWN;
            } else if (reference - received > silent) {
                status = Status.SILENT;
            } else if (in.errors() > 0) {
                status = Status.ERROR;
            } else {
                status = Status.RECEIVING;
            }
            counts.merge(status, 1, Integer::sum);
            Health health = health(status, in, now, props);
            if (health != null) {
                healthCounts.merge(health, 1, Integer::sum);
            }
            boolean sectionWait = health != null && health != Health.ABNORMAL && in.sectionWait();
            if (sectionWait) {
                sectionWaitCount++;
            }
            devices.add(new Device(in.deviceId(), status, instant(received),
                    instant(max(in.liveEventAt(), in.storeEventAt())), instant(in.storeStoredAt()), in.errors(), in.lastLevel(),
                    health, healthReason(health, status, in, now, props), in.mainState(), sectionWait));
        }
        devices.sort(Comparator.comparing(Device::deviceId));
        return new Report(Instant.ofEpochMilli(now), live ? "live" : "store", liveFallback, hold ? "hold" : "ok", storeDelayed,
                storeLagMs, instant(watermark), counts, devices, healthCounts, sectionWaitCount);
    }

    private static Long max(Long a, Long b) {
        if (a == null) {
            return b;
        }
        return b == null ? a : Long.valueOf(Math.max(a, b));
    }

    private static Instant instant(Long ms) {
        return ms == null ? null : Instant.ofEpochMilli(ms);
    }
}
