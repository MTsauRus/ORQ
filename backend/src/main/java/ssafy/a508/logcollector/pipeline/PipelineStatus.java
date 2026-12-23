package ssafy.a508.logcollector.pipeline;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

import org.springframework.stereotype.Component;

import ssafy.a508.logcollector.role.StoreRole;

/**
 * 저장 워커의 현재 상태. health · 로그로만 노출하며 원문은 담지 않는다.
 *
 * <p>파티션별로 기록한다: 워커(컨슈머)가 여럿이면 한 워커의 저장 성공이 다른 워커가 맡은 파티션의 실패를 지우면 안 된다.
 * 저장(또는 격리)이 실패한 묶음의 파티션은 그 파티션 묶음이 끝날 때까지 "실패 중"이다.
 */
@Component
@StoreRole
public class PipelineStatus {

    private final Clock clock;
    private long batchesStored;
    private long recordsStored;
    private long recordsQuarantined;
    private final Map<Integer, Long> lastStoredOffsets = new TreeMap<>();
    private Instant lastSuccessAt;
    private Instant lastQuarantineAt;
    private String lastQuarantineReason;
    private final Map<Integer, Instant> failingSince = new TreeMap<>();
    private long consecutiveFailures;
    private Instant lastFailureAt;
    private String lastFailure;
    private String stoppedReason;

    public PipelineStatus(Clock clock) {
        this.clock = clock;
    }

    /**
     * 묶음 하나가 끝났다(정상은 저장, 결함은 격리 ACK). 이 묶음의 파티션은 commit된다.
     *
     * @param lastOffsetByPartition 이번 묶음에서 파티션별 마지막 Kafka offset
     * @param stored                ClickHouse에 넣은 레코드 수
     * @param quarantined           격리 토픽에 넣은 레코드 수
     * @param quarantineReason      격리가 있었다면 마지막 사유 코드, 없으면 null
     */
    synchronized void stored(Map<Integer, Long> lastOffsetByPartition, int stored, int quarantined,
                             String quarantineReason) {
        Instant now = clock.instant();
        batchesStored++;
        recordsStored += stored;
        if (quarantined > 0) {
            recordsQuarantined += quarantined;
            lastQuarantineAt = now;
            lastQuarantineReason = quarantineReason;
        }
        lastStoredOffsets.putAll(lastOffsetByPartition);
        lastSuccessAt = now;
        failingSince.keySet().removeAll(lastOffsetByPartition.keySet());
        if (failingSince.isEmpty()) {
            consecutiveFailures = 0;
        }
    }

    /** @param partitions 저장 · 격리에 실패한 묶음에 들어 있던 파티션 */
    synchronized void failed(Collection<Integer> partitions, String reason) {
        Instant now = clock.instant();
        partitions.forEach(p -> failingSince.putIfAbsent(p, now));
        consecutiveFailures++;
        lastFailureAt = now;
        lastFailure = reason;
    }

    synchronized void stopped(String reason) {
        stoppedReason = reason;
        lastFailureAt = clock.instant();
        lastFailure = reason;
    }

    public synchronized boolean healthy() {
        return stoppedReason == null && failingSince.isEmpty();
    }

    /**
     * consecutiveFailures = 실패 중인 파티션이 생긴 뒤 실패한 저장 · 격리 시도 수(모든 워커 합). 전부 정상이 되면 0.
     * batchesStored는 끝난(commit된) 묶음 수, recordsQuarantined는 이 프로세스가 격리한 레코드 수다(재시도로 같은 레코드를
     * 두 번 격리하면 두 번 센다).
     */
    public synchronized Map<String, Object> snapshot() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("batchesStored", batchesStored);
        m.put("recordsStored", recordsStored);
        m.put("recordsQuarantined", recordsQuarantined);
        m.put("lastStoredOffsets", new TreeMap<>(lastStoredOffsets));
        m.put("lastSuccessAt", lastSuccessAt);
        m.put("lastQuarantineAt", lastQuarantineAt);
        m.put("lastQuarantineReason", lastQuarantineReason);
        m.put("failingPartitions", new ArrayList<>(failingSince.keySet()));
        m.put("failingSince", failingSince.values().stream().min(Instant::compareTo).orElse(null));
        m.put("consecutiveFailures", consecutiveFailures);
        m.put("lastFailureAt", lastFailureAt);
        m.put("lastFailure", lastFailure);
        m.put("stoppedReason", stoppedReason);
        m.values().removeIf(Objects::isNull);
        return m;
    }
}
