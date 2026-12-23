package ssafy.a508.logcollector.pipeline;

import java.time.Instant;
import java.util.List;

/**
 * {@link QueueMonitor}가 마지막으로 읽은 Kafka 완충 상태. 원문은 담지 않는다.
 *
 * @param sampledAt                 마지막으로 성공한 표본 시각. null = 아직 한 번도 성공하지 못함
 * @param error                     마지막 표본 시도의 실패 사유(예외 종류). null = 마지막 시도 성공
 * @param replicationFactor         실제 복제 수(파티션 중 최댓값). 설정값이 아니라 브로커가 알려 준 값
 * @param minInsyncReplicas         토픽에 실제로 적용된 min.insync.replicas
 * @param lag                       저장(commit)되지 않은 레코드 수, 전 파티션 합. 보존 만료로 지워진 것은 빼고 센다
 * @param oldestUnprocessedSeconds  미처리 레코드 중 가장 오래된 것이 Kafka에 들어온 지 몇 초. 미처리가 없으면 null
 * @param oldestUnknownPartitions   lag가 있는데 첫 레코드 시각을 시간 안에 못 읽은 파티션 수
 * @param underMinIsrPartitions     ISR이 min(min.insync.replicas, 복제 수)보다 적은 파티션 수(브로커가 실제로 거절하는 기준).
 *                                  이 파티션으로 가는 수신은 503
 * @param retentionLostRecords      저장되기 전에 보존 한도로 지워진 레코드 누적 수(이 프로세스가 본 것). commit 위치가
 *                                  지워진 구간을 가리키는 동안에는 재시작 뒤에도 다시 센다(워커가 그 파티션에서 다음
 *                                  레코드를 저장해 commit이 지나가면 더 이상 보이지 않는다). 상한이다: 워커가 이미 꺼내
 *                                  재시도 중이던 묶음은 지워진 뒤에도 저장될 수 있다(BUF-302 V6에서 122건 과대)
 * @param quarantine                격리 토픽 상태(BUF-303). 격리가 꺼져 있으면 null
 */
public record QueueSnapshot(
        Instant sampledAt,
        String error,
        String topic,
        String groupId,
        int partitions,
        int replicationFactor,
        int minInsyncReplicas,
        long retentionMs,
        long retentionBytes,
        long lag,
        long maxPartitionLag,
        Double oldestUnprocessedSeconds,
        int oldestUnknownPartitions,
        int underReplicatedPartitions,
        int underMinIsrPartitions,
        int offlinePartitions,
        long retentionLostRecords,
        List<Member> consumers,
        List<PartitionState> partitionStates,
        QuarantineState quarantine) {

    static QueueSnapshot notSampled(String topic, String groupId) {
        return new QueueSnapshot(null, null, topic, groupId, 0, 0, 0, 0, 0, 0, 0, null, 0, 0, 0, 0, 0,
                List.of(), List.of(), null);
    }

    QueueSnapshot withError(String reason) {
        return new QueueSnapshot(sampledAt, reason, topic, groupId, partitions, replicationFactor, minInsyncReplicas,
                retentionMs, retentionBytes, lag, maxPartitionLag, oldestUnprocessedSeconds, oldestUnknownPartitions,
                underReplicatedPartitions, underMinIsrPartitions, offlinePartitions, retentionLostRecords, consumers,
                partitionStates, quarantine);
    }

    /** 마지막 시도가 성공했고 값이 있다. */
    boolean valid() {
        return sampledAt != null && error == null;
    }

    /** 컨슈머 그룹 구성원 하나와 그가 맡은 파티션(다른 인스턴스의 워커 포함). */
    public record Member(String clientId, String host, List<Integer> partitions) {
    }

    /**
     * @param start     남아 있는 첫 offset(보존 만료로 지워진 뒤)
     * @param end       다음에 기록될 offset
     * @param committed 그룹이 commit한 offset. null = 이 파티션은 아직 commit 없음
     */
    public record PartitionState(int partition, long start, long end, Long committed, long lag, int replicas,
                                 int isr, Double oldestUnprocessedSeconds) {
    }

    /**
     * 격리 토픽 상태(BUF-303). Kafka 위치 차이로 세므로 격리 쓰기 재시도로 생긴 중복까지 든 상한이다. 출처 기준 정확한 건수는
     * 재투입 미리 보기(dry-run)로 본다.
     *
     * @param records    격리 토픽에 남아 있는 레코드 수(시작 ~ 끝)
     * @param replayed   그중 재투입 그룹이 commit한 위치 앞의 수(재투입함)
     * @param unresolved 아직 재투입하지 않은 수 = 끝 − max(재투입 commit, 시작). 대조식의 "격리 미해결"
     * @param error      격리 토픽을 읽지 못한 이유(예외 종류). null = 성공. 원 토픽 표본과 따로 실패한다
     */
    public record QuarantineState(String topic, String replayGroup, long records, long replayed, long unresolved,
                                  String error) {
    }
}
