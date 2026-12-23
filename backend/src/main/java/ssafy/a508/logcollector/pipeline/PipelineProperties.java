package ssafy.a508.logcollector.pipeline;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * 큐(Kafka) 토픽 · 저장 워커 설정. 토픽 값은 서버가 시작할 때 토픽에 적용된다(spring.kafka.admin.modify-topic-configs).
 *
 * @param topic                  고정 토픽 이름
 * @param partitions             파티션 수 = 저장 워커 병렬 상한. 24는 아키텍처 §3.2의 출발값(비교 12 · 48). 늘리면 장비→파티션
 *                               배치가 바뀐다(줄일 수는 없다)
 * @param replicationFactor      복제 수. 토픽을 만들 때만 적용된다(이미 있는 토픽은 바꾸지 못한다)
 * @param minInsyncReplicas      acks=all 쓰기가 성공하려면 따라잡고 있어야 하는 복사본 수. ISR이 이보다 적으면 수신은 503.
 *                               복제 수보다 크게 줄 수 없다(아래)
 * @param retention              retention.ms. 기본 7일(Kafka 기본값, 결정 0006). 저장소 중단뿐 아니라 서버 전체가 꺼져 있던
 *                               시간까지 버틴다. 소비 여부와 상관없이 지난 레코드를 지운다
 * @param retentionBytes         retention.bytes(파티션당). -1 = 바이트 한도 없음. 한도에 닿으면 미처리 레코드도 지우므로 기본은 끈다
 * @param concurrency            이 인스턴스의 저장 워커(컨슈머) 수. 파티션 수보다 크면 노는 워커가 생긴다
 * @param retryInterval          저장 실패 뒤 같은 배치를 다시 시도하기까지의 간격(횟수 제한 없음)
 * @param maxMessageBytes        토픽 · 프로듀서 메시지 상한. 원문 256 KiB가 JSON 이스케이프와 data_json으로 커져도 들어가게
 * @param monitorInterval        Kafka 상태(lag · 최장 미처리 시간 · ISR · 보존 유실) 표본 주기. 0이면 수집하지 않는다
 * @param haltAfterInsertMarker  AC4 재현용(기본 빈 값 = 끔). 경로를 주면 그 파일이 없을 때 첫 INSERT 성공 직후
 *                               commit 전에 프로세스를 한 번 멈추고 파일을 남긴다. 재시작 뒤에는 멈추지 않는다
 * @param quarantine             봉투 결함 격리(BUF-303). 기본은 켜짐 = 결함 레코드를 격리 토픽에 옮기고 진행한다
 */
@ConfigurationProperties("oht.pipeline")
public record PipelineProperties(
        @DefaultValue("oht.logs.v1") String topic,
        @DefaultValue("24") int partitions,
        @DefaultValue("1") short replicationFactor,
        @DefaultValue("1") int minInsyncReplicas,
        @DefaultValue("7d") Duration retention,
        @DefaultValue("-1") long retentionBytes,
        @DefaultValue("12") int concurrency,
        @DefaultValue("2s") Duration retryInterval,
        @DefaultValue("4194304") int maxMessageBytes,
        @DefaultValue("5s") Duration monitorInterval,
        @DefaultValue("") String haltAfterInsertMarker,
        @DefaultValue Quarantine quarantine) {

    /** 격리 토픽 · 프로듀서의 메시지 상한 여유. 원 레코드가 상한에 가까워도 격리 헤더가 붙어 넘치지 않게 한다. */
    public static final int QUARANTINE_HEADER_ROOM_BYTES = 64 * 1024;

    /**
     * 잘못된 조합은 시작을 거부한다. 특히 min ISR &gt; 복제 수: Kafka 4 브로커는 이를 경고 없이 복제 수로 낮춰 적용해서
     * "복사본 2개에 적혀야 200"이라고 믿은 설정이 실제로는 1개에 적히고 200이 된다(BUF-302 테스트에서 확인).
     */
    public PipelineProperties {
        require(partitions >= 1, "partitions must be >= 1");
        require(replicationFactor >= 1, "replication-factor must be >= 1");
        require(minInsyncReplicas >= 1 && minInsyncReplicas <= replicationFactor,
                "min-insync-replicas must be between 1 and replication-factor (" + replicationFactor + ")");
        require(retention.isPositive(), "retention must be positive");
        require(retentionBytes == -1 || retentionBytes > 0, "retention-bytes must be -1 (unlimited) or positive");
        require(concurrency >= 1, "concurrency must be >= 1");
        require(!monitorInterval.isNegative(), "monitor-interval must not be negative");
        // 재투입기는 꺼져 있어도 이 이름에서 읽어 원 토픽으로 보내므로 이름 검사는 늘 한다.
        // 격리 보존 ≥ 원 토픽 보존 검사는 격리 토픽을 만드는 저장 역할이 한다(StoreWorkerConfig): 수신 역할도 이 설정을
        // 읽으므로 여기서 검사하면 격리를 쓰지 않는 수신 서버가 격리 설정 때문에 시작에 실패한다(SRV-208 역할 분리).
        require(!quarantine.topic().equals(topic), "quarantine.topic must differ from topic");
    }

    /** 격리 토픽 · 격리 프로듀서의 메시지 상한(원 토픽 상한 + 헤더 여유). */
    public int quarantineMaxMessageBytes() {
        return maxMessageBytes + QUARANTINE_HEADER_ROOM_BYTES;
    }

    /**
     * 봉투 결함 격리 설정(BUF-303). 기본은 켜 둔다(2026-10-26 담당자 결정): 결함 메시지 하나가 저장 전체를 멈추지 않게 한다.
     * 형식은 API 명세 §4의 제안이다.
     *
     * @param enabled        true면 결함 레코드를 격리 토픽에 쓰고 ACK를 받은 뒤 commit한다. false면 결함에서 저장 워커를 멈춘다
     * @param topic          격리 토픽. 켜져 있을 때만 서버가 시작할 때 만든다(복제 수 · min ISR은 원 토픽과 같다)
     * @param partitions     격리 토픽 파티션 수. 양이 적고 순서대로 재투입하므로 1
     * @param retention      격리 토픽 보존. 켜져 있으면 원 토픽 보존 이상이어야 한다(재투입 전에 지워지면 유실). 저장 역할이
     *                       시작할 때 검사한다({@code StoreWorkerConfig})
     * @param publishTimeout 한 묶음의 격리 레코드 전부가 ACK되기를 기다리는 시간. 넘으면 실패 → commit 없이 재시도
     * @param replay         재투입 실행기 설정(프로필 quarantine-replay에서만 쓴다)
     */
    public record Quarantine(
            @DefaultValue("true") boolean enabled,
            @DefaultValue("oht.logs.quarantine.v1") String topic,
            @DefaultValue("1") int partitions,
            @DefaultValue("30d") Duration retention,
            @DefaultValue("20s") Duration publishTimeout,
            @DefaultValue Replay replay) {

        public Quarantine {
            require(partitions >= 1, "quarantine.partitions must be >= 1");
            require(retention.isPositive(), "quarantine.retention must be positive");
            require(publishTimeout.isPositive(), "quarantine.publish-timeout must be positive");
        }
    }

    /**
     * @param dryRun true면 사유 · 재투입 횟수별 건수만 세고 아무것도 보내거나 commit하지 않는다
     * @param group  재투입 진행 위치를 남기는 컨슈머 그룹. 이 그룹의 commit 위치 앞은 "재투입함"
     */
    public record Replay(
            @DefaultValue("false") boolean dryRun,
            @DefaultValue("oht-quarantine-replay-v1") String group) {
    }

    private static void require(boolean ok, String message) {
        if (!ok) {
            throw new IllegalArgumentException("oht.pipeline." + message);
        }
    }
}
