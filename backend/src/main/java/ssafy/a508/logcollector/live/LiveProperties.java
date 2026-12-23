package ssafy.a508.logcollector.live;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * DSH-516 실시간 위치 API 설정({@code oht.live.*}). 1단계 기본값은 제안서 v0.2 §9의 제안값이며 계약 합의로 바뀔 수 있다.
 *
 * @param enabled              false면 Kafka 소비자를 띄우지 않는다(허브 · 엔드포인트는 남고 Snapshot은 503 LIVE_UNAVAILABLE)
 * @param topic                읽을 토픽. 기본은 ingest가 복사한 위치 전용 토픽 {@code oht.live.v1}(SRV-215, 결정 0028).
 *                             원래 토픽 {@code oht.logs.v1}을 주면 전체를 읽고 모든 줄의 봉투를 연다(되돌릴 때 · Rust ingest)
 * @param bootstrapServers     Kafka 주소. api 단독 프로필은 Kafka 자동 구성을 제외하므로 이 값으로 소비자를 직접 만든다
 * @param replay               시작할 때 이 시간만큼 과거부터 다시 읽어 차량 상태를 세운다(§6-6 권장 5분 = 프론트 commandValidMs). 0이면 끝에서 시작
 * @param deltaInterval        Delta 묶음 간격(Q4 제안 200 ms)
 * @param heartbeatInterval    하트비트 간격(Q4 제안 2~3 s, 프론트 끊김 판단 10 s)
 * @param maxConnections       인스턴스당 스트림 연결 상한. 넘으면 503 LIVE_BUSY
 * @param maxSnapshotConcurrent 동시에 만드는 Snapshot 상한. 넘으면 503 LIVE_BUSY
 * @param clientQueueSize      연결당 송신 큐(메시지 수). 넘치면 느린 클라이언트로 보고 연결을 닫는다(§4-6)
 * @param heardInterval        위치와 무관한 로그를 차량당 이 간격에 1건의 heard로 합친다
 * @param commandValid         Snapshot에 넣는 go · path의 유효 기간(프론트 commandValidMs와 같게)
 * @param goKeep               차량당 보관하는 go 수(프론트 GO_KEEP과 같게)
 * @param dedupeRing           (장비, 파일)마다 기억하는 최근 offset 수. 재전송 중복 판정용
 * @param pollTimeout          Kafka poll 대기
 * @param maxPollRecords       poll 한 번의 레코드 상한
 * @param handoffBatches       소비자 → 허브로 넘기는 묶음 대기열 길이(넘치면 소비자가 기다린다)
 */
@ConfigurationProperties("oht.live")
public record LiveProperties(
        @DefaultValue("true") boolean enabled,
        @DefaultValue("oht.live.v1") String topic,
        @DefaultValue("localhost:19092") String bootstrapServers,
        @DefaultValue("5m") Duration replay,
        @DefaultValue("200ms") Duration deltaInterval,
        @DefaultValue("2s") Duration heartbeatInterval,
        @DefaultValue("1000") int maxConnections,
        @DefaultValue("4") int maxSnapshotConcurrent,
        @DefaultValue("256") int clientQueueSize,
        @DefaultValue("2s") Duration heardInterval,
        @DefaultValue("5m") Duration commandValid,
        @DefaultValue("8") int goKeep,
        @DefaultValue("128") int dedupeRing,
        @DefaultValue("500ms") Duration pollTimeout,
        @DefaultValue("2000") int maxPollRecords,
        @DefaultValue("64") int handoffBatches) {

    public LiveProperties {
        require(!topic.isBlank(), "topic must not be blank");
        require(!replay.isNegative(), "replay must not be negative");
        require(deltaInterval.isPositive(), "delta-interval must be positive");
        require(heartbeatInterval.isPositive(), "heartbeat-interval must be positive");
        require(maxConnections >= 1, "max-connections must be >= 1");
        require(maxSnapshotConcurrent >= 1, "max-snapshot-concurrent must be >= 1");
        require(clientQueueSize >= 2, "client-queue-size must be >= 2");
        require(!heardInterval.isNegative(), "heard-interval must not be negative");
        require(commandValid.isPositive(), "command-valid must be positive");
        require(goKeep >= 1, "go-keep must be >= 1");
        require(dedupeRing >= 1, "dedupe-ring must be >= 1");
        require(pollTimeout.isPositive(), "poll-timeout must be positive");
        require(maxPollRecords >= 1, "max-poll-records must be >= 1");
        require(handoffBatches >= 1, "handoff-batches must be >= 1");
    }

    private static void require(boolean ok, String message) {
        if (!ok) {
            throw new IllegalArgumentException("oht.live: " + message);
        }
    }
}
