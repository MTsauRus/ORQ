package ssafy.a508.logcollector.ingest;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * SRV-215 위치 전용 토픽 복사 설정({@code oht.live.tap.*}, 결정 0028). ingest 역할에서만 쓴다. api가 읽는 토픽은
 * {@code oht.live.topic}이고 기본값이 이 {@code topic}이다.
 *
 * @param enabled    false면 복사하지 않고 토픽도 만들지 않는다. 기본은 실시간 스위치({@code OHT_LIVE_ENABLED})를 따른다
 * @param topic      복사할 토픽. 원래 토픽({@code oht.pipeline.topic})과 같으면 시작하지 않는다
 * @param partitions 파티션 수. api 소비만 고려해 작게 둔다(키 = 장비 ID)
 * @param retention  보존 시간. api 재생({@code oht.live.replay}, 5분)보다 넉넉하게
 * @param segment    세그먼트 굴림 주기. Kafka는 세그먼트 단위로 지우므로 보존보다 짧아야 보존이 지켜진다
 * @param maxBlock   복사 프로듀서의 {@code max.block.ms}. 0이면 메타데이터가 없거나 버퍼가 찼을 때 기다리지 않고 그 레코드를 버린다
 */
@ConfigurationProperties("oht.live.tap")
public record LiveTapProperties(
        @DefaultValue("true") boolean enabled,
        @DefaultValue("oht.live.v1") String topic,
        @DefaultValue("6") int partitions,
        @DefaultValue("30m") Duration retention,
        @DefaultValue("5m") Duration segment,
        @DefaultValue("0ms") Duration maxBlock) {

    public LiveTapProperties {
        require(!topic.isBlank(), "topic must not be blank");
        require(partitions >= 1, "partitions must be >= 1");
        require(retention.isPositive(), "retention must be positive");
        require(segment.isPositive() && segment.compareTo(retention) <= 0, "segment must be positive and <= retention");
        require(!maxBlock.isNegative(), "max-block must not be negative");
    }

    private static void require(boolean ok, String message) {
        if (!ok) {
            throw new IllegalArgumentException("oht.live.tap." + message);
        }
    }
}
