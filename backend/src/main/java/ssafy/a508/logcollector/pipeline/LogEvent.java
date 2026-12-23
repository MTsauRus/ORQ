package ssafy.a508.logcollector.pipeline;

import java.time.Instant;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Kafka 토픽 {@code oht.logs.v1}의 메시지 값(schema_version=1). 수집 서버가 만들고 같은 서버의 컨슈머가 저장한다.
 *
 * <p>identity는 (device_id, source, offset)이다. received_at은 재전송마다 달라질 수 있어 identity에 넣지 않는다.
 */
public record LogEvent(
        @JsonProperty("schema_version") int schemaVersion,
        @JsonProperty("device_id") String deviceId,
        @JsonProperty("source") String source,
        @JsonProperty("offset") long offset,
        @JsonProperty("log_family") String logFamily,
        @JsonProperty("log_type") String logType,
        @JsonProperty("collected_at") Instant collectedAt,
        @JsonProperty("received_at") Instant receivedAt,
        @JsonProperty("event_time") Instant eventTime,
        @JsonProperty("event_time_source") String eventTimeSource,
        @JsonProperty("level") String level,
        @JsonProperty("event_group") String eventGroup,
        @JsonProperty("event_name") String eventName,
        @JsonProperty("data_json") String dataJson,
        @JsonProperty("parse_status") String parseStatus,
        @JsonProperty("parse_error") String parseError,
        @JsonProperty("raw") String raw) {

    public static final int SCHEMA_VERSION = 1;
    public static final String TIME_FROM_RAW = "raw";
    public static final String TIME_FROM_COLLECTED_AT = "collected_at";
}
