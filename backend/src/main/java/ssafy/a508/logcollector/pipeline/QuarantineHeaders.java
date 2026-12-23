package ssafy.a508.logcollector.pipeline;

import java.nio.charset.StandardCharsets;
import java.util.Set;

import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;

/**
 * 격리 레코드의 헤더 이름과 읽기 · 쓰기(BUF-303). 값은 모두 UTF-8 문자열이다(숫자도 10진 문자열) —
 * {@code kafka-console-consumer --property print.headers=true}로 그대로 읽힌다. key · value는 원 레코드 바이트 그대로다.
 *
 * <p>형식은 API 명세 §4의 제안(팀 합의 전)이다.
 */
public final class QuarantineHeaders {

    /** 결함 사유 코드({@link RecordDecoder.DefectReason}). */
    public static final String REASON = "oht.q.reason";
    /** 원래 자리. 재투입 대상 · 중복 구별 기준. */
    public static final String SOURCE_TOPIC = "oht.q.source.topic";
    public static final String SOURCE_PARTITION = "oht.q.source.partition";
    public static final String SOURCE_OFFSET = "oht.q.source.offset";
    /** 원 레코드의 Kafka 시각(ms). */
    public static final String SOURCE_TIMESTAMP = "oht.q.source.timestamp";
    /** 읽혔다면 schema_version. */
    public static final String SCHEMA_VERSION = "oht.q.schema-version";
    /** 격리한 시각(UTC ISO 8601). */
    public static final String QUARANTINED_AT = "oht.q.quarantined-at";
    /** 격리한 서버 이름/일꾼 스레드. */
    public static final String WORKER = "oht.q.worker";
    /** 재투입된 횟수. 재투입 도구가 원 토픽으로 보낼 때 1 올리고, 다시 격리되면 그대로 옮겨 적는다. */
    public static final String REPLAYS = "oht.q.replays";
    /** 재투입 도구가 원 토픽으로 보낼 때 붙인다: 이 레코드가 나온 격리 토픽 위치(topic-partition@offset). */
    public static final String REPLAYED_FROM = "oht.q.replayed-from";

    /** 격리할 때 새로 정하는 헤더. 원 레코드에 같은 이름이 있으면(재투입본) 지우고 새 값으로 쓴다. */
    static final Set<String> SET_ON_QUARANTINE = Set.of(REASON, SOURCE_TOPIC, SOURCE_PARTITION, SOURCE_OFFSET,
            SOURCE_TIMESTAMP, SCHEMA_VERSION, QUARANTINED_AT, WORKER);

    private QuarantineHeaders() {
    }

    static String text(Headers headers, String key) {
        Header h = headers.lastHeader(key);
        return h == null || h.value() == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }

    /** 숫자 헤더. 없거나 숫자가 아니면 fallback. */
    static long number(Headers headers, String key, long fallback) {
        String s = text(headers, key);
        if (s == null) {
            return fallback;
        }
        try {
            return Long.parseLong(s);
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    static void put(Headers headers, String key, Object value) {
        headers.remove(key);
        headers.add(key, String.valueOf(value).getBytes(StandardCharsets.UTF_8));
    }
}
