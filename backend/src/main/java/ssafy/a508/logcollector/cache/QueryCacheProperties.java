package ssafy.a508.logcollector.cache;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.util.unit.DataSize;

/**
 * DSH-530 조회 캐시 설정({@code oht.cache.*}).
 *
 * @param type       memory(JVM 메모리, 기본) · redis(아직 구현 없음 — 시작을 거절한다)
 * @param maxEntries 크기를 모르는 값(장비 상태 등)의 항목 수 상한. 넘으면 덜 쓰는 항목부터 뺀다
 * @param maxBytes   크기를 아는 값(로그 검색 페이지)의 추정 힙 바이트 상한. 넘으면 덜 쓰는 항목부터 뺀다
 */
@ConfigurationProperties("oht.cache")
public record QueryCacheProperties(
        @DefaultValue("memory") Type type,
        @DefaultValue("1000") long maxEntries,
        @DefaultValue("64MB") DataSize maxBytes) {

    public QueryCacheProperties {
        if (maxEntries < 1) {
            throw new IllegalArgumentException("oht.cache.max-entries must be at least 1");
        }
        if (maxBytes.toBytes() < 1) {
            throw new IllegalArgumentException("oht.cache.max-bytes must be positive");
        }
    }

    public enum Type {
        MEMORY,
        REDIS
    }
}
