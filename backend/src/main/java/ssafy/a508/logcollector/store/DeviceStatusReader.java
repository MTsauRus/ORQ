package ssafy.a508.logcollector.store;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

import org.springframework.stereotype.Component;

import com.clickhouse.client.api.query.GenericRecord;

import ssafy.a508.logcollector.role.ApiRole;

/**
 * DSH-505 장비 상태의 저장 쪽 값. 최근 창(event_time 조건 — minmax 인덱스로 오래된 부분을 건너뜀)만 읽는다.
 * {@code max}는 같은 줄이 다시 와도 값이 같아 FINAL 없이 맞다. 오류 줄 수는 물리 행을 그대로 센다(결정 0055 — 병합 전
 * 사본은 사본 수만큼).
 */
@Component
@ApiRole
public class DeviceStatusReader {

    /** 장비별 최근 창의 마지막 수신 · 저장 · 발생 시각과 가장 늦게 발생한 줄의 레벨(DSH-524). 전체 최댓값 received가 저장 워터마크다 */
    private static final String LATEST = """
            SELECT device_id,
                   toUnixTimestamp64Milli(max(received_at)) AS received_ms,
                   toUnixTimestamp64Milli(max(stored_at)) AS stored_ms,
                   toUnixTimestamp64Milli(max(event_time)) AS event_ms,
                   argMax(level, event_time) AS last_level
            FROM %s
            WHERE event_time >= fromUnixTimestamp64Milli({fromMs:Int64}, 'UTC')
            GROUP BY device_id
            """;

    /** 장비별 오류 줄 수(ERROR · FATAL, is_error minmax 인덱스로 오류 없는 부분을 건너뜀) */
    private static final String ERRORS = """
            SELECT device_id, count() AS n
            FROM %s
            WHERE event_time >= fromUnixTimestamp64Milli({fromMs:Int64}, 'UTC') AND is_error = 1
            GROUP BY device_id
            """;

    private final LogReader reader;
    private final String latestSql;
    private final String errorsSql;

    public DeviceStatusReader(LogReader reader, StoreProperties props) {
        this.reader = reader;
        String table = props.clickhouse().table();
        this.latestSql = LATEST.formatted(table);
        this.errorsSql = ERRORS.formatted(table);
    }

    /** {@code since} 이후 발생한 줄 기준 장비별 마지막 시각 */
    public Map<String, Latest> latest(Instant since) {
        Map<String, Latest> out = new HashMap<>();
        for (GenericRecord r : reader.query(latestSql, Map.of("fromMs", since.toEpochMilli()))) {
            out.put(r.getString("device_id"), new Latest(r.getLong("received_ms"), r.getLong("stored_ms"),
                    r.getLong("event_ms"), r.getString("last_level")));
        }
        return out;
    }

    /** {@code since} 이후 발생한 오류 줄의 장비별 개수(물리 행, 오류가 없는 장비는 빠진다) */
    public Map<String, Long> errors(Instant since) {
        Map<String, Long> out = new HashMap<>();
        for (GenericRecord r : reader.query(errorsSql, Map.of("fromMs", since.toEpochMilli()))) {
            out.put(r.getString("device_id"), r.getLong("n"));
        }
        return out;
    }

    /** 한 장비의 마지막 수신(수집 서버) · 저장 · 발생(차량) 시각, epoch ms와 가장 늦게 발생한 줄의 레벨(DSH-524, 없으면 null) */
    public record Latest(long receivedAt, long storedAt, long eventAt, String lastLevel) {
        public Latest(long receivedAt, long storedAt, long eventAt) {
            this(receivedAt, storedAt, eventAt, null);
        }
    }
}
