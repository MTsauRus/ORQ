package ssafy.a508.logcollector.store;

import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.IntFunction;

import org.springframework.stereotype.Component;

import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.query.GenericRecord;
import com.clickhouse.client.api.query.QuerySettings;

import ssafy.a508.logcollector.pipeline.NoiseFilter;
import ssafy.a508.logcollector.pipeline.NoiseRules;
import ssafy.a508.logcollector.role.ApiRole;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * 반환할 로그는 FINAL 없이 읽고(결정 0055) 병합 전 물리 사본은 {@link #onePerLine}이 앱에서 (device_id, source, offset)당
 * 1건만 남긴다. 사본은 같은 원문이라 정렬 키 · 내용이 같다.
 * 사용자 입력은 문자열에 이어 붙이지 않고 ClickHouse 서버 쪽 파라미터({@code {name:Type}})로 넘긴다.
 *
 * <p>BUF-304: 행마다 노이즈 분류(noise_class)를 계산해 돌려주고, 목록은 분류로 거를 수 있다.
 * 저장된 행은 바꾸지 않는다. 같은 {@link StoredLog}를 쓰는 다른 조회도 {@link #noiseColumn()}을 SELECT에 넣는다.
 */
@Component
@ApiRole
public class LogReader {

    static final String BODY_COLUMNS = "shape, toJSONString(data) AS remaining_json, method, result, err_text, reason, carrier_id, port_id, node, alarm_name";

    static final String WHERE = """
            WHERE ({allDevices:UInt8} = 1 OR device_id = {deviceId:String})
              AND event_time >= fromUnixTimestamp64Milli({fromMs:Int64}, 'UTC')
              AND event_time <  fromUnixTimestamp64Milli({toMs:Int64}, 'UTC')
            """;

    private static final String FIND = """
            SELECT device_id, source, toInt64(`offset`) AS offset_value, log_family, log_type,
                   toUnixTimestamp64Milli(event_time) AS event_ms, event_time_source,
                   level, event_group, event_name, parse_status, parse_error,
                   toUnixTimestamp64Micro(collected_at) AS collected_us,
                   toUnixTimestamp64Milli(stored_at) AS stored_ms,
                   '' AS data_json, '' AS raw, %s, %s
            FROM %s
            """ + WHERE + """
            %s
            ORDER BY event_time, device_id, source, `offset`
            LIMIT {limit:UInt32}
            """;

    /**
     * 결정 0055(0050 대체): FINAL도 같은 줄 묶기도 없이 물리 행을 그대로 센다. 병합 전 사본은 사본 수만큼 센다
     * (사본은 같은 원문이라 parse_status · level · noise_class가 같고, 병합이 곧 접는다).
     */
    private static final String SUMMARY = """
            SELECT parse_status, level, noise_class, count() AS n
            FROM (
                SELECT parse_status, level, %s
                FROM %s
            """ + WHERE + """
            )
            GROUP BY parse_status, level, noise_class
            ORDER BY parse_status, level, noise_class
            """;

    private final Client client;
    private final StoreProperties.Clickhouse props;
    private final ObjectMapper mapper;
    private final String noiseRules;
    private final String noiseColumn;
    private final String failureNoiseColumn;
    private final Map<NoiseFilter, String> findSql = new EnumMap<>(NoiseFilter.class);
    private final String summarySql;

    public LogReader(Client client, StoreProperties props, ObjectMapper mapper, NoiseRules rules) {
        this.client = client;
        this.props = props.clickhouse();
        this.mapper = mapper;
        this.noiseRules = rules.version();
        this.noiseColumn = rules.classExpression() + " AS noise_class";
        this.failureNoiseColumn = rules.classExpression(false) + " AS noise_class";
        for (NoiseFilter f : NoiseFilter.values()) {
            findSql.put(f, FIND.formatted(noiseColumn, BODY_COLUMNS, this.props.table(),
                    NoiseRules.filterCondition(f, "noise_class")));
        }
        this.summarySql = SUMMARY.formatted(noiseColumn, this.props.table());
    }

    /** 로그 SELECT에 넣을 노이즈 분류 열({@code <식> AS noise_class}). {@link #toStoredLog}가 읽는다. */
    String noiseColumn() {
        return noiseColumn;
    }

    String noiseColumn(boolean failures) { return failures ? failureNoiseColumn : noiseColumn; }

    LogBodyCodec.Decoded detailBody(String device, String source, long offset) {
        var rows = query("SELECT toUnixTimestamp64Milli(event_time) AS event_ms, level, event_group, event_name, "
                + BODY_COLUMNS + " FROM " + props.table() + DocumentedLogReader.BY_IDENTITY,
                Map.of("device", device, "source", source, "offset", offset));
        if (rows.isEmpty()) return null;
        var row = rows.getFirst();
        return LogBodyCodec.decode(row.getString("shape"), row.getString("remaining_json"), DocumentedLogReader.codecColumns(row));
    }

    public List<StoredLog> find(String deviceId, Instant from, Instant to, int limit, NoiseFilter noise) {
        Map<String, Object> params = window(deviceId, from, to);
        return onePerLine(limit, n -> {
            params.put("limit", n);
            return query(findSql.get(noise), params);
        }, r -> List.of(r.getString("device_id"), r.getString("source"), r.getLong("offset_value")))
                .stream().map(this::toStoredLog).toList();
    }

    /**
     * 결정 0055: FINAL 없이 읽은 목록에서 같은 줄(device_id, source, offset)의 물리 사본을 한 행만 남겨 {@code need}건까지 낸다.
     * 사본은 정렬 키가 같아 ORDER BY 결과에 붙어 나오므로 상위 n행만 보면 된다. SQL의 {@code LIMIT 1 BY}는 상위 n개 정렬을
     * 막아 기간 전체를 정렬한다(데모 1시간 전체 장비: 2GiB 초과) — 그래서 앱에서 거른다. 거른 만큼 모자라면 LIMIT을 늘려
     * 같은 쿼리를 다시 읽는다(정렬이 같아 앞부분이 같다). 사본은 드물어 보통 한 번에 끝난다.
     *
     * @param fetch 상위 n행을 정렬 순서대로 읽는다
     * @param line  행의 (device_id, source, offset)
     */
    static <T> List<T> onePerLine(int need, IntFunction<List<T>> fetch, Function<T, ?> line) {
        if (need <= 0) return List.of();
        int n = need;
        while (true) {
            List<T> raw = fetch.apply(n);
            Set<Object> seen = new HashSet<>();
            List<T> out = new ArrayList<>(Math.min(raw.size(), need));
            for (T row : raw) {
                if (seen.add(line.apply(row))) out.add(row);
                if (out.size() == need) return out;
            }
            if (raw.size() < n) return out;
            n += need - out.size();
        }
    }

    public LogSummary summarize(String deviceId, Instant from, Instant to) {
        Map<String, Long> byStatus = new LinkedHashMap<>();
        Map<String, Long> byNoise = new LinkedHashMap<>();
        Map<String, Long> byLevel = new java.util.TreeMap<>();
        byNoise.put(NoiseRules.NONE, 0L);
        byNoise.put(NoiseRules.PERIODIC, 0L);
        byNoise.put(NoiseRules.REPEAT, 0L);
        long total = 0;
        for (GenericRecord r : query(summarySql, window(deviceId, from, to))) {
            long n = r.getLong("n");
            byStatus.merge(r.getString("parse_status"), n, Long::sum);
            byNoise.merge(r.getString("noise_class"), n, Long::sum);
            byLevel.merge(levelKey(r.getString("level")), n, Long::sum);
            total += n;
        }
        return new LogSummary(total, byStatus, byNoise, noiseRules, byLevel);
    }

    /** 레벨이 없는 줄(형식 오류 등)은 NONE 으로 센다 — byLevel 의 합도 total(DSH-524) */
    static String levelKey(String level) {
        return level == null || level.isBlank() ? "NONE" : level;
    }

    List<GenericRecord> query(String sql, Map<String, Object> params) {
        return query(sql, params, null);
    }

    List<GenericRecord> query(String sql, Map<String, Object> params, String queryId) {
        return query(sql, params, queryId, props.queryTimeout());
    }

    /** timeout: 이 쿼리 한 번의 DB 실행 상한(초 단위로 올림, 최소 1초). 요청 전체 마감이 있는 검색이 남은 시간을 넘긴다. */
    List<GenericRecord> query(String sql, Map<String, Object> params, String queryId, java.time.Duration timeout) {
        return query(sql, params, queryId, timeout, Map.of());
    }

    /** extra: 이 쿼리에만 더하는 서버 설정(DSH-525 집계의 optimize_aggregation_in_order=1 등). 위 한도는 덮지 않는다. */
    List<GenericRecord> query(String sql, Map<String, Object> params, String queryId, java.time.Duration timeout,
                              Map<String, String> extra) {
        QuerySettings settings = new QuerySettings();
        extra.forEach(settings::serverSetting);
        if (queryId != null) settings.setQueryId(queryId);
        long seconds = Math.max(1, (timeout.toMillis() + 999) / 1000);
        settings.serverSetting("max_execution_time", String.valueOf(seconds));
        settings.serverSetting("max_memory_usage", String.valueOf(props.queryMaxMemoryBytes()));
        settings.serverSetting("max_threads", String.valueOf(props.queryMaxThreads()));
        settings.serverSetting("max_result_bytes", "8388608");
        settings.serverSetting("result_overflow_mode", "throw");
        settings.serverSetting("optimize_move_to_prewhere_if_final", "0");
        settings.serverSetting("output_format_json_quote_64bit_integers", "0");
        try {
            Map<String, Object> encoded = new LinkedHashMap<>();
            // HTTP String 파라미터는 ClickHouse의 Escaped 형식으로 읽힌다.
            // client-v2 0.10.0은 이를 인코딩하지 않으므로 정규식·사용자 값의 역슬래시를 보존한다.
            params.forEach((key, value) -> encoded.put(key, value instanceof String text
                    ? text.replace("\\", "\\\\").replace("\t", "\\t").replace("\n", "\\n")
                            .replace("\r", "\\r").replace("\0", "\\0")
                    : value));
            return client.queryAll(sql, encoded, settings);
        } catch (RuntimeException e) {
            throw StoreException.of("query", e);
        }
    }

    static Map<String, Object> window(String deviceId, Instant from, Instant to) {
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("deviceId", deviceId == null ? "" : deviceId);
        params.put("allDevices", deviceId == null ? 1 : 0);
        params.put("fromMs", from.toEpochMilli());
        params.put("toMs", to.toEpochMilli());
        return params;
    }

    StoredLog toStoredLog(GenericRecord r) {
        long collectedUs = r.getLong("collected_us");
        String shape = r.getString("shape");
        LogBodyCodec.Decoded decoded = shape == null || shape.isBlank() ? null
                : LogBodyCodec.decode(shape, r.getString("remaining_json"), DocumentedLogReader.codecColumns(r));
        return new StoredLog(
                r.getString("device_id"),
                r.getString("source"),
                r.getLong("offset_value"),
                r.getString("log_family"),
                r.getString("log_type"),
                Instant.ofEpochMilli(r.getLong("event_ms")),
                r.getString("event_time_source"),
                r.getString("level"),
                r.getString("event_group"),
                r.getString("event_name"),
                r.getString("parse_status"),
                r.getString("parse_error"),
                Instant.ofEpochSecond(Math.floorDiv(collectedUs, 1_000_000L), Math.floorMod(collectedUs, 1_000_000L) * 1000L),
                Instant.ofEpochMilli(r.getLong("stored_ms")),
                decoded == null ? parseData(r.getString("data_json")) : decoded.data(),
                decoded == null ? r.getString("raw") : decoded.raw(),
                r.getString("noise_class"));
    }

    private JsonNode parseData(String json) {
        // 원문을 해석하지 못했거나 data가 없으면 저장된 문자열은 비어 있다. {}와 구분한다.
        if (json == null || json.isBlank()) {
            return null;
        }
        try {
            JsonNode data = mapper.readTree(json);
            if (!data.isObject()) {
                throw new StoreException("stored data_json must be an object");
            }
            return data;
        } catch (JacksonException e) {
            throw StoreException.of("decode stored data_json", e);
        }
    }

    /**
     * 조회 결과 한 행. dataJson은 객체 또는 null, raw는 원문 그대로인 문자열이다.
     * noiseClass는 저장 값이 아니라 조회 때 계산한 분류(none · periodic · repeat, BUF-304).
     */
    public record StoredLog(String deviceId, String source, long offset, String logFamily, String logType,
                            Instant eventTime, String eventTimeSource, String level, String eventGroup,
                            String eventName, String parseStatus, String parseError, Instant collectedAt,
                            Instant storedAt, JsonNode dataJson, String raw, String noiseClass) {
    }

    /**
     * 물리 행 건수(결정 0055 — 병합 전 사본 포함)와 parse_status별 · 노이즈 분류별 · 레벨별(DSH-524) 건수. 세 분포의 합은 각각 total이다.
     * byNoiseClass는 none · periodic · repeat 세 키를 항상 담는다. byLevel은 있는 레벨만(레벨 없는 줄은 NONE).
     */
    public record LogSummary(long total, Map<String, Long> byParseStatus, Map<String, Long> byNoiseClass,
                             String noiseRules, Map<String, Long> byLevel) {
    }
}
