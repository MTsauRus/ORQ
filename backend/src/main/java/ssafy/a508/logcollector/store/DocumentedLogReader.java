package ssafy.a508.logcollector.store;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.LongSupplier;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import com.clickhouse.client.api.query.GenericRecord;
import io.micrometer.core.instrument.MeterRegistry;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;
import ssafy.a508.logcollector.api.DocumentedLogQuery;
import ssafy.a508.logcollector.api.DocumentedLogQuery.Cursor;
import ssafy.a508.logcollector.api.LogNotFoundException;
import ssafy.a508.logcollector.pipeline.NoiseRules;
import ssafy.a508.logcollector.role.ApiRole;

/** 검색은 가벼운 분리 컬럼만 읽고 상세 요청에서만 JSON/shape를 읽어 원문을 복원한다. */
@Component
@ApiRole
public class DocumentedLogReader {
    static final Set<String> PROMOTED = Set.of("mth", "result", "err", "reason", "carrier_id", "carrier", "port_id", "node", "name");
    static final String COLUMNS = """
            device_id, source, toInt64(`offset`) AS offset_value,
            toUnixTimestamp64Milli(event_time) AS event_ms,
            toUnixTimestamp64Micro(collected_at) AS collected_us,
            toUnixTimestamp64Milli(received_at) AS received_ms,
            toUnixTimestamp64Milli(stored_at) AS stored_ms,
            log_family, log_type, event_time_source, parse_status, parse_error,
            logger, level, event_group, event_name, grp, type, method, result, is_error,
            err_text, reason, carrier_id, port_id, node, alarm_code, alarm_name, search_text
            """;
    static final String CANDIDATE_COLUMNS = "device_id, source, toInt64(`offset`) AS offset_value, "
            + "toUnixTimestamp64Milli(event_time) AS event_ms";
    static final long MAX_RESULT_BYTES = 8L * 1024 * 1024;
    // 후보마다 바인딩이 4개(정상: device · 시각 · source · offset) 또는 3개(실패) 필요하다. 500개를 한 번에 보내면
    // HTTP form field 상한에 걸린다. 모든 선택 배열·data 조건의 바인딩 여유를 남기며 API의 limit 500은 여러 묶음으로 채운다.
    static final int CANDIDATE_BATCH_SIZE = 128;
    /**
     * 결정 0055(DSH-501): 2단계 · 상세는 FINAL 없이 읽고, 같은 줄(device_id, source, offset)의 물리 사본은 이 절로 한 행만
     * 남긴다. 사본끼리는 정렬 키가 같아 ORDER BY 앞 네 열이 같고, 마지막 열 stored_at으로 가장 늦게 저장된 사본을 고른다.
     */
    static final String ONE_PER_LINE = ", stored_at DESC LIMIT 1 BY device_id, source, `offset`";
    /** 시각 없이 식별자로 한 줄 찾기(상세): FINAL 대신 가장 늦게 저장된 사본 하나. */
    static final String BY_IDENTITY = " WHERE device_id={device:String} AND source={source:String} AND `offset`={offset:UInt64}"
            + " ORDER BY stored_at DESC LIMIT 1";
    /**
     * 결정 0046(DSH-501 후속, S15P31A508-166): 정상 테이블 2단계(후보 정렬 키로 전체 열 읽기)에서만 search_text 텍스트
     * 인덱스를 건너뛴다. 후보 identity로 기본 키가 범위를 이미 좁혀 인덱스가 건너뛸 그래뉼이 없고 posting 목록 읽기만
     * 더한다(같은 결과로 더 빠름). LIKE 조건은 그대로 평가되므로 결과는 같다. 1단계는 인덱스를 쓴다.
     */
    static final String VERIFY_SETTINGS = " SETTINGS ignore_data_skipping_indices = 'st_ng2'";
    /** DSH-501: 1단계 첫 시간 조각. 이후 두 배씩 넓힌다. */
    static final long FIRST_SLICE_MILLIS = 5 * 60 * 1000L;
    private final LogReader reader;
    private final String table;
    private final ObjectMapper mapper;
    private final QueryGate queries;
    private final Duration requestTimeout;
    private final LongSupplier nanoTime;

    @Autowired
    public DocumentedLogReader(LogReader reader, StoreProperties props, ObjectMapper mapper, MeterRegistry meters) {
        this(reader, props, mapper, meters, System::nanoTime);
    }

    DocumentedLogReader(LogReader reader, StoreProperties props, ObjectMapper mapper, MeterRegistry meters, LongSupplier nanoTime) {
        this.reader = reader;
        this.table = props.clickhouse().table();
        this.mapper = mapper;
        this.queries = new QueryGate("documented", 4, meters);
        this.requestTimeout = props.clickhouse().queryTimeout();
        this.nanoTime = nanoTime;
    }

    public Page search(DocumentedLogQuery query, boolean failures) {
        return searchSized(query, failures).page();
    }

    /** DSH-530 검색 + 응답 JSON 바이트(8 MiB 상한 검사에서 이미 센 값 — 캐시 무게 추정에 쓴다, 다시 직렬화하지 않는다) */
    public Sized searchSized(DocumentedLogQuery query, boolean failures) {
        queries.acquire();
        try {
            List<Map<String, Object>> found = searchRows(query, failures);
            boolean more = found.size() > query.limit();
            List<Map<String, Object>> rows = more ? List.copyOf(found.subList(0, query.limit())) : found;
            Map<String, Object> last = more ? rows.getLast() : null;
            Cursor next = last == null ? null : new Cursor(last.get("event_time").toString(),
                    (String) last.get("device_id"), (String) last.get("source"), (Long) last.get("offset"));
            Page page = new Page(rows, next);
            // rows 배열·키·커서까지 포함한 최종 응답의 한도도 유지한다.
            long bytes = mapper.writeValueAsBytes(next).length + 32;
            for (Map<String, Object> row : rows) bytes += mapper.writeValueAsBytes(row).length + 1L;
            if (bytes > MAX_RESULT_BYTES) throw new StoreException("search result byte limit reached");
            return new Sized(page, bytes);
        } finally {
            queries.release();
        }
    }

    /**
     * 1단계는 가벼운 열로 후보 정렬 키를 찾고, 2단계는 그 키로만 전체 열을 읽는다(결정 0055: FINAL 없음).
     * 2단계는 같은 필터를 다시 걸고 정상 테이블은 정렬 키 네 값 튜플(기본 키 그대로), 실패 테이블은 정렬 키
     * (device_id, source, offset) 튜플로 찾으며 같은 줄의 사본은 {@link #ONE_PER_LINE}로 한 행만 남긴다.
     * 후보는 2단계 전에 앱에서 같은 줄을 한 번만 남기고, 묶음을 넘는 사본은 {@code seen}이 거른다.
     * 각 묶음의 마지막 4키 L까지 읽었다면 [L, 이전 상한)의 모든 일치 행이 그 후보에 포함된다.
     * 부족하면 < L로 계속 읽으므로 사본 · 같은 시각의 경계로 페이지를 잘라 먹지 않는다.
     * <p>DSH-508: 묶음을 몇 번 돌든 요청 전체가 query-timeout 안에 끝나야 한다. 쿼리마다 남은 시간만 DB 상한으로 주고,
     * 다 쓰면 모은 행을 버리고 실패한다(일부 결과를 200으로 돌려주지 않는다).
     */
    private List<Map<String, Object>> searchRows(DocumentedLogQuery q, boolean failures) {
        int fetch = q.limit() + 1;
        List<Map<String, Object>> found = new ArrayList<>(fetch);
        Set<Identity> seen = new LinkedHashSet<>();
        long bytes = 0;
        String searchId = UUID.randomUUID().toString();
        long deadline = nanoTime.getAsLong() + requestTimeout.toNanos();
        SearchKey upper = null;
        while (found.size() < fetch) {
            // DSH-501: 페이지에 필요한 물리 후보(limit + 1)를 한 번의 1단계로 찾는다. 예전에는 128건씩 다시 찾아
            // 같은 시간대를 페이지마다 최대 4번 읽었다. 검증만 바인딩 상한 때문에 128개씩 나눈다.
            List<GenericRecord> candidates = candidates(q, failures, upper, fetch, searchId, deadline);
            if (candidates.isEmpty()) break;
            SearchKey chunkUpper = upper;
            for (int begin = 0; begin < candidates.size() && found.size() < fetch; begin += CANDIDATE_BATCH_SIZE) {
                List<GenericRecord> chunk = candidates.subList(begin, Math.min(begin + CANDIDATE_BATCH_SIZE, candidates.size()));
                // 중복 제거 전 물리 후보의 마지막 키와 행 수를 사용한다. 묶음마다 [lower, chunkUpper)의 후보가 모두 들어 있다.
                SearchKey lower = SearchKey.of(chunk.getLast());
                // 같은 줄의 물리 사본은 앱에서 먼저 한 번만 남긴다(LIMIT은 남은 서로 다른 줄 수).
                // 남은 개수만 LIMIT하면 이전 묶음과 겹친 줄이 그 자리를 차지해 같은 묶음의 유효 행을 건너뛸 수 있다.
                List<SearchKey> keys = distinctLines(chunk, failures);
                BuiltQuery verified = build(q, failures, true, chunkUpper, lower, keys, keys.size(), searchId, null, null);
                for (GenericRecord row : reader.query(verified.sql(), verified.parameters(), verified.queryId(), remaining(deadline))) {
                    SearchKey key = SearchKey.of(row);
                    if (seen.add(new Identity(key.device(), key.source(), key.offset()))) {
                        Map<String, Object> value = summary(row, failures);
                        bytes += mapper.writeValueAsBytes(value).length + 1L;
                        if (bytes > MAX_RESULT_BYTES) throw new StoreException("search result byte limit reached");
                        found.add(value);
                    }
                    if (found.size() == fetch) break;
                }
                chunkUpper = lower;
            }
            if (candidates.size() < fetch) break;
            upper = SearchKey.of(candidates.getLast());
        }
        return found;
    }

    /**
     * DSH-501: 1단계 물리 후보를 최신 시각부터 잘라 찾는다. 상한(커서 · 이전 묶음 · {@code to})에서 5분, 10분, 20분 …으로
     * 두 배씩 넓혀 가며 {@code need}건이 차거나 {@code from}에 닿을 때까지 읽는다. 조각은 겹치지 않고 내려가므로
     * 이어 붙인 결과는 기간 전체를 한 번에 읽은 결과의 앞 {@code need}건과 같다. 결과가 많으면 끝쪽 몇 분만 읽는다.
     * 조각마다 DSH-508의 요청 전체 마감에서 남은 시간만 쓴다.
     */
    private List<GenericRecord> candidates(DocumentedLogQuery q, boolean failures, SearchKey upper, int need,
                                           String searchId, long deadline) {
        long from = q.from().toEpochMilli();
        long hi = q.to().toEpochMilli();
        Cursor cursor = q.request().cursor();
        if (cursor != null) hi = Math.min(hi, Instant.parse(cursor.event_time()).toEpochMilli() + 1);
        if (upper != null) hi = Math.min(hi, upper.time() + 1);
        List<GenericRecord> out = new ArrayList<>(need);
        long length = FIRST_SLICE_MILLIS;
        while (hi > from && out.size() < need) {
            long lo = Math.max(from, hi - length);
            BuiltQuery slice = build(q, failures, false, upper, null, null, need - out.size(), searchId, lo, hi);
            out.addAll(reader.query(slice.sql(), slice.parameters(), slice.queryId(), remaining(deadline)));
            hi = lo;
            length = length > Long.MAX_VALUE / 2 ? Long.MAX_VALUE : length * 2;
        }
        return out;
    }

    /** 마감까지 남은 시간. 없으면 다음 쿼리를 보내지 않고 실패한다. */
    private Duration remaining(long deadline) {
        long left = deadline - nanoTime.getAsLong();
        if (left <= 0) throw new StoreException("search time limit reached");
        return Duration.ofNanos(left);
    }

    BuiltQuery build(DocumentedLogQuery q, boolean failures) {
        return build(q, failures, true, null, null, null, q.limit() + 1, null, null, null);
    }

    /**
     * 2단계 전에 같은 줄을 한 번만 남긴다(처음 것 = 최신 순서상 앞). 정상 테이블은 정렬 키 네 값이 같으면 같은 줄이고
     * (event_time은 원문 시각이라 사본끼리 같다, 결정 0049), 실패 테이블은 정렬 키 (device_id, source, offset)로 본다.
     */
    private static List<SearchKey> distinctLines(List<GenericRecord> chunk, boolean failures) {
        Map<Object, SearchKey> lines = new LinkedHashMap<>();
        for (GenericRecord row : chunk) {
            SearchKey key = SearchKey.of(row);
            lines.putIfAbsent(failures ? new Identity(key.device(), key.source(), key.offset()) : key, key);
        }
        return List.copyOf(lines.values());
    }

    /** {@code sliceFrom}/{@code sliceTo}: 1단계 시간 조각 [from, to)(밀리초). null이면 요청 기간 전체. */
    private BuiltQuery build(DocumentedLogQuery q, boolean failures, boolean fullRows,
                             SearchKey upper, SearchKey lower, List<SearchKey> candidates, int fetch, String searchId,
                             Long sliceFrom, Long sliceTo) {
        var r = q.request();
        Map<String, Object> p = new LinkedHashMap<>();
        p.put("from", sliceFrom != null ? sliceFrom : q.from().toEpochMilli());
        p.put("to", sliceTo != null ? sliceTo : q.to().toEpochMilli());
        p.put("limit", fetch);
        String stage = !fullRows ? "/* sto403_candidates */ " : candidates != null ? "/* sto403_verified */ " : "";
        // 1단계 후보는 identity · 시각만 쓴다. 노이즈 분류식(JSON 값을 행마다 읽음)은 노이즈 조건이 있을 때만 계산한다.
        boolean noise = fullRows || q.noise() != ssafy.a508.logcollector.pipeline.NoiseFilter.INCLUDE;
        StringBuilder sql = new StringBuilder("SELECT ").append(stage)
                .append(searchId == null ? "" : "/* sto403_search=" + searchId + " */ ")
                .append(fullRows ? COLUMNS : CANDIDATE_COLUMNS)
                .append(noise ? ", " + reader.noiseColumn(failures) : "").append(fullRows && failures ? ", failure_reason" : "")
                .append(" FROM ").append(failures ? "log_failures" : table);
        filters(sql, p, q, failures);
        if (r.cursor() != null) {
            Cursor c = r.cursor();
            p.put("cursor_time", Instant.parse(c.event_time()).toEpochMilli());
            p.put("cursor_device", c.device_id()); p.put("cursor_source", c.source()); p.put("cursor_offset", c.offset());
            sql.append(" AND event_time <= fromUnixTimestamp64Milli({cursor_time:Int64}, 'UTC')")
                    .append(" AND (event_time, device_id, source, `offset`) < (fromUnixTimestamp64Milli({cursor_time:Int64}, 'UTC'), {cursor_device:String}, {cursor_source:String}, {cursor_offset:UInt64})");
        }
        if (upper != null) bound(sql, p, "scan_upper", upper, false);
        if (lower != null) bound(sql, p, "scan_lower", lower, true);
        if (candidates != null) {
            // 결정 0055: 후보를 정렬 키 튜플로 찾는다(정상 = 기본 키 네 값이라 그 그래뉼만 읽는다). 필터는 사본마다 다시 건다.
            List<String> tuples = new ArrayList<>();
            int index = 0;
            for (SearchKey key : candidates) {
                String prefix = "candidate" + index++;
                p.put(prefix + "_device", key.device());
                if (!failures) p.put(prefix + "_time", key.time());
                p.put(prefix + "_source", key.source()); p.put(prefix + "_offset", key.offset());
                tuples.add("({" + prefix + "_device:String},"
                        + (failures ? "" : "fromUnixTimestamp64Milli({" + prefix + "_time:Int64}, 'UTC'),")
                        + "{" + prefix + "_source:String},{" + prefix + "_offset:UInt64})");
            }
            sql.append(failures ? " AND (device_id, source, `offset`) IN (" : " AND (device_id, event_time, source, `offset`) IN (")
                    .append(String.join(",", tuples)).append(')');
        }
        sql.append(" ORDER BY event_time DESC, device_id DESC, source DESC, `offset` DESC")
                .append(fullRows ? ONE_PER_LINE : "").append(" LIMIT {limit:UInt32}");
        if (candidates != null && !failures) sql.append(VERIFY_SETTINGS);
        String queryId = searchId == null ? null : "sto403-search-" + searchId + "-"
                + (fullRows ? "verified" : "candidates") + "-" + UUID.randomUUID();
        return new BuiltQuery(sql.toString(), p, queryId);
    }

    /**
     * 검색 조건 → WHERE(기간 · 분류 · 내용 · data · 노이즈). 목록 검색과 DSH-525 집계가 같은 식을 쓴다.
     * {@code from} · {@code to} 바인딩은 호출하는 쪽이 넣는다. {@code noise_class}는 SELECT의 분류 열 별칭이다.
     */
    static void filters(StringBuilder sql, Map<String, Object> p, DocumentedLogQuery q, boolean failures) {
        var r = q.request();
        sql.append(" WHERE event_time >= fromUnixTimestamp64Milli({from:Int64}, 'UTC')")
                .append(" AND event_time < fromUnixTimestamp64Milli({to:Int64}, 'UTC')");
        in(sql, p, "device_id", r.device_ids()); in(sql, p, "logger", r.loggers());
        in(sql, p, "level", r.levels()); in(sql, p, "grp", r.groups()); in(sql, p, "type", r.types());
        equal(sql, p, "method", r.method(), "String"); equal(sql, p, "node", r.node(), "Int32");
        equal(sql, p, "alarm_code", r.alarm_code(), "Int32");
        if (Boolean.TRUE.equals(r.only_errors()) || errorLevelsOnly(r.levels())) {
            // DSH-501: level 에는 인덱스가 없다(008 level_set 전). ERROR · FATAL만 찾으면 is_error(= level IN ('ERROR','FATAL'),
            // 실패 테이블은 result='fail'도 포함)의 minmax 인덱스로 오류가 없는 그래뉼을 건너뛴다. level 조건은 그대로라
            // 결과는 같다.
            sql.append(" AND is_error = 1");
        }
        if (r.text() != null) {
            p.put("text", "%" + escapeLike(r.text()) + "%");
            sql.append(" AND search_text LIKE {text:String}");
        }
        if (r.message() != null) {
            p.put("message", "%" + escapeLike(r.message()) + "%");
            sql.append(" AND (err_text LIKE {message:String} OR reason LIKE {message:String})");
        }
        identifier(sql, p, "carrier_id", r.carrier_id()); identifier(sql, p, "port_id", r.port_id());
        if (r.data() != null) for (int i = 0; i < r.data().size(); i++) {
            var condition = r.data().get(i);
            String[] path = condition.path().split("\\.");
            String name = "value" + i;
            JsonNode value = condition.value();
            // DataByType 허용 경로만 받는다. 승격된 필드는 각각의 컬럼 필터로 검색한다.
            String expression;
            String kind;
            if (failures) {
                List<String> keys = new ArrayList<>();
                for (int j = 0; j < path.length; j++) {
                    String key = "path" + i + "_" + j; p.put(key, path[j]); keys.add("{" + key + ":String}");
                }
                String args = (failures ? "failure_data, " : "data_json, ") + String.join(", ", keys);
                kind = value.isString() ? "String" : value.isBoolean() ? "UInt8" : "Float64";
                String types = value.isString() ? "('String')" : value.isBoolean() ? "('Bool')" : "('Int64','UInt64','Double')";
                sql.append(" AND JSONType(").append(args).append(") IN ").append(types);
                expression = (value.isString() ? "JSONExtractString(" : value.isBoolean() ? "JSONExtractBool(" : "JSONExtractFloat(") + args + ")";
            } else {
                String subcolumn = "data.`" + String.join("`.`", path) + "`";
                kind = value.isString() ? "String" : value.isBoolean() ? "UInt8" : "Float64";
                expression = value.isString() ? "dynamicElement(" + subcolumn + ", 'String')"
                        : value.isBoolean() ? "dynamicElement(" + subcolumn + ", 'Bool')"
                        : "coalesce(toFloat64(dynamicElement(" + subcolumn + ", 'Int64')), toFloat64(dynamicElement(" + subcolumn
                                + ", 'UInt64')), dynamicElement(" + subcolumn + ", 'Float64'))";
            }
            // 중첩 숫자 삼항식은 1/0까지 Double로 승격시켜 UInt8 바인딩을 깨뜨린다.
            if (value.isString()) p.put(name, value.asString());
            else if (value.isBoolean()) p.put(name, value.asBoolean() ? 1 : 0);
            else p.put(name, value.asDouble());
            sql.append(" AND ").append(expression).append(' ').append(condition.op()).append(" {").append(name).append(':').append(kind).append('}');
        }
        sql.append(NoiseRules.filterCondition(q.noise(), "noise_class"));
    }

    static boolean errorLevelsOnly(List<String> levels) {
        return levels != null && !levels.isEmpty() && levels.stream().allMatch(l -> "ERROR".equals(l) || "FATAL".equals(l));
    }

    private static void bound(StringBuilder sql, Map<String, Object> p, String prefix, SearchKey key, boolean lower) {
        p.put(prefix + "_time", key.time()); p.put(prefix + "_device", key.device());
        p.put(prefix + "_source", key.source()); p.put(prefix + "_offset", key.offset());
        String time = "fromUnixTimestamp64Milli({" + prefix + "_time:Int64}, 'UTC')";
        sql.append(" AND event_time ").append(lower ? ">= " : "<= ").append(time)
                .append(" AND (event_time, device_id, source, `offset`) ").append(lower ? ">= (" : "< (")
                .append(time).append(", {").append(prefix).append("_device:String}, {")
                .append(prefix).append("_source:String}, {").append(prefix).append("_offset:UInt64})");
    }

    private record Identity(String device, String source, long offset) { }
    private record SearchKey(long time, String device, String source, long offset) {
        static SearchKey of(GenericRecord row) {
            return new SearchKey(row.getLong("event_ms"), row.getString("device_id"),
                    row.getString("source"), row.getLong("offset_value"));
        }
    }

    public Map<String, Object> detail(String device, String source, long offset, String storage) {
        Map<String, Object> p = Map.of("device", device, "source", source, "offset", offset);
        String where = BY_IDENTITY;
        List<GenericRecord> normal = "failed".equals(storage) ? List.of() : reader.query("SELECT " + COLUMNS + ", " + reader.noiseColumn()
                + ", shape, toJSONString(data) AS remaining_json FROM " + table + where, p);
        List<GenericRecord> failed = "stored".equals(storage) ? List.of() : reader.query("SELECT " + COLUMNS + ", " + reader.noiseColumn(true)
                + ", failure_reason, data_json, raw FROM log_failures" + where, p);
        if (normal.isEmpty() && failed.isEmpty()) throw new LogNotFoundException("no stored log at this identity");
        boolean failure = normal.isEmpty() || (!failed.isEmpty() && failed.getFirst().getLong("stored_ms") >= normal.getFirst().getLong("stored_ms"));
        GenericRecord row = (failure ? failed : normal).getFirst();
        Map<String, Object> result = summary(row, failure);
        JsonNode data;
        if (failure) {
            result.put("raw", row.getString("raw"));
            String json = row.getString("data_json");
            try { data = json == null || json.isBlank() ? null : mapper.readTree(json); }
            catch (tools.jackson.core.JacksonException invalid) { data = null; }
        } else {
            var decoded = LogBodyCodec.decode(row.getString("shape"), row.getString("remaining_json"), codecColumns(row));
            result.put("raw", decoded.raw());
            data = decoded.data();
        }
        if (data instanceof ObjectNode object) {
            ObjectNode remaining = object.deepCopy();
            PROMOTED.forEach(remaining::remove);
            result.put("data", remaining);
        } else result.put("data", null);
        return result;
    }

    static Map<String, Object> codecColumns(GenericRecord row) {
        Map<String, Object> columns = new LinkedHashMap<>();
        columns.put("event_time", Instant.ofEpochMilli(row.getLong("event_ms")));
        for (String key : List.of("level", "event_group", "event_name", "method", "result", "err_text", "reason", "carrier_id", "port_id", "alarm_name"))
            columns.put(key, row.getString(key));
        columns.put("node", row.getObject("node"));
        return columns;
    }

    private static Map<String, Object> summary(GenericRecord row, boolean failure) {
        Map<String, Object> result = new LinkedHashMap<>();
        for (String key : List.of("device_id", "source", "log_family", "log_type", "event_time_source", "parse_status", "parse_error", "logger", "level", "grp", "type", "method", "result", "err_text", "reason", "carrier_id", "port_id", "alarm_name", "search_text", "noise_class"))
            result.put(key, row.getString(key));
        result.put("offset", row.getLong("offset_value"));
        result.put("event_time", Instant.ofEpochMilli(row.getLong("event_ms")));
        long us = row.getLong("collected_us");
        result.put("collected_at", Instant.ofEpochSecond(Math.floorDiv(us, 1_000_000), Math.floorMod(us, 1_000_000) * 1000));
        result.put("received_at", Instant.ofEpochMilli(row.getLong("received_ms")));
        result.put("stored_at", Instant.ofEpochMilli(row.getLong("stored_ms")));
        for (String key : List.of("node", "alarm_code")) result.put(key, row.getObject(key));
        result.put("is_error", row.getInteger("is_error"));
        result.put("storage_status", failure ? "failed" : "stored");
        if (failure) result.put("failure_reason", row.getString("failure_reason"));
        return result;
    }

    static String escapeLike(String text) { return text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_"); }
    private static void in(StringBuilder sql, Map<String, Object> p, String column, List<String> values) {
        if (values == null || values.isEmpty()) return;
        List<String> keys = new ArrayList<>();
        for (int i = 0; i < values.size(); i++) {
            String key = column + i; p.put(key, values.get(i)); keys.add("{" + key + ":String}");
        }
        sql.append(" AND ").append(column).append(" IN [").append(String.join(",", keys)).append(']');
    }
    private static void equal(StringBuilder sql, Map<String, Object> p, String key, Object value, String type) {
        if (value == null) return;
        p.put(key, value); sql.append(" AND ").append(key).append(" = {").append(key).append(':').append(type).append('}');
    }
    private static void identifier(StringBuilder sql, Map<String, Object> p, String key, DocumentedLogQuery.IdMatch match) {
        if (match == null) return;
        if (match.match().equals("exact")) equal(sql, p, key, match.value(), "String");
        else { p.put(key, escapeLike(match.value()) + "%"); sql.append(" AND ").append(key).append(" LIKE {").append(key).append(":String}"); }
    }
    record BuiltQuery(String sql, Map<String, Object> parameters, String queryId) { }
    public record Page(List<Map<String, Object>> rows, Cursor next_cursor) { }
    /** 검색 페이지와 그 응답 JSON 바이트(압축 전). 응답 형식에는 들어가지 않는다. */
    public record Sized(Page page, long jsonBytes) { }
}
