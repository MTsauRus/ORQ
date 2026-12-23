package ssafy.a508.logcollector.store;

import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

import org.springframework.stereotype.Component;
import com.clickhouse.client.api.query.GenericRecord;
import io.micrometer.core.instrument.MeterRegistry;
import ssafy.a508.logcollector.api.LogStatsQuery;
import ssafy.a508.logcollector.role.ApiRole;

/**
 * DSH-525: 검색 조건과 같은 기준의 정확한 전체 · 장비별 · 시간대별(· 실패 사유별) 건수.
 *
 * <p>결정 0055(DSH-501, 0045 대체): FINAL도, 식별자 묶기도 없이 조건에 맞는 물리 행을 그대로 센다. 병합 전 물리 사본
 * (재소비 · 재전송으로 같은 줄이 두 번 저장된 것)은 사본 수만큼 센다. 식별자 묶기보다 훨씬 가볍다.
 * 사본 내용 비교(STATS_CONFLICT)도 없앴다. 사본은 병합이 접으면서 줄어든다.
 *
 * <p>WHERE는 목록 검색과 같은 {@link DocumentedLogReader#filters}로 만든다. GROUPING SETS 한 번으로 세 합계를 내서 서로
 * 구조적으로 일치한다(격리 DB에서 실제 검색 목록과 대조함, bench/store/stats). 행 구분은 grouping()으로 한다 — 묶이지 않은
 * 키 자리의 '' · epoch를 실제 값과 헷갈리지 않게.
 *
 * <p>실패는 근사값으로 대신하지 않는다. 시간 초과 504 STATS_TIMEOUT · 메모리 초과 503 STATS_MEMORY_LIMIT ·
 * 동시 실행 상한 503 STATS_BUSY · 그 밖 503 STORE_UNAVAILABLE. 목록 검색과 동시 실행 한도를 나눠 검색을 막지 않는다.
 * {@code computed_at}은 집계를 실행한 서버 시각이며 스냅샷이 아니다.
 */
@Component
@ApiRole
public class LogStatsReader {
    /** 집계 동시 실행 상한. 목록 검색(4)과 별도. */
    static final int CONCURRENCY = 2;
    /** grouping()을 표준 SQL 의미(0 = 그 열로 묶임)로 고정한다. 꺼져 있으면 장비별 · 시간대별 행의 구분이 뒤집힌다. */
    static final Map<String, String> SETTINGS = Map.of("force_grouping_standard_compatibility", "1");
    private static final int TIMEOUT_CODE = 159;
    private static final int MEMORY_CODE = 241;

    private final LogReader reader;
    private final String table;
    private final StoreProperties.Clickhouse props;
    private final QueryGate gate;
    private final Clock clock;

    public LogStatsReader(LogReader reader, StoreProperties props, MeterRegistry meters, Clock clock) {
        this.reader = reader;
        this.props = props.clickhouse();
        this.table = this.props.table();
        this.gate = new QueryGate("stats", CONCURRENCY, meters);
        this.clock = clock;
    }

    public Map<String, Object> stats(LogStatsQuery query, boolean failures) {
        try {
            gate.acquire();
        } catch (StoreException busy) {
            throw StatsException.busy();
        }
        try {
            Built built = build(query, failures);
            Instant computedAt = clock.instant().truncatedTo(ChronoUnit.MILLIS);
            List<GenericRecord> rows;
            try {
                rows = reader.query(built.sql(), built.parameters(), built.queryId(), props.queryTimeout(), SETTINGS);
            } catch (StoreException e) {
                if (e.serverCode() == TIMEOUT_CODE) throw StatsException.timeout();
                if (e.serverCode() == MEMORY_CODE) throw StatsException.memory();
                throw e;
            }
            return response(query, failures, rows, computedAt);
        } finally {
            gate.release();
        }
    }

    Built build(LogStatsQuery query, boolean failures) {
        var q = query.search();
        Map<String, Object> p = new LinkedHashMap<>();
        p.put("from", q.from().toEpochMilli());
        p.put("to", q.to().toEpochMilli());
        p.put("stats_bucket_s", query.bucketMs() / 1000);
        // 노이즈 분류식(JSON 값을 행마다 읽음)은 노이즈 조건이 있을 때만 계산한다(세는 값에는 쓰지 않는다).
        // 결정 0055: 조건에 맞는 물리 행을 그대로 센다(식별자 묶기 · FINAL 없음). WHERE는 목록 검색과 글자 그대로 같다.
        StringBuilder inner = new StringBuilder("SELECT device_id, event_time, is_error, ")
                .append("toStartOfInterval(event_time, INTERVAL {stats_bucket_s:UInt32} SECOND) AS stats_bucket")
                .append(failures ? ", failure_reason" : "")
                .append(q.noise() != ssafy.a508.logcollector.pipeline.NoiseFilter.INCLUDE ? ", " + reader.noiseColumn(failures) : "")
                .append(" FROM ").append(failures ? "log_failures" : table);
        DocumentedLogReader.filters(inner, p, q, failures);
        String sets = failures ? "((), (device_id), (stats_bucket), (failure_reason))" : "((), (device_id), (stats_bucket))";
        String sql = "SELECT /* dsh525_stats */ grouping(device_id) AS g_device, grouping(stats_bucket) AS g_bucket"
                + (failures ? ", grouping(failure_reason) AS g_reason, failure_reason" : "")
                + ", device_id, toUnixTimestamp(stats_bucket) * 1000 AS bucket_ms, count() AS total,"
                + " countIf(is_error = 1) AS errors, toUnixTimestamp64Milli(maxIf(event_time, is_error = 1)) AS last_error_ms"
                + " FROM (" + inner + ") GROUP BY GROUPING SETS " + sets;
        return new Built(sql, p, "dsh525-stats-" + UUID.randomUUID());
    }

    /** grouping() = 0이면 그 열로 묶인 행이다(표준 SQL 의미). 세 합계가 맞지 않으면 숫자를 내지 않고 실패한다. */
    static Map<String, Object> response(LogStatsQuery query, boolean failures, List<GenericRecord> rows, Instant computedAt) {
        long fromMs = query.search().from().toEpochMilli();
        long toMs = query.search().to().toEpochMilli();
        long size = query.bucketMs();
        long total = 0, errors = 0;
        boolean sawTotal = false;
        List<Device> devices = new ArrayList<>();
        Map<Long, long[]> buckets = new TreeMap<>();
        List<Map<String, Object>> reasons = new ArrayList<>();
        for (GenericRecord r : rows) {
            int gd = r.getInteger("g_device"), gb = r.getInteger("g_bucket"), gr = failures ? r.getInteger("g_reason") : 1;
            long n = r.getLong("total"), e = r.getLong("errors");
            if (gd == 1 && gb == 1 && gr == 1) { total = n; errors = e; sawTotal = true; }
            else if (gd == 0) devices.add(new Device(r.getString("device_id"), n, e, e > 0 ? r.getLong("last_error_ms") : null));
            else if (gb == 0) {
                long start = r.getLong("bucket_ms");
                if (start + size <= fromMs || start >= toMs || Math.floorMod(start, size) != 0)
                    throw new StoreException("stats bucket outside the window");
                buckets.put(start, new long[]{n, e});
            } else if (gr == 0) {
                Map<String, Object> reason = new LinkedHashMap<>();
                reason.put("failure_reason", r.getString("failure_reason"));
                reason.put("total", n);
                reasons.add(reason);
            }
        }
        // 0건이면 GROUP BY ()도 행을 내지 않을 수 있다(서버 설정에 따라). 그때는 전부 0이다.
        if (!sawTotal && (!devices.isEmpty() || !buckets.isEmpty() || !reasons.isEmpty()))
            throw new StoreException("stats total row missing");
        long deviceSum = devices.stream().mapToLong(Device::total).sum();
        long bucketSum = buckets.values().stream().mapToLong(v -> v[0]).sum();
        long reasonSum = reasons.stream().mapToLong(m -> (Long) m.get("total")).sum();
        if (deviceSum != total || bucketSum != total || (failures && reasonSum != total))
            throw new StoreException("stats totals do not match");

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("from", query.search().from().toString());
        out.put("to", query.search().to().toString());
        out.put("computed_at", computedAt.toString());
        out.put("bucket_ms", size);
        out.put("total", total);
        if (!failures) out.put("errors", errors);
        Comparator<Device> order = failures
                ? Comparator.comparingLong(Device::total).reversed().thenComparing(Device::id)
                : Comparator.comparingLong(Device::errors).reversed()
                        .thenComparing(Comparator.comparingLong(Device::total).reversed()).thenComparing(Device::id);
        out.put("devices", devices.stream().sorted(order).map(d -> {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("device_id", d.id());
            m.put("total", d.total());
            if (!failures) {
                m.put("errors", d.errors());
                m.put("last_error_at", d.lastErrorMs() == null ? null : Instant.ofEpochMilli(d.lastErrorMs()).toString());
            }
            return m;
        }).toList());
        List<Map<String, Object>> filled = new ArrayList<>();
        for (long start = Math.floorDiv(fromMs, size) * size; start < toMs; start += size) {
            long[] v = buckets.getOrDefault(start, new long[]{0, 0});
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("start", Instant.ofEpochMilli(Math.max(start, fromMs)).toString());
            m.put("end", Instant.ofEpochMilli(Math.min(start + size, toMs)).toString());
            m.put("total", v[0]);
            if (!failures) m.put("errors", v[1]);
            filled.add(m);
        }
        out.put("buckets", filled);
        if (failures) {
            reasons.sort(Comparator.<Map<String, Object>>comparingLong(m -> (Long) m.get("total")).reversed()
                    .thenComparing(m -> (String) m.get("failure_reason")));
            out.put("reasons", reasons);
        }
        return out;
    }

    private record Device(String id, long total, long errors, Long lastErrorMs) { }
    record Built(String sql, Map<String, Object> parameters, String queryId) { }
}
