package ssafy.a508.logcollector.store;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.*;

import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.query.GenericRecord;
import com.clickhouse.client.api.query.QuerySettings;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

import ssafy.a508.logcollector.api.DocumentedLogQuery;
import ssafy.a508.logcollector.pipeline.NoiseRules;

/**
 * B-1 검증 하네스(레포 밖). dev 577c1c2의 실제 DocumentedLogReader로 목록을 끝까지 넘기고,
 * 같은 build()가 만든 WHERE를 그대로 감싼 집계 SQL(A: GROUPING SETS, B: 분리)을 같은 LogReader.query 설정으로 실행한다.
 */
public class StatsHarness {
    static ObjectMapper M = new ObjectMapper();
    static DocumentedLogReader dlr; static LogReader reader; static Client client;

    public static void main(String[] a) throws Exception {
        String url = a[0]; Path casesFile = Path.of(a[1]); Path out = Path.of(a[2]); String rules = Files.readString(Path.of(a[3]));
        long memBytes = a.length > 4 ? Long.parseLong(a[4]) : 268435456L;
        var ch = new StoreProperties.Clickhouse(url, "default", "", "oht", "logs_v2", Duration.ofSeconds(30), Duration.ofSeconds(10),
                Duration.ofSeconds(5), null, memBytes, 2, 3, null, StoreProperties.Clickhouse.InsertFormat.JSON_EACH_ROW);
        var props = new StoreProperties(ch);
        client = StoreConfig.buildQueryClient(ch);
        reader = new LogReader(client, props, M, new NoiseRules(M, rules));
        dlr = new DocumentedLogReader(reader, props, M, new SimpleMeterRegistry());
        List<Object> results = new ArrayList<>();
        for (JsonNode c : M.readTree(Files.readString(casesFile))) {
            Map<String, Object> r = new LinkedHashMap<>();
            r.put("name", c.get("name").asString());
            try { r.putAll(run(c)); } catch (Exception e) { r.put("exception", e.getClass().getSimpleName() + ": " + e.getMessage()); }
            results.add(r);
        }
        Files.writeString(out, M.writerWithDefaultPrettyPrinter().writeValueAsString(results));
        client.close();
    }

    static DocumentedLogQuery query(JsonNode req, Integer limit, Map<String, Object> cursor) {
        ObjectNode n = ((ObjectNode) req).deepCopy();
        if (limit != null) n.put("limit", limit);
        if (cursor != null) n.set("cursor", M.valueToTree(cursor));
        DocumentedLogQuery.Request r = M.treeToValue(n, DocumentedLogQuery.Request.class);
        return DocumentedLogQuery.of(r, Clock.systemUTC());
    }

    static Map<String, Object> run(JsonNode c) {
        boolean failed = "failed".equals(c.get("track").asString());
        long bucketMs = c.get("bucket_s").asLong() * 1000;
        JsonNode req = c.get("request");
        Map<String, Object> out = new LinkedHashMap<>();
        // 1) 목록: 실제 search()를 next_cursor가 없을 때까지
        Agg list = new Agg(); Set<String> ids = new HashSet<>(); int pages = 0; Map<String, Object> cursor = null;
        do {
            DocumentedLogReader.Page p = dlr.search(query(req, 500, cursor), failed); pages++;
            for (Map<String, Object> row : p.rows()) {
                String id = row.get("device_id") + "|" + row.get("source") + "|" + row.get("offset");
                if (!ids.add(id)) out.put("list_duplicate_identity", id);
                long t = ((Instant) row.get("event_time")).toEpochMilli();
                list.add((String) row.get("device_id"), Math.floorDiv(t, bucketMs) * bucketMs, t,
                        ((Number) row.get("is_error")).intValue() == 1, failed ? (String) row.get("failure_reason") : null);
            }
            var nc = p.next_cursor();
            cursor = nc == null ? null : Map.of("event_time", nc.event_time(), "device_id", nc.device_id(), "source", nc.source(), "offset", nc.offset());
        } while (cursor != null);
        out.put("list_pages", pages); out.put("list", list.json(failed));
        // 2) 같은 build()의 WHERE를 감싼 집계
        DocumentedLogQuery q = query(req, 1, null);
        var built = dlr.build(q, failed);
        String inner = inner(built.sql(), failed);
        Map<String, Object> p = new LinkedHashMap<>(built.parameters());
        p.put("stats_bucket_s", bucketMs / 1000);
        out.put("statsA", runA(inner, p, failed, Map.of()).json(failed));
        out.put("statsB", runB(inner, p, failed).json(failed));
        // 3) 변형: FINAL 앞 PREWHERE 허용, 정확 모드 끔 — 결과가 달라지는지(설정 근거)
        out.put("variant_prewhere_if_final_1", runA(inner, p, failed, Map.of("optimize_move_to_prewhere_if_final", "1")).json(failed));
        out.put("variant_exact_mode_0", runA(inner, p, failed, Map.of("use_skip_indexes_if_final_exact_mode", "0")).json(failed));
        out.put("stats_sql", statsSql(inner, failed));
        return out;
    }

    /** build() SQL에서 SELECT 열 목록을 집계에 필요한 열로 바꾸고 ORDER BY · LIMIT를 뗀다. WHERE · FROM ... FINAL은 그대로. */
    static String inner(String sql, boolean failed) {
        int from = sql.indexOf(" FROM " + (failed ? "log_failures" : "logs_v2"));
        int order = sql.lastIndexOf(" ORDER BY event_time DESC");
        if (from < 0 || order < 0) throw new IllegalStateException("unexpected build() SQL shape");
        String noise = failed ? reader.noiseColumn(true) : reader.noiseColumn(false);
        String cols = "device_id, event_time, is_error, " + (failed ? "failure_reason, " : "")
                + "toStartOfInterval(event_time, INTERVAL {stats_bucket_s:UInt32} SECOND) AS stats_bucket, " + noise;
        return "SELECT " + cols + sql.substring(from, order);
    }

    static String statsSql(String inner, boolean failed) {
        String sets = failed ? "((), (device_id), (stats_bucket), (failure_reason))" : "((), (device_id), (stats_bucket))";
        return "SELECT grouping(device_id) AS g_device, grouping(stats_bucket) AS g_bucket"
                + (failed ? ", grouping(failure_reason) AS g_reason, failure_reason" : "")
                + ", device_id, toUnixTimestamp(stats_bucket) * 1000 AS bucket_ms, count() AS total, countIf(is_error = 1) AS errors,"
                + " toUnixTimestamp64Milli(maxIf(event_time, is_error = 1)) AS last_error_ms"
                + " FROM (" + inner + ") GROUP BY GROUPING SETS " + sets;
    }

    static List<GenericRecord> q(String sql, Map<String, Object> p, Map<String, String> extra) {
        if (extra.isEmpty()) return reader.query(sql, p, null);
        // LogReader.query와 같은 설정 + 변형 한 개(검증용)
        QuerySettings s = new QuerySettings();
        s.serverSetting("max_execution_time", "10"); s.serverSetting("max_memory_usage", "268435456");
        s.serverSetting("max_threads", "2"); s.serverSetting("max_result_bytes", "8388608"); s.serverSetting("result_overflow_mode", "throw");
        s.serverSetting("optimize_move_to_prewhere_if_final", "0"); s.serverSetting("output_format_json_quote_64bit_integers", "0");
        extra.forEach(s::serverSetting);
        Map<String, Object> enc = new LinkedHashMap<>();
        p.forEach((k, v) -> enc.put(k, v instanceof String t ? t.replace("\\", "\\\\").replace("\t", "\\t").replace("\n", "\\n").replace("\r", "\\r").replace("\0", "\\0") : v));
        return client.queryAll(sql, enc, s);
    }

    static Agg runA(String inner, Map<String, Object> p, boolean failed, Map<String, String> extra) {
        Agg g = new Agg();
        for (GenericRecord r : q(statsSql(inner, failed), p, extra)) {
            int gd = r.getInteger("g_device"), gb = r.getInteger("g_bucket"), gr = failed ? r.getInteger("g_reason") : 1;
            long total = r.getLong("total"), errors = r.getLong("errors"), last = r.getLong("last_error_ms");
            if (gd == 1 && gb == 1 && gr == 1) { g.total = total; g.errors = errors; g.last = errors > 0 ? last : null; }
            else if (gd == 0) g.dev.put(r.getString("device_id"), new long[]{total, errors, errors > 0 ? last : -1});
            else if (gb == 0) g.bkt.put(r.getLong("bucket_ms"), new long[]{total, errors});
            else if (gr == 0) g.reason.put(r.getString("failure_reason"), total);
        }
        return g;
    }

    static Agg runB(String inner, Map<String, Object> p, boolean failed) {
        Agg g = new Agg();
        String base = " count() AS total, countIf(is_error = 1) AS errors, toUnixTimestamp64Milli(maxIf(event_time, is_error = 1)) AS last_error_ms FROM (" + inner + ")";
        for (GenericRecord r : reader.query("SELECT" + base, p, null)) { g.total = r.getLong("total"); g.errors = r.getLong("errors"); g.last = g.errors > 0 ? r.getLong("last_error_ms") : null; }
        for (GenericRecord r : reader.query("SELECT device_id," + base + " GROUP BY device_id", p, null))
            g.dev.put(r.getString("device_id"), new long[]{r.getLong("total"), r.getLong("errors"), r.getLong("errors") > 0 ? r.getLong("last_error_ms") : -1});
        for (GenericRecord r : reader.query("SELECT toUnixTimestamp(stats_bucket) * 1000 AS bucket_ms," + base + " GROUP BY stats_bucket", p, null))
            g.bkt.put(r.getLong("bucket_ms"), new long[]{r.getLong("total"), r.getLong("errors")});
        if (failed) for (GenericRecord r : reader.query("SELECT failure_reason," + base + " GROUP BY failure_reason", p, null))
            g.reason.put(r.getString("failure_reason"), r.getLong("total"));
        return g;
    }

    static class Agg {
        long total, errors; Long last;
        TreeMap<String, long[]> dev = new TreeMap<>(); TreeMap<Long, long[]> bkt = new TreeMap<>(); TreeMap<String, Long> reason = new TreeMap<>();
        void add(String d, long bucket, long t, boolean err, String reasonValue) {
            total++; if (err) { errors++; last = last == null ? t : Math.max(last, t); }
            long[] v = dev.computeIfAbsent(d, k -> new long[]{0, 0, -1}); v[0]++; if (err) { v[1]++; v[2] = Math.max(v[2], t); }
            long[] b = bkt.computeIfAbsent(bucket, k -> new long[]{0, 0}); b[0]++; if (err) b[1]++;
            if (reasonValue != null) reason.merge(reasonValue, 1L, Long::sum);
        }
        Map<String, Object> json(boolean failed) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("total", total);
            if (!failed) { m.put("errors", errors); m.put("last_error_at", last == null ? null : Instant.ofEpochMilli(last).toString()); }
            Map<String, Object> d = new TreeMap<>();
            dev.forEach((k, v) -> d.put(k, failed ? List.of(v[0]) : Arrays.asList(v[0], v[1], v[2] < 0 ? null : Instant.ofEpochMilli(v[2]).toString())));
            m.put("devices", d);
            Map<String, Object> b = new TreeMap<>();
            bkt.forEach((k, v) -> b.put(Instant.ofEpochMilli(k).toString(), failed ? List.of(v[0]) : List.of(v[0], v[1])));
            m.put("buckets", b);
            if (failed) m.put("reasons", new TreeMap<>(reason));
            return m;
        }
    }
}
