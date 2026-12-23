package ssafy.a508.logcollector.store;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import ssafy.a508.logcollector.pipeline.NoiseRules;

/**
 * B-2: B-1에서 검증한 SQL 모양을 그대로 템플릿으로 뽑는다. DB에 접속하지 않는다(build()는 SQL 문자열만 만든다).
 * A = StatsHarness.statsSql(StatsHarness.inner(build())) , B = StatsHarness.runB와 같은 문자열, physical = 같은 WHERE를 FINAL 없이 count().
 */
public class StatsSqlDump {
    public static void main(String[] a) throws Exception {
        ObjectMapper m = new ObjectMapper();
        StatsHarness.M = m;
        var ch = new StoreProperties.Clickhouse("http://127.0.0.1:1", "default", "", "oht", "logs_v2", Duration.ofSeconds(30),
                Duration.ofSeconds(10), Duration.ofSeconds(5), null, 268435456L, 2, 3, null, StoreProperties.Clickhouse.InsertFormat.JSON_EACH_ROW);
        var props = new StoreProperties(ch);
        LogReader reader = new LogReader(null, props, m, new NoiseRules(m, Files.readString(Path.of(a[1]))));
        StatsHarness.reader = reader;
        DocumentedLogReader dlr = new DocumentedLogReader(reader, props, m, new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
        List<Object> out = new ArrayList<>();
        Pattern ph = Pattern.compile("\\{(\\w+):([\\w()]+)\\}");
        for (JsonNode t : m.readTree(Files.readString(Path.of(a[0])))) {
            boolean failed = "failed".equals(t.get("track").asString());
            var q = StatsHarness.query(t.get("request"), 1, null);
            var built = dlr.build(q, failed);
            String inner = StatsHarness.inner(built.sql(), failed);
            Map<String, Object> e = new LinkedHashMap<>();
            e.put("key", t.get("key").asString());
            e.put("sql_A", StatsHarness.statsSql(inner, failed));
            String base = " count() AS total, countIf(is_error = 1) AS errors, toUnixTimestamp64Milli(maxIf(event_time, is_error = 1)) AS last_error_ms FROM (" + inner + ")";
            Map<String, String> b = new LinkedHashMap<>();
            b.put("total", "SELECT" + base);
            b.put("device", "SELECT device_id," + base + " GROUP BY device_id");
            b.put("bucket", "SELECT toUnixTimestamp(stats_bucket) * 1000 AS bucket_ms," + base + " GROUP BY stats_bucket");
            if (failed) b.put("reason", "SELECT failure_reason," + base + " GROUP BY failure_reason");
            e.put("sql_B", b);
            if (!inner.contains(" FINAL WHERE ")) throw new IllegalStateException("FINAL WHERE not found");
            e.put("sql_physical", "SELECT count() AS physical FROM (" + inner.replace(" FINAL WHERE ", " WHERE ") + ")");
            Map<String, Object> params = new LinkedHashMap<>(built.parameters());
            params.remove("limit");
            params.put("stats_bucket_s", t.get("bucket_s").asLong());
            e.put("params", params);
            Map<String, String> types = new TreeMap<>();
            Matcher mt = ph.matcher(e.get("sql_A").toString() + " " + b.values() + " " + e.get("sql_physical"));
            while (mt.find()) types.put(mt.group(1), mt.group(2));
            e.put("param_types", types);
            out.add(e);
        }
        Files.writeString(Path.of(a[2]), m.writerWithDefaultPrettyPrinter().writeValueAsString(out));
        System.out.println(out.size() + " templates");
    }
}
