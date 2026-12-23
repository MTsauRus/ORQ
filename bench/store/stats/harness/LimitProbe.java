package ssafy.a508.logcollector.store;
import java.nio.file.*; import java.time.*; import java.util.*;
import tools.jackson.databind.ObjectMapper;
import ssafy.a508.logcollector.pipeline.NoiseRules;
public class LimitProbe {
  public static void main(String[] a) throws Exception {
    ObjectMapper m = new ObjectMapper(); String rules = Files.readString(Path.of(a[1]));
    StatsHarness.M = m;
    var tiny = new StoreProperties(new StoreProperties.Clickhouse(a[0], "default", "", "oht", "logs_v2", Duration.ofSeconds(30), Duration.ofSeconds(10), Duration.ofSeconds(5), null, 1L << 20, 2, 3, null, StoreProperties.Clickhouse.InsertFormat.JSON_EACH_ROW));
    var normal = new StoreProperties(new StoreProperties.Clickhouse(a[0], "default", "", "oht", "logs_v2", Duration.ofSeconds(30), Duration.ofSeconds(10), Duration.ofSeconds(5), null, 268435456L, 2, 3, null, StoreProperties.Clickhouse.InsertFormat.JSON_EACH_ROW));
    var client = StoreConfig.buildQueryClient(normal.clickhouse());
    LogReader small = new LogReader(client, tiny, m, new NoiseRules(m, rules));
    LogReader ok = new LogReader(client, normal, m, new NoiseRules(m, rules));
    StatsHarness.reader = small;
    var dlrOk = new DocumentedLogReader(ok, normal, m, new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
    var req = m.readTree("{\"from\":\"2030-01-03T00:00:00Z\",\"to\":\"2030-01-03T06:00:00Z\",\"text\":\"Step\"}");
    var q = StatsHarness.query(req, 1, null);
    String inner = StatsHarness.inner(dlrOk.build(q, false).sql(), false);
    Map<String,Object> p = new LinkedHashMap<>(dlrOk.build(q, false).parameters()); p.put("stats_bucket_s", 60L);
    long t0 = System.nanoTime();
    try { small.query(StatsHarness.statsSql(inner, false), p, null); System.out.println("memory: no error"); }
    catch (StoreException e) { System.out.println("memory: " + e.getMessage() + " after " + (System.nanoTime()-t0)/1_000_000 + " ms"); }
    t0 = System.nanoTime();
    try { ok.query("SELECT sleepEachRow(0.5) FROM numbers(6)", Map.of(), null, Duration.ofSeconds(1)); System.out.println("timeout: no error"); }
    catch (StoreException e) { System.out.println("timeout: " + e.getMessage() + " after " + (System.nanoTime()-t0)/1_000_000 + " ms"); }
    var page = dlrOk.search(StatsHarness.query(req, 100, null), false);
    System.out.println("search after failures: rows=" + page.rows().size() + " next=" + (page.next_cursor() != null));
    client.close();
  }
}
