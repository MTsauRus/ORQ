package ssafy.a508.logcollector.store;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.*;

import com.clickhouse.client.api.Client;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

import ssafy.a508.logcollector.api.DocumentedLogQuery;
import ssafy.a508.logcollector.api.LogStatsQuery;
import ssafy.a508.logcollector.pipeline.NoiseRules;

/**
 * DSH-525 집계 API 검증(레포 밖 격리 DB 전용). 서비스 코드의 {@link LogStatsReader#stats}(실제 집계 API가 부르는 것)의 응답을
 * 실제 {@link DocumentedLogReader#search}로 목록을 끝까지 넘겨 센 값과 사례마다 비교한다. {@link StatsHarness}의 사례 파일을 쓴다.
 *
 * <p>v0.3(FINAL 없음): 같은 줄의 사본끼리 내용이 다르면(재해석) 집계가 숫자를 내지 않는다 → REFUSED로 따로 센다.
 * 목록 검색은 FINAL로 최신 사본을 고르므로, 재해석 사례에서 FAIL이 나면 그 차이다(사례 이름 C3~C7).
 *
 * <p>사용: java -cp CP ssafy.a508.logcollector.store.StatsApiCheck URL cases.json out.json noise-rules.json
 */
public class StatsApiCheck {
    static final ObjectMapper M = new ObjectMapper();
    static final Map<Long, String> NAMED = Map.of(60_000L, "1m", 300_000L, "5m", 900_000L, "15m", 3_600_000L, "1h");

    public static void main(String[] a) throws Exception {
        var ch = new StoreProperties.Clickhouse(a[0], "default", "", "oht", "logs_v2", Duration.ofSeconds(30), Duration.ofSeconds(10),
                Duration.ofSeconds(5), null, 268435456L, 2, 3, null, StoreProperties.Clickhouse.InsertFormat.JSON_EACH_ROW);
        var props = new StoreProperties(ch);
        Client client = StoreConfig.buildQueryClient(ch);
        var reader = new LogReader(client, props, M, new NoiseRules(M, Files.readString(Path.of(a[3]))));
        var search = new DocumentedLogReader(reader, props, M, new SimpleMeterRegistry());
        var stats = new LogStatsReader(reader, props, new SimpleMeterRegistry(), Clock.systemUTC());
        List<Object> results = new ArrayList<>();
        int pass = 0, fail = 0, rejected = 0, refused = 0;
        for (JsonNode c : M.readTree(Files.readString(Path.of(a[1])))) {
            Map<String, Object> r = new LinkedHashMap<>();
            r.put("name", c.get("name").asString());
            boolean failed = "failed".equals(c.get("track").asString());
            long bucketMs = c.get("bucket_s").asLong() * 1000;
            try {
                // 1) 계약 검사(bucket 이름 · 200칸): 실제 요청으로 만들 수 있는 사례인가
                ObjectNode req = ((ObjectNode) c.get("request")).deepCopy();
                String contract;
                if (!NAMED.containsKey(bucketMs)) contract = "bucket not in contract";
                else {
                    req.put("bucket", NAMED.get(bucketMs));
                    try { LogStatsQuery.of(M.treeToValue(req, LogStatsQuery.Request.class), Clock.systemUTC()); contract = "ok"; }
                    catch (RuntimeException e) { contract = "400 " + e.getMessage(); }
                }
                r.put("contract", contract);
                // 2) 값 비교는 칸 크기 그대로(거부 대상 사례도 값이 맞는지 본다)
                DocumentedLogQuery q = DocumentedLogQuery.of(M.treeToValue(c.get("request"), DocumentedLogQuery.Request.class), Clock.systemUTC());
                Map<String, Object> api = stats.stats(new LogStatsQuery(q, bucketMs), failed);
                Map<String, Object> got = normalize(api, failed, bucketMs);
                Map<String, Object> want = list(search, c.get("request"), failed, bucketMs);
                boolean ok = got.equals(want) && sums(api, failed);
                r.put("result", ok ? "PASS" : "FAIL");
                if (!ok) { r.put("api", got); r.put("list", want); }
                if (ok) pass++; else fail++;
                if (!contract.equals("ok")) rejected++;
            } catch (StatsException e) {
                if (e.code().equals("STATS_CONFLICT")) { r.put("result", "REFUSED"); refused++; }
                else { r.put("result", "ERROR"); r.put("exception", "StatsException: " + e.code()); fail++; }
            } catch (Exception e) {
                r.put("result", "ERROR"); r.put("exception", e.getClass().getSimpleName() + ": " + e.getMessage()); fail++;
            }
            results.add(r);
        }
        Files.writeString(Path.of(a[2]), M.writerWithDefaultPrettyPrinter().writeValueAsString(results));
        System.out.println("PASS " + pass + " FAIL " + fail + " REFUSED " + refused + " (계약상 거부 대상 " + rejected + ")");
        for (Object o : results) {
            @SuppressWarnings("unchecked") var m = (Map<String, Object>) o;
            if (!"PASS".equals(m.get("result"))) System.out.println("  " + m.get("result") + "  " + m.get("name"));
        }
        client.close();
    }

    /** 목록을 끝까지 넘겨 센 값. 칸은 epoch 정렬 시작 시각, 0건 칸은 넣지 않는다. */
    static Map<String, Object> list(DocumentedLogReader search, JsonNode req, boolean failed, long bucketMs) {
        long total = 0, errors = 0;
        TreeMap<String, List<Object>> dev = new TreeMap<>();
        TreeMap<Long, long[]> bkt = new TreeMap<>();
        TreeMap<String, Long> reasons = new TreeMap<>();
        Map<String, Long> lastByDevice = new HashMap<>();
        Map<String, long[]> devCount = new TreeMap<>();
        Set<String> ids = new HashSet<>();
        DocumentedLogQuery.Cursor cursor = null;
        do {
            ObjectNode n = ((ObjectNode) req).deepCopy();
            n.put("limit", 500);
            if (cursor != null) n.set("cursor", M.valueToTree(cursor));
            var page = search.search(DocumentedLogQuery.of(M.treeToValue(n, DocumentedLogQuery.Request.class), Clock.systemUTC()), failed);
            for (Map<String, Object> row : page.rows()) {
                if (!ids.add(row.get("device_id") + "|" + row.get("source") + "|" + row.get("offset")))
                    throw new IllegalStateException("list returned a duplicate identity");
                String d = (String) row.get("device_id");
                long t = ((Instant) row.get("event_time")).toEpochMilli();
                boolean err = ((Number) row.get("is_error")).intValue() == 1;
                total++;
                long[] v = devCount.computeIfAbsent(d, k -> new long[]{0, 0});
                v[0]++;
                long[] b = bkt.computeIfAbsent(Math.floorDiv(t, bucketMs) * bucketMs, k -> new long[]{0, 0});
                b[0]++;
                if (err) { errors++; v[1]++; b[1]++; lastByDevice.merge(d, t, Math::max); }
                if (failed) reasons.merge((String) row.get("failure_reason"), 1L, Long::sum);
            }
            cursor = page.next_cursor();
        } while (cursor != null);
        devCount.forEach((d, v) -> dev.put(d, failed ? List.of(v[0])
                : Arrays.asList(v[0], v[1], lastByDevice.containsKey(d) ? Instant.ofEpochMilli(lastByDevice.get(d)).toString() : null)));
        return shape(total, errors, dev, bkt, reasons, failed);
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> normalize(Map<String, Object> api, boolean failed, long bucketMs) {
        TreeMap<String, List<Object>> dev = new TreeMap<>();
        for (Map<String, Object> d : (List<Map<String, Object>>) api.get("devices"))
            dev.put((String) d.get("device_id"), failed ? List.of(d.get("total"))
                    : Arrays.asList(d.get("total"), d.get("errors"), d.get("last_error_at")));
        TreeMap<Long, long[]> bkt = new TreeMap<>();
        for (Map<String, Object> b : (List<Map<String, Object>>) api.get("buckets")) {
            long total = (Long) b.get("total");
            if (total == 0) continue;
            long start = Math.floorDiv(Instant.parse((String) b.get("start")).toEpochMilli(), bucketMs) * bucketMs;
            bkt.put(start, new long[]{total, failed ? 0 : (Long) b.get("errors")});
        }
        TreeMap<String, Long> reasons = new TreeMap<>();
        if (failed) for (Map<String, Object> m : (List<Map<String, Object>>) api.get("reasons"))
            reasons.put((String) m.get("failure_reason"), (Long) m.get("total"));
        return shape((Long) api.get("total"), failed ? 0 : (Long) api.get("errors"), dev, bkt, reasons, failed);
    }

    static Map<String, Object> shape(long total, long errors, TreeMap<String, List<Object>> dev, TreeMap<Long, long[]> bkt,
                                     TreeMap<String, Long> reasons, boolean failed) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("total", total);
        if (!failed) m.put("errors", errors);
        m.put("devices", dev);
        Map<String, List<Long>> b = new TreeMap<>();
        bkt.forEach((k, v) -> b.put(Instant.ofEpochMilli(k).toString(), failed ? List.of(v[0]) : List.of(v[0], v[1])));
        m.put("buckets", b);
        if (failed) m.put("reasons", reasons);
        return m;
    }

    /** 칸이 기간을 빈틈 · 겹침 없이 덮는가 */
    @SuppressWarnings("unchecked")
    static boolean sums(Map<String, Object> api, boolean failed) {
        var buckets = (List<Map<String, Object>>) api.get("buckets");
        if (!buckets.getFirst().get("start").equals(api.get("from")) || !buckets.getLast().get("end").equals(api.get("to"))) return false;
        for (int i = 1; i < buckets.size(); i++)
            if (!buckets.get(i).get("start").equals(buckets.get(i - 1).get("end"))) return false;
        return true;
    }
}
