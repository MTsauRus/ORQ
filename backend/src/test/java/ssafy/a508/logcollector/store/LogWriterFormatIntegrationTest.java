package ssafy.a508.logcollector.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import com.clickhouse.client.api.Client;
import ssafy.a508.logcollector.pipeline.LogEvent;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Opt-in real 26.8 integration. Owns only uniquely named synthetic test databases. */
@EnabledIfEnvironmentVariable(named = "OHT_FORMAT_TEST_URL", matches = ".+")
class LogWriterFormatIntegrationTest {
    private final String endpoint = System.getenv("OHT_FORMAT_TEST_URL");
    private final String user = System.getenv().getOrDefault("OHT_FORMAT_TEST_USER", "oht");
    private final String password = System.getenv().getOrDefault("OHT_FORMAT_TEST_PASSWORD", "oht_local_dev");
    private final JsonMapper mapper = JsonMapper.builder().build();

    @Test
    void realDdlRoundtripAndPartialFailureAreEquivalentAcrossFormats() throws Exception {
        List<JsonNode> baselineNormal = null;
        List<JsonNode> baselineFailures = null;
        String ddl = Files.readString(Path.of("../infra/clickhouse/init/002-native-search.sql"));
        // The first three statements are CREATE DATABASE / normal table / failure table.
        ddl = ddl.substring(0, ddl.indexOf("-- 수동으로"));
        // STO-408 storage settings are part of the real table contract; apply them after the tables exist.
        ddl += ";\n" + Files.readString(Path.of("../infra/clickhouse/init/003-insert-merge-memory.sql"));
        ddl = ddl.lines().filter(line -> !line.stripLeading().startsWith("--"))
                .collect(java.util.stream.Collectors.joining("\n"));
        List<LogEvent> events = fixtures();
        for (var format : StoreProperties.Clickhouse.InsertFormat.values()) {
            String database = "sto403_format_check_" + UUID.randomUUID().toString().replace("-", "");
            sql("default", "CREATE DATABASE " + database);
            try {
                for (String statement : ddl.replace("oht", database).split(";")) {
                    if (!statement.isBlank()) sql(database, statement);
                }
                assertThat(sql(database, "SELECT count() AS n FROM system.data_skipping_indices WHERE database='"
                        + database + "' AND table='logs_v2'").getFirst().get("n").asInt()).isEqualTo(10);
                var ch = new StoreProperties.Clickhouse(endpoint, user, password, database, "logs_v2",
                        Duration.ofSeconds(30), Duration.ofSeconds(10), Duration.ofSeconds(5), Duration.ofSeconds(20),
                        268435456L, 2, 3, 12, format);
                try (Client client = StoreWriterConfig.buildInsertClient(ch);
                     LogWriter writer = new LogWriter(client, mapper, new StoreProperties(ch))) {
                    writer.insertBatch(events);
                    List<JsonNode> normal = sql(database, "SELECT * EXCEPT(stored_at),toJSONString(data) AS remaining "
                            + "FROM logs_v2 FINAL ORDER BY offset SETTINGS asterisk_include_materialized_columns=1");
                    List<JsonNode> failures = sql(database, "SELECT * EXCEPT(stored_at) FROM log_failures FINAL ORDER BY offset "
                            + "SETTINGS asterisk_include_materialized_columns=1");
                    assertThat(normal).hasSize(events.size() - 1);
                    assertThat(failures).hasSize(1);
                    assertThat(failures.getFirst().get("raw").asString()).isEqualTo(events.getLast().raw());
                    for (JsonNode row : normal) {
                        LogEvent original = events.stream().filter(e -> e.offset() == row.get("offset").asLong()).findFirst().orElseThrow();
                        Map<String, Object> columns = new HashMap<>();
                        columns.put("event_time", Instant.parse(row.get("event_time").asString().replace(' ', 'T') + "Z"));
                        for (String column : List.of("level", "event_group", "event_name", "method", "result", "err_text",
                                "reason", "carrier_id", "port_id", "node", "alarm_name")) columns.put(column, row.get(column));
                        var restored = LogBodyCodec.decode(row.get("shape").asString(), row.get("remaining").asString(), columns);
                        assertThat(restored.raw()).isEqualTo(original.raw());
                        assertThat(row.get("raw_bytes").asLong()).isEqualTo(original.raw().getBytes(StandardCharsets.UTF_8).length);
                    }
                    assertThat(sql(database, "SELECT count() AS n FROM logs_v2 FINAL WHERE search_text LIKE '%한글😀%'")
                            .getFirst().get("n").asInt()).isEqualTo(events.size() - 1);
                    if (baselineNormal == null) {
                        baselineNormal = normal;
                        baselineFailures = failures;
                    } else {
                        assertThat(normal).isEqualTo(baselineNormal);
                        assertThat(failures).isEqualTo(baselineFailures);
                    }
                    // Normal rows may have succeeded before failure-table INSERT fails. Never report batch success.
                    sql(database, "DROP TABLE log_failures");
                    LogEvent extra = event(999, "2030-01-01T00:00:01.123456789Z", false);
                    assertThatThrownBy(() -> writer.insertBatch(List.of(extra, events.getLast())))
                            .isInstanceOf(StoreException.class);
                    assertThat(sql(database, "SELECT count() AS n FROM logs_v2 FINAL").getFirst().get("n").asInt())
                            .isEqualTo(events.size());
                }
            } finally {
                sql("default", "DROP DATABASE " + database + " SYNC");
            }
        }
    }

    /**
     * STO-402: migration 007 window + per-table token. A retry after the failure-table INSERT failed must not add
     * the normal rows again; without a token (old behaviour) the same retry doubles them.
     */
    @Test
    void retryWithSameTokenDoesNotDuplicateRows() throws Exception {
        String ddl = Files.readString(Path.of("../infra/clickhouse/init/002-native-search.sql"));
        ddl = ddl.substring(0, ddl.indexOf("-- 수동으로"));
        ddl += ";\n" + Files.readString(Path.of("../infra/clickhouse/init/003-insert-merge-memory.sql"));
        ddl += ";\n" + Files.readString(Path.of("../infra/clickhouse/init/007-insert-dedup-window.sql"));
        ddl = ddl.lines().filter(line -> !line.stripLeading().startsWith("--"))
                .collect(java.util.stream.Collectors.joining("\n"));
        List<LogEvent> events = fixtures();
        String database = "sto402_dedup_check_" + UUID.randomUUID().toString().replace("-", "");
        sql("default", "CREATE DATABASE " + database);
        try {
            for (String statement : ddl.replace("oht", database).split(";")) {
                if (!statement.isBlank()) sql(database, statement);
            }
            var ch = new StoreProperties.Clickhouse(endpoint, user, password, database, "logs_v2",
                    Duration.ofSeconds(30), Duration.ofSeconds(10), Duration.ofSeconds(5), Duration.ofSeconds(20),
                    268435456L, 2, 3, 12, StoreProperties.Clickhouse.InsertFormat.JSON_EACH_ROW);
            try (Client client = StoreWriterConfig.buildInsertClient(ch);
                 LogWriter writer = new LogWriter(client, mapper, new StoreProperties(ch))) {
                int normal = events.size() - 1;
                // First attempt: normal rows land, the failure-table INSERT fails.
                sql(database, "RENAME TABLE log_failures TO log_failures_off");
                assertThatThrownBy(() -> writer.insertBatch(events, "oht-store-it")).isInstanceOf(StoreException.class);
                assertThat(physical(database, "logs_v2")).isEqualTo(normal);
                sql(database, "RENAME TABLE log_failures_off TO log_failures");
                // Retry of the same batch: same token, normal blocks dropped, failure rows inserted once.
                writer.insertBatch(events, "oht-store-it");
                writer.insertBatch(events, "oht-store-it");
                assertThat(physical(database, "logs_v2")).isEqualTo(normal);
                assertThat(physical(database, "log_failures")).isEqualTo(1);
                // A different batch (new Kafka position) with the same rows is stored again (merge/FINAL fold it).
                writer.insertBatch(events, "oht-store-other");
                assertThat(physical(database, "logs_v2")).isEqualTo(2 * normal);
                assertThat(sql(database, "SELECT count() AS n FROM logs_v2 FINAL").getFirst().get("n").asInt())
                        .isEqualTo(normal);
            }
        } finally {
            sql("default", "DROP DATABASE " + database + " SYNC");
        }
    }

    private int physical(String database, String table) throws Exception {
        return sql(database, "SELECT count() AS n FROM " + table).getFirst().get("n").asInt();
    }

    private List<JsonNode> sql(String database, String query) throws Exception {
        String auth = Base64.getEncoder().encodeToString((user + ":" + password).getBytes(StandardCharsets.UTF_8));
        var request = HttpRequest.newBuilder(URI.create(endpoint + "/?database=" + database
                        + "&default_format=JSONEachRow&output_format_json_quote_64bit_integers=0"))
                .header("Authorization", "Basic " + auth).timeout(Duration.ofSeconds(30))
                .POST(HttpRequest.BodyPublishers.ofString(query)).build();
        try (var http = HttpClient.newHttpClient()) {
            var response = http.send(request, HttpResponse.BodyHandlers.ofString());
            assertThat(response.statusCode()).withFailMessage("Synthetic SQL failed: %s", response.body()).isEqualTo(200);
            List<JsonNode> rows = new ArrayList<>();
            for (String line : response.body().split("\n")) if (!line.isBlank()) rows.add(mapper.readTree(line));
            return rows;
        }
    }

    private static List<LogEvent> fixtures() {
        List<LogEvent> rows = new ArrayList<>();
        String[] times = {"1900-01-01T00:00:00Z", "1969-12-31T23:59:59.999999999Z",
                "1970-01-01T00:00:00.123456789Z", "2299-12-31T23:59:59.999999999Z"};
        for (int i = 0; i < times.length; i++) rows.add(event(i, times[i], i == 2));
        LogEvent base = rows.getFirst();
        rows.add(new LogEvent(1, base.deviceId(), base.source(), Long.MAX_VALUE, null, null,
                base.collectedAt(), base.receivedAt(), base.eventTime(), null, "INFO", "QA", "NATIVE",
                "{}", "INVALID", null, "synthetic broken 한글😀\u0000\n"));
        return rows;
    }

    private static LogEvent event(long offset, String collected, boolean nullable) {
        String data = "{\"mth\":\"Synthetic\",\"result\":null,\"err\":null,\"node\":7,\"message\":\"한글😀\\n\\u0000\","
                + "\"negative\":-0.0,\"small\":1e-05,\"mixed\":[1,1.5],\"empty\":{},\"array\":[],\"missing_vs_null\":null}";
        String raw = "{\"time\":\"2030-01-01T00:00:00.007Z\",\"lvl\":\"INFO\",\"grp\":\"QA\",\"ev\":\"NATIVE\",\"data\":" + data + "}";
        return new LogEvent(1, "SYNTHETIC-FORMAT", "SYNTHETIC-FORMAT/SideLogger/SIDEA_20300101_00.jsonl", offset,
                nullable ? null : "SideLogger", nullable ? null : "SIDEA", Instant.parse(collected), Instant.parse(collected),
                Instant.parse("2030-01-01T00:00:00.007Z"), nullable ? null : "raw", "INFO", "QA", "NATIVE", data,
                "VALID", nullable ? null : "", raw);
    }
}
