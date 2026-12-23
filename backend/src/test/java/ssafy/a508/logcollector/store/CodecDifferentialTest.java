package ssafy.a508.logcollector.store;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Arrays;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import ssafy.a508.logcollector.ingest.NormalizedLineParser;
import ssafy.a508.logcollector.pipeline.LogEvent;
import tools.jackson.databind.json.JsonMapper;

/**
 * SRV-213 differential check (Java side). Same corpus and output shape as {@code rust/core/src/bin/codec_check.rs}:
 * one JSON array per raw line, {@code [parse_status, parse_error, event_time, level, group, name, data_json, shape,
 * failure_reason]}. Runs only when {@code OHT_CODEC_CORPUS} and {@code OHT_CODEC_OUT} are set; the corpus may be
 * local data, so outputs stay where the caller writes them.
 */
@EnabledIfEnvironmentVariable(named = "OHT_CODEC_CORPUS", matches = ".+")
class CodecDifferentialTest {
    private static final JsonMapper JSON = JsonMapper.builder().build();

    @Test
    void writesJavaOutcomesForTheCorpus() throws Exception {
        Path in = Path.of(System.getenv("OHT_CODEC_CORPUS"));
        Path out = Path.of(System.getenv("OHT_CODEC_OUT"));
        NormalizedLineParser parser = new NormalizedLineParser(JSON);
        Instant t = Instant.parse("2030-01-01T00:00:00.007Z");
        try (BufferedReader reader = Files.newBufferedReader(in, StandardCharsets.UTF_8);
             BufferedWriter writer = Files.newBufferedWriter(out, StandardCharsets.UTF_8)) {
            String line;
            while ((line = reader.readLine()) != null) {
                String raw = JSON.readTree(line).asString();
                NormalizedLineParser.ParsedLine p = parser.parse(raw);
                boolean fromRaw = p.eventTime() != null;
                LogEvent event = new LogEvent(1, "D", "r/D/SideLogger/SIDEA_20300101_00.jsonl", 0, "SideLogger", "SIDEA",
                        t, t, fromRaw ? p.eventTime() : t, fromRaw ? LogEvent.TIME_FROM_RAW : LogEvent.TIME_FROM_COLLECTED_AT,
                        p.level(), p.group(), p.name(), p.dataJson(), p.status().name(), p.parseError(), raw);
                LogBodyCodec.Encoded encoded = LogBodyCodec.encode(event);
                writer.write(JSON.writeValueAsString(Arrays.asList(p.status().name(), p.parseError(),
                        fromRaw ? p.eventTime().toString() : "", p.level(), p.group(), p.name(), p.dataJson(),
                        encoded.shape(), encoded.failureReason())));
                writer.write('\n');
            }
        }
    }
}
