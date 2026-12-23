package ssafy.a508.logcollector.store;

import static org.assertj.core.api.Assertions.assertThat;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import org.junit.jupiter.api.Test;
import ssafy.a508.logcollector.api.LogSearchQuery;
import tools.jackson.databind.ObjectMapper;

class LegacyDataPresenceTest {
    private final ObjectMapper mapper = new ObjectMapper();
    private final Instant now = Instant.parse("2030-01-02T00:00:00Z");
    private final Clock clock = Clock.fixed(now, ZoneOffset.UTC);
    private boolean matches(String body, String path, String value) {
        var query = LogSearchQuery.of(mapper.readValue("{\"dataConditions\":[{\"path\":\"" + path
                + "\",\"op\":\"eq\",\"value\":" + value + "}]}", LogSearchQuery.Request.class), clock);
        var row = new LogReader.StoredLog("SYNTHETIC", "synthetic.jsonl", 0, "SideLogger", "SIDEA", now,
                "raw", "INFO", "QA", "SYNTHETIC", "VALID", "", now, now, mapper.readTree(body), "", "none");
        return LogContentSearchReader.matchesOriginalData(row, query);
    }
    @Test void coalescedCarrierDoesNotInventTheOtherKey() {
        assertThat(matches("{\"carrier\":\"C1\"}", "carrier_id", "\"C1\"")).isFalse();
        assertThat(matches("{\"carrier\":\"C1\"}", "carrier", "\"C1\"")).isTrue();
    }
    @Test void defaultEmptyStringDoesNotTurnMissingOrNullIntoAnOriginalValue() {
        assertThat(matches("{}", "mth", "\"\"")).isFalse();
        assertThat(matches("{\"mth\":null}", "mth", "\"\"")).isFalse();
        assertThat(matches("{\"mth\":\"\"}", "mth", "\"\"")).isTrue();
    }
}
