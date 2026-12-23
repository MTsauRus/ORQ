package ssafy.a508.logcollector.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

import org.junit.jupiter.api.Test;

import ssafy.a508.logcollector.ingest.NormalizedLineParser;
import ssafy.a508.logcollector.pipeline.LogEvent;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

class LogBodyCodecTest {
    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final Instant TIME = Instant.parse("2030-01-01T00:00:00.007Z");

    @Test
    void shapeContainsOnlyStructureAndRebuildsAllPromotedKeys() {
        String data = "{\"mth\":\"Load\",\"result\":\"fail\",\"err\":\"SYNTHETIC_ERROR\","
                + "\"reason\":\"synthetic reason\",\"carrier_id\":\"TEST-C\",\"carrier\":\"TEST-C\","
                + "\"port_id\":\"TEST-P\",\"node\":17,\"name\":\"synthetic alarm\",\"phase\":\"end\"}";
        LogEvent event = event(data);
        LogBodyCodec.Encoded encoded = LogBodyCodec.encode(event);
        assertThat(encoded.failureReason()).isEmpty();
        assertThat(encoded.shape()).isEqualTo("{\"time\":,\"lvl\":,\"grp\":,\"ev\":,\"data\":{"
                + "\"mth\":,\"result\":,\"err\":,\"reason\":,\"carrier_id\":,\"carrier\":,"
                + "\"port_id\":,\"node\":I,\"name\":,\"phase\":}}");
        LogBodyCodec.Decoded decoded = LogBodyCodec.decode(encoded.shape(), "{\"phase\":\"end\"}", columns(data));
        assertThat(decoded.raw()).isEqualTo(event.raw());
        assertThat(decoded.data()).isEqualTo(JSON.readTree(data));
        assertThat(encoded.shape()).doesNotContain("SYNTHETIC_ERROR", "TEST-C", "synthetic alarm");
    }

    @Test
    void restoresFloatSpellingNegativeZeroAndIntegerElementsFromClickHouseOutput() {
        String data = "{\"values\":[3758140109,1.0,-0.0,0.0001,1e-05,10000000.0,1.5e+16,5e-324]}";
        String nativeJson = "{\"values\":[3758140109.0,1,-0,0.0001,0.00001,10000000,15000000000000000,5e-324]}";
        LogEvent event = event(data);
        LogBodyCodec.Encoded encoded = LogBodyCodec.encode(event);
        assertThat(encoded.failureReason()).isEmpty();
        LogBodyCodec.Decoded decoded = LogBodyCodec.decode(encoded.shape(), nativeJson, columns(data));
        assertThat(decoded.raw()).isEqualTo(event.raw());
        assertThat(Double.doubleToRawLongBits(decoded.data().get("values").get(2).asDouble()))
                .isEqualTo(Double.doubleToRawLongBits(-0.0));
    }

    @Test
    void escapedQuotesBackslashesControlsAndUnicodeRoundTrip() {
        String data = "{\"message\":\"한글 😀 / \\\"quote\\\" \\\\path\\n\\t\\u001b\","
                + "\"key\\\"quoted\":\"value\",\"literal\":\"-0\"}";
        LogEvent event = event(data);
        LogBodyCodec.Encoded encoded = LogBodyCodec.encode(event);
        assertThat(encoded.failureReason()).isEmpty();
        assertThat(LogBodyCodec.decode(encoded.shape(), data, columns(data)).raw()).isEqualTo(event.raw());
    }

    @Test
    void emptyContainersStringArraysAndNestedMixedValuesRoundTrip() {
        String data = "{\"emptyArray\":[],\"emptyObject\":{},\"single\":[\"\"],"
                + "\"strings\":[\"a\",\"b\"],\"nested\":[{\"a\":null},[\"x\",2,true,false],[]],\"nil\":null}";
        LogEvent event = event(data);
        LogBodyCodec.Encoded encoded = LogBodyCodec.encode(event);
        assertThat(encoded.failureReason()).isEmpty();
        assertThat(LogBodyCodec.decode(encoded.shape(), data, columns(data)).raw()).isEqualTo(event.raw());
    }

    @Test
    void shapeRestoresBooleansCoercedByNativeJsonArrayTypes() {
        String data = "{\"numeric\":[1,true,false],\"strings\":[\"x\",true,false]}";
        String nativeJson = "{\"numeric\":[1,1,0],\"strings\":[\"x\",\"true\",\"false\"]}";
        LogBodyCodec.Encoded encoded = LogBodyCodec.encode(event(data));
        assertThat(encoded.failureReason()).isEmpty();
        assertThat(LogBodyCodec.decode(encoded.shape(), nativeJson, columns(data)).raw()).isEqualTo(event(data).raw());
    }

    @Test
    void negativeZeroTokenRepairSkipsStringsAndRepairsEveryNumericToken() {
        String data = "{\"v\":[-0.0,-0.0],\"message\":\"\\\"-0\\\"\\\\-0\"}";
        String nativeJson = "{\"v\":[-0,-0],\"message\":\"\\\"-0\\\"\\\\-0\"}";
        LogBodyCodec.Encoded encoded = LogBodyCodec.encode(event(data));
        assertThat(encoded.failureReason()).isEmpty();
        assertThat(LogBodyCodec.decode(encoded.shape(), nativeJson, columns(data)).raw()).isEqualTo(event(data).raw());
    }

    @Test
    void shapeRestoresNullMissingAndEmptyObjectsEvenWhenNativeJsonOmitsPaths() {
        String data = "{\"mth\":null,\"result\":null,\"node\":null,\"carrier\":null,"
                + "\"carrier_id\":\"TEST-C\",\"nil\":null,\"empty\":{},\"array\":[]}";
        LogEvent event = event(data);
        LogBodyCodec.Encoded encoded = LogBodyCodec.encode(event);
        assertThat(encoded.failureReason()).isEmpty();
        LogBodyCodec.Decoded decoded = LogBodyCodec.decode(encoded.shape(), "{}", columns(data));
        assertThat(decoded.raw()).isEqualTo(event.raw());
        assertThat(decoded.data().get("carrier").isNull()).isTrue();
        assertThat(decoded.data().has("port_id")).isFalse();
    }

    @Test
    void sourceKeyOrderAndKeySpellingAreRetained() {
        String raw = "{ \"data\":{\"z\":1,\"a\":\"ok\"},\"ev\":\"NOTES\",\"grp\":\"DEV\","
                + "\"lvl\":\"INFO\",\"time\":\"2030-01-01T00:00:00.007Z\"}";
        LogBodyCodec.Encoded encoded = LogBodyCodec.encode(fromRaw(raw));
        assertThat(encoded.failureReason()).isEmpty();
        assertThat(LogBodyCodec.decode(encoded.shape(), "{\"a\":\"ok\",\"z\":1}", columns("{}")).raw())
                .isEqualTo(raw);
    }

    @Test
    void integerLimitsAreExactAndLossProneArraysAreFailures() {
        String data = "{\"min\":-9223372036854775808,\"max\":18446744073709551615}";
        LogBodyCodec.Encoded encoded = LogBodyCodec.encode(event(data));
        assertThat(encoded.failureReason()).isEmpty();
        assertThat(LogBodyCodec.decode(encoded.shape(), data, columns(data)).raw()).isEqualTo(event(data).raw());
        assertThat(LogBodyCodec.encode(event("{\"x\":18446744073709551616}")).failureReason())
                .isEqualTo("UNSUPPORTED_INTEGER_RANGE");
        assertThat(LogBodyCodec.encode(event("{\"x\":[9007199254740993,1.0]}")).failureReason())
                .isEqualTo("UNSAFE_MIXED_NUMERIC_ARRAY");
        assertThat(LogBodyCodec.encode(event("{\"x\":[[9007199254740993],[1.5]]}")).failureReason())
                .isEqualTo("UNSAFE_MIXED_NUMERIC_ARRAY");
        assertThat(LogBodyCodec.encode(event("{\"x\":[{\"n\":9007199254740993},{\"n\":1.5}]}")).failureReason())
                .isEmpty();
    }

    @Test
    void conflictingPromotedKeysAndWrongTypesGoToFailureStorage() {
        assertFailure("{\"carrier\":\"a\",\"carrier_id\":\"b\"}", "CONFLICTING_CARRIER_KEYS");
        assertFailure("{\"node\":2147483648}", "INVALID_PROMOTED_NODE");
        assertFailure("{\"node\":1.0}", "INVALID_PROMOTED_NODE");
        assertFailure("{\"mth\":123}", "INVALID_PROMOTED_STRING");
        assertFailure("{\"result\":false}", "INVALID_PROMOTED_STRING");
    }

    @Test
    void unsupportedLexicalRepresentationsAreNeverSilentlyNormalized() {
        for (String data : new String[] {"{\"x\":1.00}", "{\"x\":1E-5}", "{\"x\":-0}",
                "{\"x\":\"\\u0061\"}", "{\"x\":\"\\/\"}"}) {
            assertFailure(data, "UNSUPPORTED_RAW_FORMAT");
        }
    }

    @Test
    void malformedDuplicateAndUnknownKeysAreFailuresWithNoInputInReason() {
        assertThat(LogBodyCodec.encode(fromRaw("{broken synthetic secret")).failureReason()).isEqualTo("INVALID_LOG");
        assertThat(LogBodyCodec.encode(fromRaw(event("{}").raw().replace("\"data\":{}", "\"data\":[]")))
                .failureReason()).isEqualTo("INVALID_LOG");
        assertThat(LogBodyCodec.encode(fromRaw(event("{}").raw().replace("\"data\":{}", "\"extra\":\"secret\",\"data\":{}")))
                .failureReason()).isEqualTo("UNSUPPORTED_LOG_OBJECT");
        assertFailure("{\"x\":1,\"x\":2}", "DUPLICATE_JSON_KEY");
        assertFailure("{\"a.b\":1}", "UNSUPPORTED_JSON_KEY");
        assertThat(LogBodyCodec.encode(event("{\"\":1}")).failureReason()).isEmpty();
        assertFailure("{\"\\ud800\":1}", "INVALID_UNICODE");
    }

    @Test
    void payloadMismatchAndMetadataMismatchCannotPassTheRoundTripCheck() {
        LogEvent source = event("{\"message\":\"original synthetic\"}");
        LogEvent wrongData = new LogEvent(source.schemaVersion(), source.deviceId(), source.source(), source.offset(),
                source.logFamily(), source.logType(), source.collectedAt(), source.receivedAt(), source.eventTime(),
                source.eventTimeSource(), source.level(), source.eventGroup(), source.eventName(), "{}",
                source.parseStatus(), source.parseError(), source.raw());
        assertThat(LogBodyCodec.encode(wrongData).failureReason()).isEqualTo("DATA_MISMATCH");
        LogEvent nonCanonicalTime = fromRaw(source.raw().replace(".007Z", ".007000Z"));
        assertThat(LogBodyCodec.encode(nonCanonicalTime).failureReason()).isEqualTo("UNSUPPORTED_RAW_FORMAT");
    }

    @Test
    void nonIdenticalButEquivalentDataEnvelopeStillUsesSemanticValidation() {
        LogEvent original = event("{\"a\":1,\"b\":\"synthetic\"}");
        LogEvent reordered = withData(original, "{ \"b\": \"synthetic\", \"a\": 1 }");
        assertThat(LogBodyCodec.encode(reordered)).isEqualTo(LogBodyCodec.encode(original));
        assertThat(LogBodyCodec.encode(withData(original, "{\"a\":2,\"b\":\"synthetic\"}")).failureReason())
                .isEqualTo("DATA_MISMATCH");
        assertThat(LogBodyCodec.encode(withData(event("{\"x\":1,\"x\":2}"), "{}")).failureReason())
                .isEqualTo("DATA_MISMATCH");
    }

    @Test
    void integerFastPathKeepsSignedBoundsAndMixedArraySafetyBoundary() {
        for (long value : new long[] {Long.MIN_VALUE, Long.MAX_VALUE, Integer.MIN_VALUE,
                Integer.MAX_VALUE, -9_007_199_254_740_992L, 9_007_199_254_740_991L, 0}) {
            String data = "{\"number\":" + value + "}";
            LogEvent original = event(data);
            LogBodyCodec.Encoded encoded = LogBodyCodec.encode(original);
            assertThat(encoded.failureReason()).isEmpty();
            assertThat(LogBodyCodec.decode(encoded.shape(), data, columns(data)).raw()).isEqualTo(original.raw());
        }
        assertThat(LogBodyCodec.encode(event("{\"v\":[-9007199254740991,1.5]}")).failureReason()).isEmpty();
        assertFailure("{\"v\":[-9007199254740992,1.5]}", "UNSAFE_MIXED_NUMERIC_ARRAY");
    }

    private static LogEvent withData(LogEvent source, String data) {
        return new LogEvent(source.schemaVersion(), source.deviceId(), source.source(), source.offset(),
                source.logFamily(), source.logType(), source.collectedAt(), source.receivedAt(), source.eventTime(),
                source.eventTimeSource(), source.level(), source.eventGroup(), source.eventName(), data,
                source.parseStatus(), source.parseError(), source.raw());
    }

    @Test
    void corruptStoredDataFailsWithoutLeakingRawInput() {
        LogBodyCodec.Encoded encoded = LogBodyCodec.encode(event("{\"message\":\"synthetic secret\"}"));
        assertThatThrownBy(() -> LogBodyCodec.decode(encoded.shape(), "{}", columns("{}")))
                .isInstanceOf(IllegalArgumentException.class).hasMessage("MISSING_STRING_VALUE");
        assertThatThrownBy(() -> LogBodyCodec.decode(encoded.shape(), "{synthetic secret", columns("{}")))
                .isInstanceOf(IllegalArgumentException.class).hasMessage("INVALID_STORED_LOG").hasNoCause();
    }

    private static void assertFailure(String data, String reason) {
        LogBodyCodec.Encoded encoded = LogBodyCodec.encode(event(data));
        assertThat(encoded.shape()).isEmpty();
        assertThat(encoded.failureReason()).isEqualTo(reason);
    }

    private static LogEvent event(String data) {
        return fromRaw("{\"time\":\"2030-01-01T00:00:00.007Z\",\"lvl\":\"INFO\",\"grp\":\"DEV\",\"ev\":\"NOTES\",\"data\":" + data + "}");
    }

    private static LogEvent fromRaw(String raw) {
        NormalizedLineParser.ParsedLine parsed = new NormalizedLineParser(JSON).parse(raw);
        return new LogEvent(1, "TEST-DEVICE", "TEST-DEVICE/SideLogger/SIDEA_test.jsonl", 0, "SideLogger", "SIDEA",
                TIME, TIME, parsed.eventTime(), LogEvent.TIME_FROM_RAW, parsed.level(), parsed.group(), parsed.name(),
                parsed.dataJson(), parsed.status().name(), parsed.parseError(), raw);
    }

    private static Map<String, Object> columns(String dataJson) {
        JsonNode data = JSON.readTree(dataJson);
        Map<String, Object> columns = new HashMap<>();
        columns.put("event_time", TIME);
        columns.put("level", "INFO");
        columns.put("event_group", "DEV");
        columns.put("event_name", "NOTES");
        for (Map.Entry<String, String> entry : Map.of("mth", "method", "result", "result", "err", "err_text",
                "reason", "reason", "carrier", "carrier_id", "carrier_id", "carrier_id", "port_id", "port_id",
                "node", "node", "name", "alarm_name").entrySet()) {
            JsonNode value = data.get(entry.getKey());
            if (value != null && !value.isNull()) { columns.put(entry.getValue(), value); }
        }
        return columns;
    }
}
