package ssafy.a508.logcollector.store;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.MathContext;
import java.math.RoundingMode;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import ssafy.a508.logcollector.pipeline.LogEvent;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * The value-free shape.
 * Normal rows retain shape, promoted columns and native JSON, never a second raw copy.
 * Unsupported inputs must be retained by the caller in the separate failure table.
 */
public final class LogBodyCodec {
    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final DateTimeFormatter TIME = DateTimeFormatter
            .ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);
    private static final Set<String> ROOT_KEYS = Set.of("time", "lvl", "grp", "ev", "data");
    private static final Map<String, String> PROMOTED = Map.of(
            "mth", "method", "result", "result", "err", "err_text", "reason", "reason",
            "carrier_id", "carrier_id", "carrier", "carrier_id", "port_id", "port_id",
            "node", "node", "name", "alarm_name");
    private static final BigInteger MAX_UNSIGNED_LONG = BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE);
    private static final BigInteger MAX_SAFE_DOUBLE_INT = BigInteger.ONE.shiftLeft(53).subtract(BigInteger.ONE);
    private static final int MAX_DEPTH = 128;

    private LogBodyCodec() { }

    public record Encoded(String shape, String failureReason) { }
    public record Decoded(String raw, JsonNode data) { }

    /** Every accepted row is reconstructed before its original text can be discarded. */
    public static Encoded encode(LogEvent event) {
        if (event == null || !"VALID".equals(event.parseStatus())) {
            return failed("INVALID_LOG");
        }
        try {
            JsonNode root = JSON.readTree(event.raw());
            if (root == null || !root.isObject() || root.size() != ROOT_KEYS.size()
                    || !root.has("data") || !root.get("data").isObject()) {
                throw invalid("UNSUPPORTED_LOG_OBJECT");
            }
            ShapeEncoder encoder = new ShapeEncoder(event.raw());
            String shape = null;
            CodecFailure shapeFailure = null;
            try {
                shape = encoder.encode();
            } catch (CodecFailure e) {
                // Preserve the existing failure priority for an inconsistent data envelope.
                shapeFailure = e;
            }
            // Ingest keeps this exact source slice. Reuse the already parsed subtree only
            // after proving byte-for-byte String equality; non-identical inputs still use
            // the original semantic comparison and all validation below.
            JsonNode data = shapeFailure == null && encoder.matchesData(event.dataJson())
                    ? root.get("data") : JSON.readTree(event.dataJson());
            if (data == null || !data.isObject() || !data.equals(root.get("data"))) {
                throw invalid("DATA_MISMATCH");
            }
            validateData(data);
            Map<String, Object> columns = new HashMap<>();
            columns.put("event_time", event.eventTime());
            columns.put("level", event.level());
            columns.put("event_group", event.eventGroup());
            columns.put("event_name", event.eventName());
            ObjectNode remaining = JSON.createObjectNode();
            for (Map.Entry<String, JsonNode> entry : data.properties()) {
                String column = PROMOTED.get(entry.getKey());
                if (column == null) {
                    remaining.set(entry.getKey(), entry.getValue());
                } else if (!entry.getValue().isNull()) {
                    // carrier and carrier_id share one column; validation rejects conflicting values.
                    columns.put(column, entry.getValue());
                }
            }
            if (shapeFailure != null) { throw shapeFailure; }
            // Use the same restoration rules as detail reads, without serializing/reparsing the value tree.
            // The raw comparison remains mandatory before the caller may discard the original text.
            String rebuilt = restoreRaw(shape, remaining, columns);
            if (!event.raw().equals(rebuilt)) {
                throw invalid("UNSUPPORTED_RAW_FORMAT");
            }
            return new Encoded(shape, "");
        } catch (CodecFailure e) {
            return failed(e.code);
        } catch (RuntimeException e) {
            // Jackson errors can include input text: never expose their messages or causes.
            return failed("INVALID_JSON_OR_VALUE");
        }
    }

    /** Reconstructs the original full data object, including all promoted keys present in shape. */
    public static Decoded decode(String shape, String remainingDataJson, Map<String, Object> columns) {
        try {
            JsonNode parsed = JSON.readTree(preserveNegativeZero(remainingDataJson));
            if (parsed == null || !parsed.isObject()) {
                throw invalid("INVALID_STORED_DATA");
            }
            String raw = restoreRaw(shape, (ObjectNode) parsed, columns);
            JsonNode full = JSON.readTree(raw);
            if (full == null || !full.isObject() || !full.has("data") || !full.get("data").isObject()) {
                throw invalid("INVALID_STORED_SHAPE");
            }
            return new Decoded(raw, full.get("data"));
        } catch (CodecFailure e) {
            throw e;
        } catch (RuntimeException e) {
            throw invalid("INVALID_STORED_LOG");
        }
    }

    private static String restoreRaw(String shape, ObjectNode data, Map<String, Object> columns) {
        try {
            return new ShapeDecoder(shape).decode(restorationValues(data, columns));
        } catch (CodecFailure e) {
            throw e;
        } catch (RuntimeException e) {
            throw invalid("INVALID_STORED_LOG");
        }
    }

    private static ObjectNode restorationValues(ObjectNode data, Map<String, Object> columns) {
        for (Map.Entry<String, String> entry : PROMOTED.entrySet()) {
            data.set(entry.getKey(), valueNode(columns.get(entry.getValue())));
        }
        Object time = columns.get("event_time");
        Instant instant = time instanceof Instant value ? value : Instant.parse((String) time);
        ObjectNode values = JSON.createObjectNode();
        values.put("time", TIME.format(instant));
        values.set("lvl", valueNode(columns.get("level")));
        values.set("grp", valueNode(columns.get("event_group")));
        values.set("ev", valueNode(columns.get("event_name")));
        values.set("data", data);
        return values;
    }

    private static JsonNode valueNode(Object value) {
        return value instanceof JsonNode node ? node : JSON.valueToTree(value);
    }

    private static Encoded failed(String reason) {
        return new Encoded("", reason);
    }

    private static void validateData(JsonNode data) {
        for (String key : PROMOTED.keySet()) {
            JsonNode value = data.get(key);
            if (value == null || value.isNull()) {
                continue;
            }
            if (key.equals("node")) {
                if (!value.isIntegralNumber() || !value.canConvertToInt()) {
                    throw invalid("INVALID_PROMOTED_NODE");
                }
            } else if (!value.isString()) {
                throw invalid("INVALID_PROMOTED_STRING");
            }
        }
        JsonNode carrier = data.get("carrier");
        JsonNode carrierId = data.get("carrier_id");
        if (carrier != null && !carrier.isNull() && carrierId != null && !carrierId.isNull()
                && !carrier.equals(carrierId)) {
            throw invalid("CONFLICTING_CARRIER_KEYS");
        }
        validateNativeValue(data, 0);
    }

    /** Numeric flags propagate through nested arrays, but stop at JSON object boundaries. */
    private static int validateNativeValue(JsonNode value, int depth) {
        if (depth > MAX_DEPTH) {
            throw invalid("NESTING_TOO_DEEP");
        }
        if (value.isObject()) {
            for (Map.Entry<String, JsonNode> field : value.properties()) {
                // Native JSON interprets dots as path separators, unlike a JSON object's literal keys.
                if (field.getKey().contains(".")) {
                    throw invalid("UNSUPPORTED_JSON_KEY");
                }
                validateUnicode(field.getKey());
                validateNativeValue(field.getValue(), depth + 1);
            }
        } else if (value.isArray()) {
            int numericKinds = 0;
            for (JsonNode child : value) {
                numericKinds |= validateNativeValue(child, depth + 1);
            }
            if (numericKinds == 3) {
                throw invalid("UNSAFE_MIXED_NUMERIC_ARRAY");
            }
            return numericKinds;
        } else if (value.isIntegralNumber()) {
            if (value.canConvertToLong()) {
                long integer = value.asLong();
                long safe = 9_007_199_254_740_991L;
                return integer < -safe || integer > safe ? 2 : 0;
            }
            BigInteger integer = new BigInteger(value.toString());
            if (integer.compareTo(BigInteger.valueOf(Long.MIN_VALUE)) < 0
                    || integer.compareTo(MAX_UNSIGNED_LONG) > 0) {
                throw invalid("UNSUPPORTED_INTEGER_RANGE");
            }
            return integer.abs().compareTo(MAX_SAFE_DOUBLE_INT) > 0 ? 2 : 0;
        } else if (value.isFloatingPointNumber()) {
            require(Double.isFinite(value.asDouble()), "UNSUPPORTED_FLOAT_RANGE");
            return 1;
        }
        return 0;
    }

    private static void validateUnicode(String value) {
        for (int i = 0; i < value.length(); i++) {
            if (Character.isSurrogate(value.charAt(i))) {
                require(Character.isHighSurrogate(value.charAt(i)) && i + 1 < value.length()
                        && Character.isLowSurrogate(value.charAt(i + 1)), "INVALID_UNICODE");
                i++;
            }
        }
    }

    /** ClickHouse emits a Float64 negative zero as the integer-looking token -0. */
    private static String preserveNegativeZero(String json) {
        StringBuilder out = null;
        int copiedThrough = 0;
        boolean string = false;
        for (int i = 0; i < json.length(); i++) {
            char ch = json.charAt(i);
            if (string && ch == '\\') {
                if (++i >= json.length()) {
                    throw invalid("INVALID_STORED_DATA");
                }
            } else if (ch == '"') {
                string = !string;
            } else if (!string && ch == '-' && i + 1 < json.length() && json.charAt(i + 1) == '0'
                    && (i + 2 == json.length() || ",]} \t\r\n".indexOf(json.charAt(i + 2)) >= 0)) {
                if (out == null) { out = new StringBuilder(json.length() + 8); }
                out.append(json, copiedThrough, i).append("-0.0");
                i++;
                copiedThrough = i + 1;
            }
        }
        return out == null ? json : out.append(json, copiedThrough, json.length()).toString();
    }

    private static String pythonFloat(JsonNode value) {
        require(value != null && value.isNumber(), "MISSING_NUMERIC_VALUE");
        double number = value.asDouble();
        require(Double.isFinite(number), "UNSUPPORTED_FLOAT_RANGE");
        if (number == 0) {
            return Double.doubleToRawLongBits(number) < 0 ? "-0.0" : "0.0";
        }
        BigDecimal decimal = BigDecimal.valueOf(number).stripTrailingZeros();
        // Double.toString can keep a second significant digit (e.g. 4.9e-324), unlike Python repr.
        while (decimal.precision() > 1) {
            BigDecimal shorter = decimal.round(new MathContext(decimal.precision() - 1, RoundingMode.HALF_EVEN))
                    .stripTrailingZeros();
            if (Double.doubleToRawLongBits(shorter.doubleValue()) != Double.doubleToRawLongBits(number)) {
                break;
            }
            decimal = shorter;
        }
        double absolute = Math.abs(number);
        if (absolute >= 1e-4 && absolute < 1e16) {
            String fixed = decimal.toPlainString();
            return fixed.indexOf('.') < 0 ? fixed + ".0" : fixed;
        }
        String digits = decimal.unscaledValue().abs().toString();
        int exponent = digits.length() - decimal.scale() - 1;
        String mantissa = digits.length() == 1 ? digits : digits.charAt(0) + "." + digits.substring(1);
        String exponentDigits = Integer.toString(Math.abs(exponent));
        if (exponentDigits.length() < 2) {
            exponentDigits = "0" + exponentDigits;
        }
        return (number < 0 ? "-" : "") + mantissa + "e" + (exponent < 0 ? "-" : "+") + exponentDigits;
    }

    private static void quote(StringBuilder out, String value) {
        out.append('"');
        for (int i = 0; i < value.length(); i++) {
            char ch = value.charAt(i);
            switch (ch) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\b' -> out.append("\\b");
                case '\f' -> out.append("\\f");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (ch < 0x20) {
                        out.append("\\u00").append(Character.forDigit(ch >>> 4, 16))
                                .append(Character.forDigit(ch & 15, 16));
                    } else {
                        if (Character.isSurrogate(ch)) {
                            require(Character.isHighSurrogate(ch) && i + 1 < value.length()
                                    && Character.isLowSurrogate(value.charAt(i + 1)), "INVALID_UNICODE");
                            out.append(ch).append(value.charAt(++i));
                        } else {
                            out.append(ch);
                        }
                    }
                }
            }
        }
        out.append('"');
    }

    private abstract static class Scanner {
        final String input;
        final StringBuilder output;
        int position;

        Scanner(String input) {
            this(input, input.length());
        }

        Scanner(String input, int initialCapacity) {
            this.input = input;
            this.output = new StringBuilder(initialCapacity);
        }

        char peek() {
            return position == input.length() ? '\0' : input.charAt(position);
        }

        void whitespace() {
            while (position < input.length() && " \t\r\n".indexOf(peek()) >= 0) {
                output.append(input.charAt(position++));
            }
        }

        void punctuation(char expected) {
            require(peek() == expected, "INVALID_SHAPE_SYNTAX");
            output.append(input.charAt(position++));
        }

        String stringToken() {
            int from = position;
            skipString();
            return input.substring(from, position);
        }

        void skipString() {
            require(peek() == '"', "INVALID_SHAPE_SYNTAX");
            position++;
            while (position < input.length()) {
                char ch = input.charAt(position++);
                if (ch == '\\') {
                    require(position < input.length(), "INVALID_SHAPE_SYNTAX");
                    position++;
                } else if (ch == '"') {
                    return;
                }
            }
            throw invalid("INVALID_SHAPE_SYNTAX");
        }

        String key(Set<String> seen, boolean root) {
            whitespace();
            String token = stringToken();
            String name = token.indexOf('\\') < 0 ? token.substring(1, token.length() - 1)
                    : JSON.readTree(token).asString();
            require(seen.add(name), "DUPLICATE_JSON_KEY");
            require(!root || ROOT_KEYS.contains(name), "UNSUPPORTED_ROOT_KEY");
            output.append(token);
            whitespace();
            punctuation(':');
            return name;
        }

        void finish() {
            whitespace();
            require(position == input.length(), "INVALID_SHAPE_SYNTAX");
        }
    }

    private static final class ShapeEncoder extends Scanner {
        private int dataStart = -1;
        private int dataEnd = -1;
        ShapeEncoder(String input) { super(input, Math.min(input.length(), 512)); }

        boolean matchesData(String data) {
            return data != null && dataStart >= 0 && data.length() == dataEnd - dataStart
                    && input.regionMatches(dataStart, data, 0, data.length());
        }

        String encode() {
            value(0);
            finish();
            return output.toString();
        }

        private void value(int depth) {
            require(depth <= MAX_DEPTH, "NESTING_TOO_DEEP");
            whitespace();
            switch (peek()) {
                case '{' -> {
                    punctuation('{');
                    whitespace();
                    Set<String> seen = new HashSet<>();
                    if (peek() != '}') {
                        while (true) {
                            String name = key(seen, depth == 0);
                            boolean rootData = depth == 0 && name.equals("data");
                            if (rootData) { whitespace(); dataStart = position; }
                            value(depth + 1);
                            if (rootData) { dataEnd = position; }
                            whitespace();
                            if (peek() != ',') { break; }
                            punctuation(',');
                        }
                    }
                    punctuation('}');
                }
                case '[' -> {
                    punctuation('[');
                    whitespace();
                    if (peek() != ']') {
                        while (true) {
                            value(depth + 1);
                            whitespace();
                            if (peek() != ',') { break; }
                            punctuation(',');
                        }
                    }
                    punctuation(']');
                }
                case '"' -> skipString();
                default -> {
                    int start = position;
                    while (position < input.length() && ",]} \t\r\n".indexOf(peek()) < 0) { position++; }
                    String token = input.substring(start, position);
                    require(!token.isEmpty(), "INVALID_SHAPE_SYNTAX");
                    if (token.equals("null")) { output.append("null"); }
                    else if (token.equals("true") || token.equals("false")) { output.append('B'); }
                    else { output.append(token.indexOf('.') >= 0 || token.indexOf('e') >= 0 || token.indexOf('E') >= 0 ? 'F' : 'I'); }
                }
            }
        }
    }

    private static final class ShapeDecoder extends Scanner {
        ShapeDecoder(String input) { super(input); }

        String decode(JsonNode values) {
            value(values, 0);
            finish();
            return output.toString();
        }

        private void value(JsonNode stored, int depth) {
            require(depth <= MAX_DEPTH, "NESTING_TOO_DEEP");
            whitespace();
            switch (peek()) {
                case '{' -> {
                    punctuation('{');
                    whitespace();
                    Set<String> seen = new HashSet<>();
                    if (peek() != '}') {
                        while (true) {
                            String name = key(seen, depth == 0);
                            value(stored == null ? null : stored.get(name), depth + 1);
                            whitespace();
                            if (peek() != ',') { break; }
                            punctuation(',');
                        }
                    }
                    punctuation('}');
                }
                case '[' -> {
                    punctuation('[');
                    whitespace();
                    // A single string becomes []; native JSON supplies the array length in that case.
                    if (peek() != ']' || stored != null && stored.isArray() && !stored.isEmpty()) {
                        int index = 0;
                        while (true) {
                            value(stored == null ? null : stored.get(index++), depth + 1);
                            whitespace();
                            if (peek() != ',') { break; }
                            punctuation(',');
                        }
                        require(stored != null && stored.isArray() && stored.size() == index, "ARRAY_LENGTH_MISMATCH");
                    }
                    punctuation(']');
                }
                case 'n' -> {
                    require(input.startsWith("null", position), "INVALID_SHAPE_SYNTAX");
                    position += 4;
                    output.append("null");
                }
                case 'I' -> {
                    position++;
                    require(stored != null && stored.isNumber(), "MISSING_NUMERIC_VALUE");
                    if (stored.isIntegralNumber() && stored.canConvertToLong()) {
                        output.append(stored.asLong());
                    } else {
                        // Native JSON may promote an integer in a mixed array to Float64.
                        // Keep exact conversion for that case and for UInt64 above Long.MAX_VALUE.
                        output.append(new BigDecimal(stored.toString()).toBigIntegerExact());
                    }
                }
                case 'F' -> { position++; output.append(pythonFloat(stored)); }
                case 'B' -> {
                    position++;
                    require(stored != null, "MISSING_BOOLEAN_VALUE");
                    if (stored.isBoolean()) {
                        output.append(stored.asBoolean());
                    } else if (stored.isNumber() && (stored.asDouble() == 0 || stored.asDouble() == 1)) {
                        // Native JSON promotes [1,true] to Array(Int64), while shape retains the boolean kind.
                        output.append(stored.asDouble() == 1);
                    } else if (stored.isString() && (stored.asString().equals("true") || stored.asString().equals("false"))) {
                        // ["x",true] is promoted to Array(String).
                        output.append(stored.asString());
                    } else {
                        throw invalid("MISSING_BOOLEAN_VALUE");
                    }
                }
                default -> {
                    require(peek() == ',' || peek() == '}' || peek() == ']', "INVALID_SHAPE_SYNTAX");
                    require(stored != null && stored.isString(), "MISSING_STRING_VALUE");
                    quote(output, stored.asString());
                }
            }
        }
    }

    private static void require(boolean condition, String code) {
        if (!condition) { throw invalid(code); }
    }

    private static CodecFailure invalid(String code) { return new CodecFailure(code); }

    /** Contains only a stable reason code, never source data or a Jackson exception cause. */
    private static final class CodecFailure extends IllegalArgumentException {
        private final String code;
        private CodecFailure(String code) { super(code); this.code = code; }
    }
}
