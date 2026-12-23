package ssafy.a508.logcollector.ingest;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.regex.Pattern;

import org.springframework.http.HttpStatus;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.ObjectReader;

/**
 * NDJSON body를 envelope 목록으로 읽는다. 하나라도 틀리면 요청 전체를 거절한다(부분 발행 없음).
 *
 * <p>envelope 줄 자체는 JSON으로 해석하지만, 그 안의 raw 문자열은 해석 결과로 다시 쓰지 않는다.
 * Fluent Bit은 비ASCII를 {@code \\uXXXX}로 이스케이프해 보내는데, 디코딩한 문자열은 파일의 원래 줄과 같다.
 */
public class EnvelopeReader {

    static final Pattern DEVICE_ID = Pattern.compile("^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$");

    private final ObjectReader reader;
    private final SourcePath sourcePath;
    private final int maxRawBytes;

    public EnvelopeReader(ObjectMapper mapper, SourcePath sourcePath, int maxRawBytes) {
        this.reader = mapper.readerFor(JsonNode.class).with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
        this.sourcePath = sourcePath;
        this.maxRawBytes = maxRawBytes;
    }

    public List<LogEnvelope> read(byte[] body) {
        List<LogEnvelope> out = new ArrayList<>();
        int lineNo = 0;
        int start = 0;
        while (start <= body.length) {
            int end = indexOf(body, (byte) '\n', start);
            int stop = end < 0 ? body.length : end;
            lineNo++;
            int len = stop - start;
            if (len > 0 && body[stop - 1] == '\r') {
                len--;
            }
            if (!isBlank(body, start, len)) {
                out.add(readLine(lineNo, body, start, len));
            }
            if (end < 0) {
                break;
            }
            start = end + 1;
        }
        if (out.isEmpty()) {
            throw new IngestRejectedException(HttpStatus.BAD_REQUEST, "EMPTY_BODY", "request has no envelope lines");
        }
        return out;
    }

    private LogEnvelope readLine(int lineNo, byte[] body, int start, int len) {
        JsonNode node;
        try {
            node = reader.readValue(body, start, len);
        } catch (JacksonException e) {
            // Jackson 메시지에는 입력 일부가 들어갈 수 있어 응답 · 로그에 쓰지 않는다.
            throw IngestRejectedException.badEnvelope(lineNo, "malformed envelope JSON");
        }
        if (node == null || !node.isObject()) {
            throw IngestRejectedException.badEnvelope(lineNo, "envelope is not a JSON object");
        }

        String deviceId = text(node, "device_id", lineNo);
        if (!DEVICE_ID.matcher(deviceId).matches()) {
            throw IngestRejectedException.badEnvelope(lineNo, "device_id has unexpected characters or length");
        }

        Optional<String> source = sourcePath.canonicalize(text(node, "source", lineNo));
        if (source.isEmpty()) {
            throw IngestRejectedException.badEnvelope(lineNo, "source is outside the allowed root or not canonical");
        }

        JsonNode offsetNode = node.get("offset");
        if (offsetNode == null || !offsetNode.isIntegralNumber() || !offsetNode.canConvertToLong()
                || offsetNode.asLong() < 0) {
            throw IngestRejectedException.badEnvelope(lineNo, "offset must be a non-negative integer");
        }

        Instant collectedAt;
        try {
            collectedAt = OffsetDateTime.parse(text(node, "collected_at", lineNo)).toInstant();
        } catch (DateTimeParseException e) {
            throw IngestRejectedException.badEnvelope(lineNo, "collected_at must be ISO 8601 with offset");
        }

        // raw는 디코딩한 문자열 그대로 쓴다. 파일 줄 구분자(LF/CRLF)는 Fluent Bit이 이미 떼고 보내므로
        // 여기 남은 \r · 공백은 원문 내용이다. 위 read()의 \r 처리는 envelope 줄(body) 구분자에만 적용된다.
        String raw = text(node, "raw", lineNo);
        if (raw.getBytes(StandardCharsets.UTF_8).length > maxRawBytes) {
            throw new IngestRejectedException(HttpStatus.CONTENT_TOO_LARGE, "RAW_TOO_LARGE",
                    "line " + lineNo + ": raw exceeds " + maxRawBytes + " bytes");
        }
        return new LogEnvelope(deviceId, source.get(), offsetNode.asLong(), collectedAt, raw);
    }

    private static String text(JsonNode node, String field, int lineNo) {
        JsonNode v = node.get(field);
        if (v == null || !v.isString()) {
            throw IngestRejectedException.badEnvelope(lineNo, field + " must be a string");
        }
        return v.asString();
    }

    private static int indexOf(byte[] a, byte b, int from) {
        for (int i = from; i < a.length; i++) {
            if (a[i] == b) {
                return i;
            }
        }
        return -1;
    }

    private static boolean isBlank(byte[] a, int start, int len) {
        for (int i = start; i < start + len; i++) {
            byte c = a[i];
            if (c != ' ' && c != '\t' && c != '\r') {
                return false;
            }
        }
        return true;
    }
}
