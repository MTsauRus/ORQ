package ssafy.a508.logcollector.api;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.HexFormat;

import org.springframework.stereotype.Component;
import ssafy.a508.logcollector.role.ApiRole;
import ssafy.a508.logcollector.store.LogReader.StoredLog;
import tools.jackson.databind.ObjectMapper;

@Component
@ApiRole
public class LogCursorCodec {
    private final ObjectMapper mapper;

    public LogCursorCodec(ObjectMapper mapper) { this.mapper = mapper; }

    public record Cursor(int version, String query, long eventMillis, String deviceId, String source, long offset) { }

    public String encode(LogSearchQuery query, StoredLog last) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(mapper.writeValueAsBytes(
                new Cursor(1, fingerprint(query), last.eventTime().toEpochMilli(), last.deviceId(), last.source(), last.offset())));
    }

    public Cursor decode(LogSearchQuery query) {
        if (query.cursor() == null) return null;
        try {
            Cursor cursor = mapper.readValue(Base64.getUrlDecoder().decode(query.cursor()), Cursor.class);
            if (cursor.version() != 1 || !fingerprint(query).equals(cursor.query()) || cursor.offset() < 0
                    || cursor.deviceId() == null || !LogQuery.DEVICE_ID.matcher(cursor.deviceId()).matches()
                    || cursor.source() == null || cursor.source().isEmpty() || cursor.source().length() > 1024
                    || cursor.eventMillis() < query.from().toEpochMilli() || cursor.eventMillis() >= query.to().toEpochMilli()) {
                throw new BadQueryException("cursor does not match the search conditions");
            }
            return cursor;
        } catch (RuntimeException e) {
            throw new BadQueryException("invalid cursor or changed search conditions");
        }
    }

    private String fingerprint(LogSearchQuery q) {
        var withoutCursor = new LogSearchQuery(q.from(), q.to(), q.deviceIds(), q.logTypes(), q.levels(),
                q.onlyErrors(), q.text(), q.textMode(), q.tokens(), q.dataConditions(), q.limit(), null);
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(mapper.writeValueAsString(withoutCursor).getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is unavailable", e);
        }
    }
}
