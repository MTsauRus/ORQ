package ssafy.a508.logcollector.api;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;

import ssafy.a508.logcollector.store.LogSearchReader.Position;

/**
 * 화면에는 불투명 문자열로 준다: 받은 값을 그대로 돌려주기만 하면 되고, 서버가 내용을 바꿔도 화면 코드는 그대로다.
 * 내용은 정렬 방향과 마지막 행의 위치(시각 · 장비 · 경로 · offset). source가 마지막이라 어떤 문자가 와도 나뉘지 않는다.
 * 서명은 하지 않는다: 바꾼 커서로 얻는 것은 원래 조건 안의 다른 위치뿐이다.
 */
final class SearchCursor {

    private static final String VERSION = "1";

    private SearchCursor() {
    }

    static String encode(boolean descending, Position p) {
        String body = String.join("\n", VERSION, descending ? "d" : "a", Long.toString(p.eventTime().toEpochMilli()),
                Long.toString(p.offset()), p.deviceId(), p.source());
        return Base64.getUrlEncoder().withoutPadding().encodeToString(body.getBytes(StandardCharsets.UTF_8));
    }

    static Decoded decode(String cursor) {
        String[] f;
        try {
            f = new String(Base64.getUrlDecoder().decode(cursor), StandardCharsets.UTF_8).split("\n", 6);
        } catch (IllegalArgumentException e) {
            throw invalid();
        }
        if (f.length != 6 || !VERSION.equals(f[0]) || !(f[1].equals("d") || f[1].equals("a"))
                || !LogQuery.DEVICE_ID.matcher(f[4]).matches() || f[5].isEmpty()) {
            throw invalid();
        }
        try {
            long offset = Long.parseLong(f[3]);
            if (offset < 0) {
                throw invalid();
            }
            return new Decoded(f[1].equals("d"), new Position(Instant.ofEpochMilli(Long.parseLong(f[2])), f[4], f[5], offset));
        } catch (NumberFormatException e) {
            throw invalid();
        }
    }

    private static BadQueryException invalid() {
        return new BadQueryException("cursor is malformed; pass nextCursor from the previous response unchanged");
    }

    record Decoded(boolean descending, Position position) {
    }
}
