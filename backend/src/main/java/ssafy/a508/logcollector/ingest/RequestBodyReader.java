package ssafy.a508.logcollector.ingest;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Arrays;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.LongConsumer;

import org.springframework.http.HttpStatus;

/**
 * 수집 요청 본문을 읽는다(SRV-201). 전송 바이트 상한 → 구현체로 해석(gzip이면 해제) → 해제 후 상한 순으로 막는다.
 *
 * <p>해석 방식은 {@link RequestBodyDecoder} 구현체로 나뉘고(SRV-211), 요청마다 {@code Content-Encoding}으로 고른다.
 * 상한 · 예약 알림 · 413은 구현체와 상관없이 여기서 똑같이 건다.
 *
 * <p>읽을 때마다 지금까지 모인 해제 후 바이트 수를 {@code budget}에 알린다. 유입 상한({@link AdmissionLimiter})이
 * 다 풀린 뒤가 아니라 읽는 도중에 예약을 늘려서, 작은 gzip 요청 여럿이 동시에 크게 풀리는 순간에도 상한을 넘지 않는다.
 *
 * <p>오류 메시지에 본문 내용을 넣지 않는다(에이전트가 응답을 자기 로그에 찍는다).
 */
public class RequestBodyReader {

    /**
     * @param bytes     해제 후 본문
     * @param wireBytes 실제로 받은 전송 바이트(gzip이면 압축된 크기)
     * @param decoder   본문을 해석한 구현체. 메트릭 태그는 {@link RequestBodyDecoder#tag()}
     */
    public record Body(byte[] bytes, long wireBytes, RequestBodyDecoder decoder) {
    }

    static final int CHUNK = 64 * 1024;

    private final int maxBodyBytes;
    private final int maxInflatedBytes;
    private final Map<String, RequestBodyDecoder> decoders = new HashMap<>();

    /** @param decoders 받을 해석 방식. 같은 헤더 값을 두 구현체가 받으면 시작하지 않는다 */
    public RequestBodyReader(int maxBodyBytes, int maxInflatedBytes, List<? extends RequestBodyDecoder> decoders) {
        this.maxBodyBytes = maxBodyBytes;
        this.maxInflatedBytes = maxInflatedBytes;
        for (RequestBodyDecoder decoder : decoders) {
            for (String value : decoder.headerValues()) {
                RequestBodyDecoder before = this.decoders.put(value.toLowerCase(Locale.ROOT), decoder);
                if (before != null) {
                    throw new IllegalArgumentException("Content-Encoding " + value + " has two decoders");
                }
            }
        }
    }

    /** {@code Content-Encoding} 헤더로 구현체를 고른다. 없음 · 빈 값은 identity. 등록되지 않은 값과 여러 개 나열은 415. */
    public RequestBodyDecoder decoderFor(String header) {
        String key = header == null || header.isBlank() ? "identity" : header.trim().toLowerCase(Locale.ROOT);
        RequestBodyDecoder decoder = decoders.get(key);
        if (decoder == null) {
            throw new IngestRejectedException(HttpStatus.UNSUPPORTED_MEDIA_TYPE, "UNSUPPORTED_ENCODING",
                    "Content-Encoding must be identity or gzip");
        }
        return decoder;
    }

    /** 선언된 길이로 본문을 읽기 전에 거절한다. 실제로 읽은 바이트는 {@link #read}에서 다시 센다. */
    public void checkDeclaredLength(long contentLength) {
        if (contentLength > maxBodyBytes) {
            throw bodyTooLarge();
        }
    }

    /**
     * @param budget 지금까지 읽은 해제 후 바이트 합을 받는다. 상한을 넘으면 예외를 던져 읽기를 멈추게 한다
     */
    public Body read(InputStream wire, RequestBodyDecoder decoder, LongConsumer budget) throws IOException {
        CountingLimit counted = new CountingLimit(wire, maxBodyBytes);
        boolean inflated = decoder.transforms();
        try (InputStream decoded = decoder.decode(counted)) {
            byte[] bytes = drain(decoded, inflated ? maxInflatedBytes : maxBodyBytes, budget, inflated);
            return new Body(bytes, counted.count(), decoder);
        }
    }

    private byte[] drain(InputStream in, int max, LongConsumer budget, boolean inflated) throws IOException {
        // 증분마다 전체 본문을 2배 배열로 복사하지 않는다. 고정 크기 조각을 모으고
        // envelope 파서가 요구하는 연속 배열은 마지막에 한 번만 만든다.
        List<byte[]> chunks = new ArrayList<>();
        byte[] buf = new byte[(int) Math.min(CHUNK, (long) max + 1)];
        int used = 0;
        int total = 0;
        while (true) {
            if (used == buf.length) {
                // 딱 맞는 크기의 요청을 EOF 확인 때문에 확장하지 않는다. gzip은 여기서도
                // CRC/트레일러를 끝까지 검사하므로 잘린 입력을 성공으로 바꾸지 않는다.
                int next = in.read();
                if (next < 0) break;
                if (total == max) throw inflated ? inflatedTooLarge() : bodyTooLarge();
                budget.accept(++total);
                chunks.add(buf);
                buf = new byte[(int) Math.min(CHUNK, (long) max - total + 1)];
                buf[0] = (byte) next;
                used = 1;
                continue;
            }
            int n = in.read(buf, used, buf.length - used);
            if (n < 0) {
                break;
            }
            total += n;
            used += n;
            if (total > max) {
                throw inflated ? inflatedTooLarge() : bodyTooLarge();
            }
            budget.accept(total);
        }
        if (chunks.isEmpty()) return used == buf.length ? buf : Arrays.copyOf(buf, used);
        byte[] body = new byte[total];
        int offset = 0;
        for (int i = 0; i < chunks.size(); i++) {
            byte[] chunk = chunks.set(i, null);
            System.arraycopy(chunk, 0, body, offset, chunk.length);
            offset += chunk.length;
        }
        System.arraycopy(buf, 0, body, offset, used);
        return body;
    }

    private IngestRejectedException bodyTooLarge() {
        return new IngestRejectedException(HttpStatus.CONTENT_TOO_LARGE, "BODY_TOO_LARGE",
                "request body exceeds " + maxBodyBytes + " bytes");
    }

    private IngestRejectedException inflatedTooLarge() {
        return new IngestRejectedException(HttpStatus.CONTENT_TOO_LARGE, "INFLATED_TOO_LARGE",
                "decompressed body exceeds " + maxInflatedBytes + " bytes");
    }

    /** 받은 전송 바이트를 세고, 상한을 넘으면 413으로 멈춘다. 구현체가 아래에서 읽어도 같은 상한이 걸린다. */
    private final class CountingLimit extends FilterInputStream {

        private final long limit;
        private long count;

        CountingLimit(InputStream in, long limit) {
            super(in);
            this.limit = limit;
        }

        long count() {
            return count;
        }

        @Override
        public int read() throws IOException {
            int b = super.read();
            if (b >= 0) {
                advance(1);
            }
            return b;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            int n = super.read(b, off, (int) Math.min(len, limit + 1 - count));
            if (n > 0) {
                advance(n);
            }
            return n;
        }

        @Override
        public long skip(long n) throws IOException {
            long skipped = super.skip(Math.min(n, limit + 1 - count));
            advance(skipped);
            return skipped;
        }

        private void advance(long n) {
            count += n;
            if (count > limit) {
                throw bodyTooLarge();
            }
        }
    }
}
