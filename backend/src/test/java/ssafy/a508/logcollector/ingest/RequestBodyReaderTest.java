package ssafy.a508.logcollector.ingest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.zip.GZIPOutputStream;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.http.HttpStatus;

import ssafy.a508.logcollector.ingest.RequestBodyReader.Body;

/**
 * SRV-201 본문 읽기: 전송 상한 · gzip 해제 · 해제 후 상한 · 손상 · 미지원 인코딩.
 * SRV-211: 구현체 선택과, 어떤 구현체가 와도 공통 상한 · 예약 알림이 걸리는지. 입력은 전부 합성.
 */
class RequestBodyReaderTest {

    private static final int MAX_BODY = 4096;
    private static final int MAX_INFLATED = 8192;
    private static final RequestBodyDecoder IDENTITY = new IdentityBodyDecoder();
    private static final RequestBodyDecoder GZIP = new GzipBodyDecoder();

    private final RequestBodyReader reader = new RequestBodyReader(MAX_BODY, MAX_INFLATED, List.of(IDENTITY, GZIP));

    /** 시험용 구현체: 받은 1바이트를 {@code FACTOR}바이트로 부풀린다. gzip 없이 공통 계층의 해제 후 상한만 본다. */
    private static final class Repeat implements RequestBodyDecoder {

        static final int FACTOR = 1024;

        @Override
        public List<String> headerValues() {
            return List.of("X-Repeat");
        }

        @Override
        public String tag() {
            return "repeat";
        }

        @Override
        public boolean transforms() {
            return true;
        }

        @Override
        public InputStream decode(InputStream wire) {
            return new InputStream() {
                private int left;
                private int current;

                @Override
                public int read() throws IOException {
                    if (left == 0) {
                        current = wire.read();
                        if (current < 0) {
                            return -1;
                        }
                        left = FACTOR;
                    }
                    left--;
                    return current;
                }
            };
        }
    }

    static byte[] gzip(byte[] plain) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (GZIPOutputStream gz = new GZIPOutputStream(out)) {
            gz.write(plain);
        }
        return out.toByteArray();
    }

    private static byte[] ndjson(int lines) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < lines; i++) {
            sb.append("{\"device_id\":\"TEST-0001\",\"offset\":").append(i * 100).append(",\"raw\":\"합성 줄 ")
                    .append(i).append("\"}\n");
        }
        return sb.toString().getBytes(StandardCharsets.UTF_8);
    }

    private Body read(byte[] wire, RequestBodyDecoder decoder) throws IOException {
        return reader.read(new ByteArrayInputStream(wire), decoder, total -> { });
    }

    private static void assertRejected(ThrowingRead action, HttpStatus status, String code) {
        assertThatThrownBy(action::run).isInstanceOfSatisfying(IngestRejectedException.class, e -> {
            assertThat(e.status()).isEqualTo(status);
            assertThat(e.code()).isEqualTo(code);
        });
    }

    @FunctionalInterface
    interface ThrowingRead {
        void run() throws Exception;
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {"identity", "IDENTITY", " identity "})
    @DisplayName("Content-Encoding 없음 · 빈 값 · identity는 비압축")
    void 비압축_헤더(String header) {
        assertThat(reader.decoderFor(header)).isSameAs(IDENTITY);
    }

    @ParameterizedTest
    @ValueSource(strings = {"gzip", "GZIP", "x-gzip", " gzip "})
    @DisplayName("gzip · x-gzip은 해제한다")
    void gzip_헤더(String header) {
        assertThat(reader.decoderFor(header)).isSameAs(GZIP);
    }

    @ParameterizedTest
    @ValueSource(strings = {"deflate", "br", "zstd", "gzip, br", "gzip,identity"})
    @DisplayName("그 밖의 인코딩과 여러 개 나열은 415 UNSUPPORTED_ENCODING")
    void 미지원_인코딩(String header) {
        assertRejected(() -> reader.decoderFor(header), HttpStatus.UNSUPPORTED_MEDIA_TYPE, "UNSUPPORTED_ENCODING");
    }

    @Test
    @DisplayName("선언된 길이가 전송 상한을 넘으면 읽기 전에 413. 길이를 모르면(-1) 통과")
    void 선언_길이() {
        reader.checkDeclaredLength(-1);
        reader.checkDeclaredLength(MAX_BODY);
        assertRejected(() -> reader.checkDeclaredLength(MAX_BODY + 1), HttpStatus.CONTENT_TOO_LARGE, "BODY_TOO_LARGE");
    }

    @Test
    @DisplayName("비압축 본문은 그대로 읽고 전송 바이트를 센다")
    void 비압축_정상() throws IOException {
        byte[] plain = ndjson(20);
        Body body = read(plain, IDENTITY);
        assertThat(body.bytes()).isEqualTo(plain);
        assertThat(body.wireBytes()).isEqualTo(plain.length);
        assertThat(body.decoder()).isSameAs(IDENTITY);
    }

    @Test
    @DisplayName("비압축 본문이 실제로 상한을 넘으면 413(헤더를 속여도 막힌다)")
    void 비압축_초과() {
        assertRejected(() -> read(new byte[MAX_BODY + 1], IDENTITY),
                HttpStatus.CONTENT_TOO_LARGE, "BODY_TOO_LARGE");
    }

    @Test
    @DisplayName("상한과 정확히 같은 크기는 받는다")
    void 경계() throws IOException {
        assertThat(read(new byte[MAX_BODY], IDENTITY).bytes()).hasSize(MAX_BODY);
        byte[] exact = new byte[MAX_INFLATED];
        Arrays.fill(exact, (byte) 'a');
        assertThat(read(gzip(exact), GZIP).bytes()).hasSize(MAX_INFLATED);
    }

    @ParameterizedTest
    @ValueSource(ints = {65535, 65536, 65537, 131072, 131073, 196608})
    @DisplayName("본문 조각 경계 전후와 정확한 상한에서도 원문·바이트 계측을 보존한다")
    void 조각_경계(int length) throws IOException {
        byte[] plain = new byte[length];
        new Random(403).nextBytes(plain);
        for (RequestBodyDecoder decoder : List.of(IDENTITY, GZIP)) {
            byte[] wire = decoder.transforms() ? gzip(plain) : plain;
            RequestBodyReader bounded = new RequestBodyReader(wire.length, length, List.of(IDENTITY, GZIP));
            List<Long> budgets = new ArrayList<>();
            Body actual = bounded.read(new ByteArrayInputStream(wire), decoder, budgets::add);
            assertThat(actual.bytes()).isEqualTo(plain);
            assertThat(actual.wireBytes()).isEqualTo(wire.length);
            assertThat(budgets).isSorted().last().isEqualTo((long) length);
        }
    }

    @Test
    @DisplayName("조각 경계에 딱 맞는 gzip도 마지막 CRC를 검사하며 추가 1바이트는 상한에서 거절한다")
    void 조각_경계_CRC와_초과() throws IOException {
        int max = RequestBodyReader.CHUNK * 2;
        RequestBodyReader bounded = new RequestBodyReader(max, max, List.of(IDENTITY, GZIP));
        byte[] wire = gzip(new byte[max]);
        wire[wire.length - 8] ^= 0x5A;
        assertRejected(() -> bounded.read(new ByteArrayInputStream(wire), GZIP, ignored -> { }),
                HttpStatus.BAD_REQUEST, "MALFORMED_ENCODING");
        assertRejected(() -> bounded.read(new ByteArrayInputStream(new byte[max + 1]), IDENTITY, ignored -> { }),
                HttpStatus.CONTENT_TOO_LARGE, "BODY_TOO_LARGE");
        assertRejected(() -> bounded.read(new ByteArrayInputStream(gzip(new byte[max + 1])), GZIP, ignored -> { }),
                HttpStatus.CONTENT_TOO_LARGE, "INFLATED_TOO_LARGE");
    }

    @Test
    @DisplayName("gzip 본문을 풀어 원래 바이트를 그대로 돌려준다(한글 포함). 전송 바이트는 압축된 크기")
    void gzip_정상() throws IOException {
        byte[] plain = ndjson(40);
        byte[] wire = gzip(plain);
        Body body = read(wire, GZIP);
        assertThat(body.bytes()).isEqualTo(plain);
        assertThat(body.wireBytes()).isEqualTo(wire.length);
        assertThat(body.decoder()).isSameAs(GZIP);
    }

    @Test
    @DisplayName("여러 gzip 멤버를 이어 붙인 본문도 전부 푼다")
    void gzip_여러_멤버() throws IOException {
        byte[] a = ndjson(3);
        byte[] b = "{\"second\":true}\n".getBytes(StandardCharsets.UTF_8);
        ByteArrayOutputStream wire = new ByteArrayOutputStream();
        wire.write(gzip(a));
        wire.write(gzip(b));
        ByteArrayOutputStream expected = new ByteArrayOutputStream();
        expected.write(a);
        expected.write(b);
        assertThat(read(wire.toByteArray(), GZIP).bytes()).isEqualTo(expected.toByteArray());
    }

    @Test
    @DisplayName("작은 전송 바이트가 크게 풀리면(팽창) 해제 후 상한에서 413 INFLATED_TOO_LARGE")
    void gzip_팽창() throws IOException {
        byte[] wire = gzip(new byte[1024 * 1024]);
        assertThat(wire.length).isLessThan(MAX_BODY);
        assertRejected(() -> read(wire, GZIP), HttpStatus.CONTENT_TOO_LARGE, "INFLATED_TOO_LARGE");
    }

    @Test
    @DisplayName("압축된 전송 바이트 자체가 상한을 넘으면 413 BODY_TOO_LARGE")
    void gzip_전송_초과() throws IOException {
        byte[] noise = new byte[MAX_BODY * 2];
        new Random(208).nextBytes(noise);
        byte[] wire = gzip(noise);
        assertThat(wire.length).isGreaterThan(MAX_BODY);
        assertRejected(() -> read(wire, GZIP), HttpStatus.CONTENT_TOO_LARGE, "BODY_TOO_LARGE");
    }

    @Test
    @DisplayName("gzip이라면서 gzip이 아니거나 빈 본문이면 400 MALFORMED_ENCODING")
    void gzip_아님() {
        assertRejected(() -> read(ndjson(2), GZIP), HttpStatus.BAD_REQUEST, "MALFORMED_ENCODING");
        assertRejected(() -> read(new byte[0], GZIP), HttpStatus.BAD_REQUEST, "MALFORMED_ENCODING");
    }

    @Test
    @DisplayName("중간에 끊긴 gzip, CRC가 틀린 gzip은 400 MALFORMED_ENCODING")
    void gzip_손상() throws IOException {
        byte[] wire = gzip(ndjson(30));
        byte[] truncated = Arrays.copyOf(wire, wire.length / 2);
        assertRejected(() -> read(truncated, GZIP), HttpStatus.BAD_REQUEST, "MALFORMED_ENCODING");

        byte[] badCrc = wire.clone();
        badCrc[badCrc.length - 8] ^= 0x5A;
        assertRejected(() -> read(badCrc, GZIP), HttpStatus.BAD_REQUEST, "MALFORMED_ENCODING");
    }

    @Test
    @DisplayName("읽을 때마다 지금까지의 해제 후 바이트 합을 예산에 알린다. 예산이 거절하면 그 자리에서 멈춘다")
    void 예산_알림() throws IOException {
        byte[] plain = new byte[RequestBodyReader.CHUNK * 3];
        Arrays.fill(plain, (byte) 'z');
        RequestBodyReader wide = new RequestBodyReader(1 << 20, 1 << 20, List.of(IDENTITY, GZIP));
        List<Long> seen = new ArrayList<>();
        wide.read(new ByteArrayInputStream(gzip(plain)), GZIP, seen::add);
        assertThat(seen).isSorted().last().isEqualTo((long) plain.length);
        assertThat(seen.size()).isGreaterThanOrEqualTo(3);

        assertThatThrownBy(() -> wide.read(new ByteArrayInputStream(plain), IDENTITY, total -> {
            if (total > RequestBodyReader.CHUNK) {
                throw new IngestBusyException("budget");
            }
        })).isInstanceOf(IngestBusyException.class);
    }

    @Test
    @DisplayName("구현체 목록에 넣은 헤더 값만 받는다(대소문자 무시). 빼면 그 값은 415")
    void 구현체_선택() {
        Repeat repeat = new Repeat();
        RequestBodyReader custom = new RequestBodyReader(MAX_BODY, MAX_INFLATED, List.of(IDENTITY, repeat));
        assertThat(custom.decoderFor(" x-repeat ")).isSameAs(repeat);
        assertThat(custom.decoderFor(null)).isSameAs(IDENTITY);
        assertRejected(() -> custom.decoderFor("gzip"), HttpStatus.UNSUPPORTED_MEDIA_TYPE, "UNSUPPORTED_ENCODING");
    }

    @Test
    @DisplayName("같은 헤더 값을 두 구현체가 받으면 만들 때 실패한다")
    void 구현체_중복() {
        assertThatThrownBy(() -> new RequestBodyReader(MAX_BODY, MAX_INFLATED, List.of(GZIP, new GzipBodyDecoder())))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("gzip이 아닌 구현체가 부풀려도 해제 후 상한(직전 · 정확 · 초과)과 전송 바이트 세기는 공통 계층이 건다")
    void 가짜_구현체_상한() throws IOException {
        Repeat repeat = new Repeat();
        int fits = MAX_INFLATED / Repeat.FACTOR;
        Body under = read(new byte[fits - 1], repeat);
        assertThat(under.bytes()).hasSize((fits - 1) * Repeat.FACTOR);
        Body exact = read(new byte[fits], repeat);
        assertThat(exact.bytes()).hasSize(MAX_INFLATED);
        assertThat(exact.wireBytes()).isEqualTo(fits);
        assertThat(exact.decoder()).isSameAs(repeat);
        assertRejected(() -> read(new byte[fits + 1], repeat), HttpStatus.CONTENT_TOO_LARGE, "INFLATED_TOO_LARGE");
    }

    @Test
    @DisplayName("가짜 구현체도 읽는 도중 해제 후 바이트 합을 예산에 알리고, 예산이 거절하면 멈춘다")
    void 가짜_구현체_예산() throws IOException {
        RequestBodyReader wide = new RequestBodyReader(1 << 20, 1 << 20, List.of(new Repeat()));
        Repeat repeat = new Repeat();
        byte[] wire = new byte[3 * RequestBodyReader.CHUNK / Repeat.FACTOR];
        List<Long> seen = new ArrayList<>();
        wide.read(new ByteArrayInputStream(wire), repeat, seen::add);
        assertThat(seen).isSorted().last().isEqualTo((long) wire.length * Repeat.FACTOR);
        assertThat(seen.size()).isGreaterThanOrEqualTo(3);

        assertThatThrownBy(() -> wide.read(new ByteArrayInputStream(wire), repeat, total -> {
            if (total > RequestBodyReader.CHUNK) {
                throw new IngestBusyException("budget");
            }
        })).isInstanceOf(IngestBusyException.class);
    }
}
