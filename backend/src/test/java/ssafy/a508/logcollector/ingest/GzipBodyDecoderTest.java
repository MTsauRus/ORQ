package ssafy.a508.logcollector.ingest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;

/** SRV-211 gzip 구현체 단독: 해제 · 여러 멤버 · 손상 → 400. 상한은 RequestBodyReaderTest에서 본다. 입력은 합성. */
class GzipBodyDecoderTest {

    private static final String SECRET = "합성-본문-표지";

    private final GzipBodyDecoder decoder = new GzipBodyDecoder();

    private static byte[] plain(int lines) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < lines; i++) {
            sb.append("{\"device_id\":\"TEST-0001\",\"offset\":").append(i).append(",\"raw\":\"").append(SECRET)
                    .append("\"}\n");
        }
        return sb.toString().getBytes(StandardCharsets.UTF_8);
    }

    private byte[] decode(byte[] wire) throws IOException {
        try (InputStream in = decoder.decode(new ByteArrayInputStream(wire))) {
            return in.readAllBytes();
        }
    }

    private void assertMalformed(byte[] wire) {
        assertThatThrownBy(() -> decode(wire)).isInstanceOfSatisfying(IngestRejectedException.class, e -> {
            assertThat(e.status()).isEqualTo(HttpStatus.BAD_REQUEST);
            assertThat(e.code()).isEqualTo("MALFORMED_ENCODING");
            assertThat(e.getMessage()).doesNotContain(SECRET).doesNotContain("device_id");
        });
    }

    @Test
    @DisplayName("gzip · x-gzip을 받고, 메트릭 태그는 gzip, 해석하는 구현체다")
    void 계약() {
        assertThat(decoder.headerValues()).containsExactly("gzip", "x-gzip");
        assertThat(decoder.tag()).isEqualTo("gzip");
        assertThat(decoder.transforms()).isTrue();
    }

    @Test
    @DisplayName("풀어서 원래 바이트를 그대로 돌려준다(한글 포함)")
    void 정상() throws IOException {
        byte[] plain = plain(50);
        assertThat(decode(RequestBodyReaderTest.gzip(plain))).isEqualTo(plain);
    }

    @Test
    @DisplayName("이어 붙인 여러 멤버도 끝까지 푼다")
    void 여러_멤버() throws IOException {
        byte[] a = plain(3);
        byte[] b = plain(1);
        ByteArrayOutputStream wire = new ByteArrayOutputStream();
        wire.write(RequestBodyReaderTest.gzip(a));
        wire.write(RequestBodyReaderTest.gzip(b));
        ByteArrayOutputStream expected = new ByteArrayOutputStream();
        expected.write(a);
        expected.write(b);
        assertThat(decode(wire.toByteArray())).isEqualTo(expected.toByteArray());
    }

    @Test
    @DisplayName("gzip이 아닌 본문과 빈 본문은 머리말에서 400")
    void gzip_아님() {
        assertMalformed(plain(2));
        assertMalformed(new byte[0]);
    }

    @Test
    @DisplayName("본문 중간에 끊기거나 CRC가 틀리면 읽는 도중 400")
    void 손상() throws IOException {
        byte[] wire = RequestBodyReaderTest.gzip(plain(30));
        assertMalformed(Arrays.copyOf(wire, wire.length / 2));
        assertMalformed(Arrays.copyOf(wire, wire.length - 4));

        byte[] badCrc = wire.clone();
        badCrc[badCrc.length - 8] ^= 0x5A;
        assertMalformed(badCrc);
    }

    @Test
    @DisplayName("gzip 형식 오류가 아닌 IOException(연결 끊김 등)은 400으로 바꾸지 않는다")
    void 다른_IO_오류() throws IOException {
        byte[] wire = RequestBodyReaderTest.gzip(plain(30));
        InputStream broken = new InputStream() {
            private int pos;

            @Override
            public int read() throws IOException {
                if (pos == 20) {
                    throw new IOException("connection reset");
                }
                return wire[pos++] & 0xFF;
            }
        };
        assertThatThrownBy(() -> decoder.decode(broken).readAllBytes())
                .isExactlyInstanceOf(IOException.class)
                .hasMessage("connection reset");
    }
}
