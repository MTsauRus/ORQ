package ssafy.a508.logcollector.ingest;

import java.io.EOFException;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.zip.GZIPInputStream;
import java.util.zip.ZipException;

import org.springframework.http.HttpStatus;

/**
 * gzip 본문(SRV-211, SRV-201에서 분리). 여러 멤버를 이어 붙인 본문도 끝까지 푼다.
 *
 * <p>머리말이 gzip이 아님 · 중간에 끊김 · CRC/길이 불일치는 머리말을 읽는 순간이든 본문을 읽는 도중이든
 * 400 {@code MALFORMED_ENCODING}으로 바꾼다. 원래 예외 메시지는 쓰지 않는다.
 */
public final class GzipBodyDecoder implements RequestBodyDecoder {

    private static final int BUFFER = 64 * 1024;

    @Override
    public List<String> headerValues() {
        return List.of("gzip", "x-gzip");
    }

    @Override
    public String tag() {
        return "gzip";
    }

    @Override
    public boolean transforms() {
        return true;
    }

    @Override
    public InputStream decode(InputStream wire) throws IOException {
        try {
            return new Malformed(new GZIPInputStream(wire, BUFFER));
        } catch (ZipException | EOFException e) {
            throw malformed();
        }
    }

    private static IngestRejectedException malformed() {
        return new IngestRejectedException(HttpStatus.BAD_REQUEST, "MALFORMED_ENCODING",
                "body is not a valid gzip stream");
    }

    /** 읽는 도중 나는 gzip 형식 오류를 400으로 바꾼다. 연결 끊김 같은 다른 IOException은 그대로 둔다. */
    private static final class Malformed extends FilterInputStream {

        Malformed(InputStream in) {
            super(in);
        }

        @Override
        public int read() throws IOException {
            try {
                return super.read();
            } catch (ZipException | EOFException e) {
                throw malformed();
            }
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            try {
                return super.read(b, off, len);
            } catch (ZipException | EOFException e) {
                throw malformed();
            }
        }

        @Override
        public long skip(long n) throws IOException {
            try {
                return super.skip(n);
            } catch (ZipException | EOFException e) {
                throw malformed();
            }
        }
    }
}
