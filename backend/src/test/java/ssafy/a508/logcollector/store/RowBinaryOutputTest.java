package ssafy.a508.logcollector.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

class RowBinaryOutputTest {
    @Test
    void fixedWidthsAndTimestampPrecisionUseLittleEndian() throws Exception {
        var bytes = new ByteArrayOutputStream();
        var out = new RowBinaryOutput(bytes, () -> false);
        out.uint8(255);
        out.offset(0x0102030405060708L);
        out.dateTime64(Instant.parse("1970-01-01T00:00:00.123456789Z"), 6);
        out.dateTime64(Instant.parse("1969-12-31T23:59:59.999999999Z"), 3);
        out.finish();
        assertThat(java.util.HexFormat.of().formatHex(bytes.toByteArray()))
                .isEqualTo("ff080706050403020140e2010000000000ffffffffffffffff");
    }

    @Test
    void utf8ByteLengthHandlesMultiBytePrefixAndBufferBoundaries() throws Exception {
        String text = "a\u0000\n한글😀\"\\".repeat(3000);
        var bytes = new ByteArrayOutputStream();
        AtomicInteger largest = new AtomicInteger();
        var sink = new OutputStream() {
            @Override public void write(int b) { throw new AssertionError("unbuffered transport write"); }
            @Override public void write(byte[] b, int off, int len) {
                largest.accumulateAndGet(len, Math::max);
                bytes.write(b, off, len);
            }
            @Override public void flush() { throw new AssertionError("SDK owns flush"); }
            @Override public void close() { throw new AssertionError("SDK owns close"); }
        };
        var out = new RowBinaryOutput(sink, () -> false);
        out.string(text);
        assertThat(bytes.size()).isGreaterThan(8192);
        out.string(null);
        out.string("");
        out.finish();
        var input = new ByteArrayInputStream(bytes.toByteArray());
        long length = 0;
        for (int shift = 0; ; shift += 7) {
            int b = input.read();
            length |= (long) (b & 127) << shift;
            if ((b & 128) == 0) break;
        }
        byte[] expected = text.getBytes(StandardCharsets.UTF_8);
        assertThat(length).isEqualTo(expected.length);
        assertThat(input.readNBytes((int) length)).isEqualTo(expected);
        assertThat(input.readAllBytes()).containsExactly(0, 0);
        assertThat(largest.get()).isEqualTo(8192);
    }

    @Test
    void cancellationDuringLargeStringStopsWithoutFlushingAgain() {
        AtomicBoolean cancelled = new AtomicBoolean();
        AtomicInteger writes = new AtomicInteger();
        var out = new RowBinaryOutput(new OutputStream() {
            @Override public void write(int b) { throw new AssertionError(); }
            @Override public void write(byte[] b, int off, int len) {
                writes.incrementAndGet();
                cancelled.set(true);
            }
        }, cancelled::get);
        assertThatThrownBy(() -> out.string("가😀".repeat(20_000)))
                .isInstanceOf(InterruptedIOException.class);
        assertThatThrownBy(out::finish).isInstanceOf(InterruptedIOException.class);
        assertThat(writes.get()).isEqualTo(1);
    }

    @Test
    void failedOutputIsNeverRetriedByFinish() {
        AtomicInteger writes = new AtomicInteger();
        var out = new RowBinaryOutput(new OutputStream() {
            @Override public void write(int b) { throw new AssertionError(); }
            @Override public void write(byte[] b, int off, int len) throws IOException {
                writes.incrementAndGet();
                throw new IOException("synthetic");
            }
        }, () -> false);
        assertThatThrownBy(() -> out.string("a".repeat(20_000))).isInstanceOf(IOException.class);
        assertThatThrownBy(out::finish).isInstanceOf(IOException.class);
        assertThat(writes.get()).isEqualTo(1);
    }

    @Test
    void invalidValuesAreRejectedWithoutSilentWrappingOrUnicodeReplacement() {
        var out = new RowBinaryOutput(new ByteArrayOutputStream(), () -> false);
        assertThatThrownBy(() -> out.uint8(256)).isInstanceOf(IOException.class);
        assertThatThrownBy(() -> out.offset(-1)).isInstanceOf(IOException.class);
        assertThatThrownBy(() -> out.string("\ud800")).isInstanceOf(IOException.class);
        assertThatThrownBy(() -> out.string("\udc00")).isInstanceOf(IOException.class);
        assertThatThrownBy(() -> out.dateTime64(Instant.MAX, 6)).isInstanceOf(IOException.class);
    }
}
