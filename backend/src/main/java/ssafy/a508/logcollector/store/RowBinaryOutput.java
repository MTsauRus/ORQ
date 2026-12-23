package ssafy.a508.logcollector.store;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.OutputStream;
import java.time.Instant;
import java.util.function.BooleanSupplier;

/**
 * RowBinary primitives for the explicit non-nullable INSERT columns in 002-native-search.sql.
 * One 8 KiB buffer per request; no batch/row/String-sized byte array. The SDK owns the stream.
 */
final class RowBinaryOutput {
    private final OutputStream output;
    private final BooleanSupplier cancelled;
    private final byte[] buffer = new byte[8192];
    private int position;
    private boolean failed;

    RowBinaryOutput(OutputStream output, BooleanSupplier cancelled) {
        this.output = output;
        this.cancelled = cancelled;
    }

    void uint8(int value) throws IOException {
        if (value < 0 || value > 255) {
            throw new IOException("RowBinary UInt8 out of range");
        }
        octet(value);
    }

    void offset(long value) throws IOException {
        if (value < 0) {
            throw new IOException("RowBinary offset must not be negative");
        }
        int64(value);
    }

    void dateTime64(Instant value, int scale) throws IOException {
        if (value == null || (scale != 3 && scale != 6)) {
            throw new IOException("RowBinary timestamp or scale is invalid");
        }
        try {
            long factor = scale == 6 ? 1_000_000L : 1_000L;
            // Floor fractional precision, including dates before the epoch, just like the text format.
            int64(Math.addExact(Math.multiplyExact(value.getEpochSecond(), factor),
                    value.getNano() / (1_000_000_000L / factor)));
        } catch (ArithmeticException e) {
            throw new IOException("RowBinary timestamp out of range");
        }
    }

    private void int64(long value) throws IOException {
        for (int i = 0; i < 8; i++) {
            octet((int) value);
            value >>>= 8;
        }
    }

    void string(String value) throws IOException {
        check();
        // All explicit String/LowCardinality(String) columns are non-nullable. This matches
        // the existing JSONEachRow input_format_null_as_default=1 behavior for optional fields.
        if (value == null) {
            octet(0);
            return;
        }
        long bytes = 0;
        for (int i = 0; i < value.length(); i++) {
            if ((i & 8191) == 0) check();
            char c = value.charAt(i);
            if (c < 0x80) bytes++;
            else if (c < 0x800) bytes += 2;
            else if (Character.isHighSurrogate(c)) {
                if (++i == value.length() || !Character.isLowSurrogate(value.charAt(i))) {
                    throw new IOException("RowBinary String contains invalid UTF-16");
                }
                bytes += 4;
            } else if (Character.isLowSurrogate(c)) {
                throw new IOException("RowBinary String contains invalid UTF-16");
            } else bytes += 3;
        }
        while (bytes >= 0x80) {
            octet((int) bytes | 0x80);
            bytes >>>= 7;
        }
        octet((int) bytes);
        for (int i = 0; i < value.length(); i++) {
            int c = value.charAt(i);
            if (c < 0x80) {
                octet(c);
            } else if (c < 0x800) {
                octet(0xc0 | (c >> 6));
                octet(0x80 | (c & 0x3f));
            } else if (Character.isHighSurrogate((char) c)) {
                c = Character.toCodePoint((char) c, value.charAt(++i));
                octet(0xf0 | (c >> 18));
                octet(0x80 | ((c >> 12) & 0x3f));
                octet(0x80 | ((c >> 6) & 0x3f));
                octet(0x80 | (c & 0x3f));
            } else {
                octet(0xe0 | (c >> 12));
                octet(0x80 | ((c >> 6) & 0x3f));
                octet(0x80 | (c & 0x3f));
            }
        }
    }

    private void octet(int value) throws IOException {
        if (position == buffer.length) finish();
        buffer[position++] = (byte) value;
    }

    /** Drain our buffer only; never flush or close the SDK transport, including on failure. */
    void finish() throws IOException {
        check();
        if (position == 0) return;
        try {
            output.write(buffer, 0, position);
            position = 0;
        } catch (IOException | RuntimeException e) {
            failed = true;
            throw e;
        }
    }

    private void check() throws IOException {
        if (failed) throw new IOException("RowBinary output already failed");
        if (cancelled.getAsBoolean() || Thread.currentThread().isInterrupted()) {
            throw new InterruptedIOException("insert output cancelled");
        }
    }
}
