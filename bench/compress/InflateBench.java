import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

/**
 * BUF-301 수신 서버 gzip 해제 비용 단독 측정. 통합 실행(수신 + 저장 워커)의 프로세스 CPU에서는 해제 몫을 떼어 낼 수 없어서,
 * 캡처한 실제 요청 본문(capture_sink.py)을 gzip한 뒤 SRV-201 {@code RequestBodyReader}와 같은 방식
 * (64 KiB씩 읽어 배열을 두 배씩 늘림)으로 반복해서 푼다. 같은 방식으로 비압축 본문을 읽는 비용도 재서 차이를 본다.
 *
 * <pre>
 *   java bench/compress/InflateBench.java data/scratch/BUF-301/capture/s0-capture/bodies 30
 * </pre>
 *
 * 입력 본문은 data/scratch 아래에만 있다. 출력은 크기 · 시간 숫자뿐인 JSON 한 줄이다.
 */
public class InflateBench {

    static final int CHUNK = 64 * 1024;

    public static void main(String[] args) throws IOException {
        Path dir = Path.of(args[0]);
        int rounds = args.length > 1 ? Integer.parseInt(args[1]) : 30;
        List<byte[]> plain = new ArrayList<>();
        try (Stream<Path> files = Files.list(dir)) {
            for (Path p : files.filter(p -> p.getFileName().toString().endsWith(".ndjson")).sorted().toList()) {
                plain.add(Files.readAllBytes(p));
            }
        }
        List<byte[]> gz = plain.stream().map(InflateBench::gzip).toList();
        long plainBytes = plain.stream().mapToLong(b -> b.length).sum();
        long gzBytes = gz.stream().mapToLong(b -> b.length).sum();

        ThreadMXBean mx = ManagementFactory.getThreadMXBean();
        // JIT 예열
        for (int i = 0; i < 10; i++) {
            readAll(gz, true);
            readAll(plain, false);
            gz.forEach(InflateBench::gzip);
        }
        long[] inflate = measure(mx, rounds, () -> readAll(gz, true));
        long[] identity = measure(mx, rounds, () -> readAll(plain, false));
        long[] deflate = measure(mx, Math.max(1, rounds / 3), () -> plain.forEach(InflateBench::gzip));
        int deflateRounds = Math.max(1, rounds / 3);

        long n = (long) plain.size() * rounds;
        System.out.printf(
                "{\"requests\":%d,\"rounds\":%d,\"java\":\"%s\",\"inflated_bytes\":%d,\"gzip_bytes\":%d,\"ratio\":%.3f,"
                        + "\"inflate_cpu_us_per_request\":%.2f,\"identity_read_cpu_us_per_request\":%.2f,"
                        + "\"inflate_extra_cpu_us_per_request\":%.2f,\"inflate_mb_per_cpu_s\":%.1f,"
                        + "\"java_gzip6_cpu_us_per_request\":%.2f}%n",
                plain.size(), rounds, System.getProperty("java.version"), plainBytes, gzBytes,
                (double) plainBytes / gzBytes,
                inflate[0] / 1e3 / n, identity[0] / 1e3 / n, (inflate[0] - identity[0]) / 1e3 / n,
                plainBytes * (double) rounds / (1 << 20) / (inflate[0] / 1e9),
                deflate[0] / 1e3 / ((long) plain.size() * deflateRounds));
    }

    /** {CPU ns, 벽시계 ns} */
    static long[] measure(ThreadMXBean mx, int rounds, Runnable r) {
        long cpu = mx.getCurrentThreadCpuTime();
        long wall = System.nanoTime();
        for (int i = 0; i < rounds; i++) {
            r.run();
        }
        return new long[] {mx.getCurrentThreadCpuTime() - cpu, System.nanoTime() - wall};
    }

    static long sink;

    static void readAll(List<byte[]> bodies, boolean gzip) {
        for (byte[] b : bodies) {
            try (InputStream in = gzip ? new GZIPInputStream(new ByteArrayInputStream(b), CHUNK)
                    : new ByteArrayInputStream(b)) {
                sink += drain(in, Integer.MAX_VALUE - 8).length;
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    /** SRV-201 RequestBodyReader.drain과 같은 읽기 방식(상한 검사 · 예약 알림 제외). */
    static byte[] drain(InputStream in, int max) throws IOException {
        byte[] buf = new byte[Math.min(CHUNK, max)];
        int total = 0;
        while (true) {
            if (total == buf.length) {
                buf = Arrays.copyOf(buf, (int) Math.min((long) buf.length * 2, max));
            }
            int n = in.read(buf, total, Math.min(CHUNK, buf.length - total));
            if (n < 0) {
                break;
            }
            total += n;
        }
        return total == buf.length ? buf : Arrays.copyOf(buf, total);
    }

    static byte[] gzip(byte[] b) {
        ByteArrayOutputStream out = new ByteArrayOutputStream(b.length / 4 + 64);
        try (GZIPOutputStream g = new GZIPOutputStream(out)) {
            g.write(b);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return out.toByteArray();
    }
}
