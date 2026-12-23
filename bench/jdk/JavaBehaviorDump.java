import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.SplittableRandom;
import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLStreamReader;

/**
 * OPS-816 · JDK 버전을 바꿀 때 결과가 달라질 수 있는 JDK 기본 동작을 같은 입력으로 덤프한다.
 * Rust 경로(DSH-517 rust/map · rust/replay)가 "JDK 21과 같게" 맞춘 동작과 레일 맵 xlsx 파서(StAX)가 기대는 동작이다.
 *
 *   java bench/jdk/JavaBehaviorDump.java > out.txt     # 두 JDK에서 각각 실행하고 diff 한다
 *
 * 입력은 고정 seed 난수와 직접 만든 문자열뿐이다(대외비 데이터 없음). 줄 형식: "<항목> <건수> <sha256>" + 사람이 볼 요약 줄.
 */
public class JavaBehaviorDump {

    static final int N = 1_000_000;

    public static void main(String[] args) throws Exception {
        System.out.println("# java.version " + System.getProperty("java.version")
                + " · Unicode는 버전마다 다를 수 있어 아래 줄로만 비교한다");
        digits();
        whitespace();
        doubleToString();
        hypot();
        parseDouble();
        staxReads();
        staxLimits();
    }

    /** rust/replay/src/java.rs DIGIT_ZEROS · Long.parseLong: Character.digit(char, 10 · 16), BMP 전부. */
    static void digits() throws Exception {
        Hash h10 = new Hash("digit10"), h16 = new Hash("digit16");
        List<String> zeros = new ArrayList<>();
        for (int c = 0; c <= 0xFFFF; c++) {
            int d10 = Character.digit((char) c, 10), d16 = Character.digit((char) c, 16);
            if (d10 >= 0) {
                h10.add(c + ":" + d10);
                if (d10 == 0) {
                    zeros.add(Integer.toHexString(c));
                }
            }
            if (d16 >= 0) {
                h16.add(c + ":" + d16);
            }
        }
        h10.print();
        h16.print();
        System.out.println("digit10.zeros " + zeros.size() + " " + String.join(",", zeros));
    }

    /** rust/map/src/java.rs: Character.isWhitespace(int), 모든 code point. */
    static void whitespace() throws Exception {
        Hash h = new Hash("isWhitespace");
        List<String> list = new ArrayList<>();
        for (int cp = 0; cp <= Character.MAX_CODE_POINT; cp++) {
            if (Character.isWhitespace(cp)) {
                h.add(Integer.toString(cp));
                list.add(Integer.toHexString(cp));
            }
        }
        h.print();
        System.out.println("isWhitespace.list " + String.join(",", list));
    }

    /** rust/map/src/java.rs double_to_string: 특수값 + 임의 비트 + 소수 자릿수가 짧은 값. */
    static void doubleToString() throws Exception {
        Hash h = new Hash("Double.toString");
        long[] special = {0x0L, 0x8000000000000000L, 0x1L, 0x2L, 0x3L, 0x000FFFFFFFFFFFFFL, 0x0010000000000000L,
                0x7FEFFFFFFFFFFFFFL, 0x7FF0000000000000L, 0xFFF0000000000000L, 0x7FF8000000000000L};
        for (long b : special) {
            h.add(Long.toHexString(b) + " " + Double.toString(Double.longBitsToDouble(b)));
        }
        SplittableRandom r = new SplittableRandom(816);
        for (int i = 0; i < N; i++) {
            long b = r.nextLong();
            h.add(Long.toHexString(b) + " " + Double.toString(Double.longBitsToDouble(b)));
        }
        for (int i = 0; i < N; i++) {
            double v = r.nextInt(-1_000_000_000, 1_000_000_000) / Math.pow(10, r.nextInt(0, 12));
            h.add(Long.toHexString(Double.doubleToRawLongBits(v)) + " " + Double.toString(v));
        }
        h.print();
    }

    /** rust/map/src/java.rs hypot = StrictMath.hypot(FdLibm). 레일 길이 계산에 쓴다. */
    static void hypot() throws Exception {
        Hash h = new Hash("Math.hypot");
        SplittableRandom r = new SplittableRandom(8162);
        for (int i = 0; i < N; i++) {
            double x = Double.longBitsToDouble(r.nextLong()), y = Double.longBitsToDouble(r.nextLong());
            h.add(Long.toHexString(Double.doubleToRawLongBits(Math.hypot(x, y))));
        }
        for (int i = 0; i < N; i++) {
            double x = r.nextDouble(-1e6, 1e6), y = r.nextDouble(-1e6, 1e6);
            h.add(Long.toHexString(Double.doubleToRawLongBits(Math.hypot(x, y))));
        }
        h.print();
    }

    /** rust/map/src/java.rs parse_double: Rust 시험의 경계 문자열 + 무작위 문자열(정상 · 16진 · 접미사 · 깨진 것). */
    static void parseDouble() throws Exception {
        Hash h = new Hash("Double.parseDouble");
        String[] fixed = {"1.5d", "0x1p3", "0x.8p1", "0x1.fffffffffffff8p1023", "0x1.0000000000000801p0", "0x1p-1075",
                "0x1.1p-1075", "0x3p-1076", "1e400", "+.5e-1f", "1e", "0x1", "0x1.p1", "0X.P1", "infinity", "1.0e+10D",
                "2.4703282292062328e-324", "2.4703282292062327e-324", "1ee1", "0x1.fffffffffffff7ffp1023", " 1.0 ",
                "\t-0\n", "NaN", "-Infinity", "１.０", "1_0", ".", "e1", "0x", "1.0e-2147483649", "1e2147483648"};
        for (String s : fixed) {
            h.add(s + " " + parse(s));
        }
        SplittableRandom r = new SplittableRandom(8163);
        String alphabet = "0123456789.eE+-xXpPdDfF ";
        for (int i = 0; i < N; i++) {
            String s;
            switch (r.nextInt(4)) {
                case 0 -> s = Double.toString(Double.longBitsToDouble(r.nextLong()));
                case 1 -> s = Double.toHexString(Double.longBitsToDouble(r.nextLong()));
                case 2 -> s = r.nextInt(-99999, 99999) + "." + r.nextInt(0, 999999) + "e" + r.nextInt(-330, 330)
                        + (r.nextBoolean() ? "" : "d");
                default -> {
                    StringBuilder sb = new StringBuilder();
                    for (int k = r.nextInt(1, 12); k > 0; k--) {
                        sb.append(alphabet.charAt(r.nextInt(alphabet.length())));
                    }
                    s = sb.toString();
                }
            }
            h.add(s + " " + parse(s));
        }
        h.print();
    }

    static String parse(String s) {
        try {
            return Long.toHexString(Double.doubleToRawLongBits(Double.parseDouble(s)));
        } catch (NumberFormatException e) {
            return "NFE";
        }
    }

    /**
     * rust/map/src/xlsx.rs java_visible: StAX 파서가 InputStream에서 읽는 순서(요청 길이 → 받은 길이).
     * XlsxWorkbook과 같은 factory 설정. XML 선언이 있는 문서와 없는 문서.
     */
    static void staxReads() throws Exception {
        StringBuilder body = new StringBuilder("<sst xmlns=\"urn:x\">");
        for (int i = 0; i < 20_000; i++) {
            body.append("<si><t>s").append(i).append("</t></si>");
        }
        body.append("</sst>");
        String[] docs = {"<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?>\r\n" + body, body.toString()};
        String[] names = {"stax.reads.decl", "stax.reads.nodecl"};
        for (int d = 0; d < docs.length; d++) {
            byte[] bytes = docs[d].getBytes(StandardCharsets.UTF_8);
            List<String> reads = new ArrayList<>();
            InputStream in = new ByteArrayInputStream(bytes) {
                @Override
                public synchronized int read() {
                    int v = super.read();
                    reads.add("1>" + (v < 0 ? -1 : 1));
                    return v;
                }

                @Override
                public synchronized int read(byte[] b, int off, int len) {
                    int n = super.read(b, off, len);
                    reads.add(len + ">" + n);
                    return n;
                }
            };
            XMLStreamReader r = factory().createXMLStreamReader(in);
            int events = 0;
            while (r.hasNext()) {
                r.next();
                events++;
            }
            r.close();
            Hash h = new Hash(names[d]);
            reads.forEach(h::add);
            h.add("events " + events);
            h.print();
            System.out.println(names[d] + ".first " + String.join(" ", reads.subList(0, Math.min(40, reads.size()))));
        }
    }

    /** JDK 24에서 기본값이 바뀐 XML 처리 한도(요소 깊이 · 엔티티 크기 등)에 xlsx 같은 입력이 걸리는지. */
    static void staxLimits() throws Exception {
        for (int depth : new int[]{50, 99, 100, 101, 150, 1000, 5000}) {
            System.out.println("stax.depth." + depth + " " + parseAll("<a>".repeat(depth) + "x" + "</a>".repeat(depth)));
        }
        for (int n : new int[]{1_000, 100_000, 1_000_000}) {
            System.out.println("stax.amp." + n + " " + parseAll("<t>" + "&amp;".repeat(n) + "</t>"));
            System.out.println("stax.charref." + n + " " + parseAll("<t>" + "&#x41;".repeat(n) + "</t>"));
        }
        System.out.println("stax.text.8MiB " + parseAll("<t>" + "a".repeat(8 << 20) + "</t>"));
        StringBuilder attrs = new StringBuilder("<c");
        for (int i = 0; i < 12_000; i++) {
            attrs.append(" a").append(i).append("=\"1\"");
        }
        System.out.println("stax.attrs.12000 " + parseAll(attrs + "/>"));
        System.out.println("stax.name.2000 " + parseAll("<" + "n".repeat(2000) + "/>"));
        System.out.println("stax.dtd " + parseAll("<!DOCTYPE t [<!ENTITY e \"v\">]><t>x</t>"));
    }

    static String parseAll(String doc) {
        try {
            XMLStreamReader r = factory().createXMLStreamReader(
                    new ByteArrayInputStream(doc.getBytes(StandardCharsets.UTF_8)));
            long text = 0;
            while (r.hasNext()) {
                if (r.next() == XMLStreamReader.CHARACTERS) {
                    text += r.getTextLength();
                }
            }
            r.close();
            return "ok text=" + text;
        } catch (Exception e) {
            String m = String.valueOf(e.getMessage()).replaceAll("\\s+", " ");
            return "error " + e.getClass().getSimpleName() + ": " + m.substring(0, Math.min(160, m.length()));
        }
    }

    static XMLInputFactory factory() {
        XMLInputFactory xml = XMLInputFactory.newFactory();
        xml.setProperty(XMLInputFactory.SUPPORT_DTD, false);
        xml.setProperty(XMLInputFactory.IS_SUPPORTING_EXTERNAL_ENTITIES, false);
        xml.setProperty(XMLInputFactory.IS_COALESCING, true);
        return xml;
    }

    static final class Hash {
        final String name;
        final MessageDigest md;
        long n;

        Hash(String name) throws Exception {
            this.name = name;
            this.md = MessageDigest.getInstance("SHA-256");
        }

        void add(String line) {
            md.update(line.getBytes(StandardCharsets.UTF_8));
            md.update((byte) '\n');
            n++;
        }

        void print() {
            System.out.println(name + " " + n + " " + HexFormat.of().formatHex(md.digest()));
        }
    }
}
