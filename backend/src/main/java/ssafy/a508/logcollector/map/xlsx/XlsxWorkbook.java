package ssafy.a508.logcollector.map.xlsx;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;

import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.XMLStreamReader;

/**
 * 표준 라이브러리(zip + StAX)만으로 xlsx의 시트를 "헤더 → 값" 행으로 읽는다(DSH-514). 서식 · 수식 계산은 하지 않는다.
 *
 * <p>행 규칙: 셀({@code <c>})이 하나라도 있는 {@code <row>}만 행으로 세고, 첫 행이 헤더다.
 * 노드 · 링크 번호를 행 순서로 매기므로 이 규칙이 바뀌면 로그와 번호가 어긋난다.
 *
 * <p>외부 파일을 읽으므로 DTD · 외부 엔티티를 끄고, zip 항목 수와 해제 후 크기에 상한을 둔다.
 * XML 처리 한도는 JDK 기본값을 그대로 쓴다(OPS-816 · 결정 0031 D3). JDK 25 기본값은 요소 깊이 100 · 요소당 속성 200 ·
 * {@code &amp;} 같은 기본 엔티티가 파트 하나에서 누적 100,000개 등이고, 넘으면 형식 오류(MAP_INVALID)가 된다.
 */
public final class XlsxWorkbook {

    private static final String MAIN_NS = "http://schemas.openxmlformats.org/spreadsheetml/2006/main";
    private static final String REL_NS = "http://schemas.openxmlformats.org/officeDocument/2006/relationships";
    private static final int MAX_ENTRIES = 2_000;
    /** 엑셀 열 상한(XFD). 헤더 셀 참조가 이보다 크면 형식 오류 — 거대한 헤더 목록을 만들지 않는다. */
    private static final int MAX_COLUMN = 16_383;

    private final Map<String, Sheet> sheets;

    private XlsxWorkbook(Map<String, Sheet> sheets) {
        this.sheets = sheets;
    }

    /**
     * @param wanted          읽을 시트 이름. 없는 시트는 건너뛴다(필수 여부는 변환기가 판단)
     * @param maxEntryBytes   zip 항목 하나의 해제 후 상한
     * @throws XlsxFormatException 파일 내용이 xlsx 형식이 아님(같은 파일이면 다시 읽어도 같다)
     * @throws IOException         파일을 읽는 중 실패(일시적일 수 있음)
     */
    public static XlsxWorkbook read(Path file, Set<String> wanted, long maxEntryBytes)
            throws XlsxFormatException, IOException {
        boolean[] overLimit = {false};
        try (ZipFile zip = new ZipFile(file.toFile())) {
            if (zip.size() > MAX_ENTRIES) {
                throw new XlsxFormatException("too many zip entries");
            }
            Reader reader = new Reader(zip, maxEntryBytes, overLimit);
            List<String> shared = reader.sharedStrings();
            Map<String, String> targets = reader.sheetTargets();
            Map<String, Sheet> out = new LinkedHashMap<>();
            for (Map.Entry<String, String> e : targets.entrySet()) {
                if (wanted.contains(e.getKey())) {
                    out.put(e.getKey(), reader.sheet(e.getKey(), e.getValue(), shared));
                }
            }
            return new XlsxWorkbook(Collections.unmodifiableMap(out));
        } catch (java.util.zip.ZipException e) {
            throw new XlsxFormatException("not a zip (xlsx) file");
        } catch (IOException | XMLStreamException e) {
            // StAX는 읽기 중 IOException을 원인 없이 XMLStreamException으로 바꾸기도 해서 상한 초과는 따로 기록한다
            if (overLimit[0]) {
                throw new XlsxFormatException("workbook part exceeds oht.map.max-entry-bytes");
            }
            if (e instanceof IOException io) {
                throw io;
            }
            throw new XlsxFormatException("malformed workbook XML");
        }
    }

    public boolean has(String sheet) {
        return sheets.containsKey(sheet);
    }

    public Sheet sheet(String name) {
        return sheets.get(name);
    }

    /** 헤더와 데이터 행. 값은 셀에 저장된 문자열 그대로(숫자도 문자열), 빈 셀은 null. */
    public record Sheet(String name, List<String> header, List<Row> rows) {
    }

    /** @param number 엑셀 행 번호(오류 메시지용, 1부터) */
    public record Row(int number, Map<String, String> values) {

        public String get(String column) {
            return values.get(column);
        }
    }

    private static final class Reader {

        private final ZipFile zip;
        private final long maxEntryBytes;
        private final XMLInputFactory xml;
        private final boolean[] overLimit;

        Reader(ZipFile zip, long maxEntryBytes, boolean[] overLimit) {
            this.zip = zip;
            this.maxEntryBytes = maxEntryBytes;
            this.overLimit = overLimit;
            this.xml = XMLInputFactory.newFactory();
            xml.setProperty(XMLInputFactory.SUPPORT_DTD, false);
            xml.setProperty(XMLInputFactory.IS_SUPPORTING_EXTERNAL_ENTITIES, false);
            xml.setProperty(XMLInputFactory.IS_COALESCING, true);
        }

        List<String> sharedStrings() throws IOException, XMLStreamException, XlsxFormatException {
            List<String> out = new ArrayList<>();
            ZipEntry entry = zip.getEntry("xl/sharedStrings.xml");
            if (entry == null) {
                return out;
            }
            try (InputStream in = open(entry)) {
                XMLStreamReader r = xml.createXMLStreamReader(in);
                StringBuilder sb = null;
                while (r.hasNext()) {
                    int ev = r.next();
                    if (ev == XMLStreamConstants.START_ELEMENT && "si".equals(r.getLocalName())) {
                        sb = new StringBuilder();
                    } else if (ev == XMLStreamConstants.START_ELEMENT && "t".equals(r.getLocalName()) && sb != null) {
                        sb.append(r.getElementText());
                    } else if (ev == XMLStreamConstants.END_ELEMENT && "si".equals(r.getLocalName()) && sb != null) {
                        out.add(sb.toString());
                        sb = null;
                    }
                }
                r.close();
            }
            return out;
        }

        /** 시트 이름 → zip 안 경로. 통합 문서에 적힌 순서를 지킨다. */
        Map<String, String> sheetTargets() throws IOException, XMLStreamException, XlsxFormatException {
            Map<String, String> rels = new HashMap<>();
            try (InputStream in = open(required("xl/_rels/workbook.xml.rels"))) {
                XMLStreamReader r = xml.createXMLStreamReader(in);
                while (r.hasNext()) {
                    if (r.next() == XMLStreamConstants.START_ELEMENT && "Relationship".equals(r.getLocalName())) {
                        rels.put(r.getAttributeValue(null, "Id"), r.getAttributeValue(null, "Target"));
                    }
                }
                r.close();
            }
            Map<String, String> out = new LinkedHashMap<>();
            try (InputStream in = open(required("xl/workbook.xml"))) {
                XMLStreamReader r = xml.createXMLStreamReader(in);
                while (r.hasNext()) {
                    if (r.next() == XMLStreamConstants.START_ELEMENT && "sheet".equals(r.getLocalName())) {
                        String target = rels.get(r.getAttributeValue(REL_NS, "id"));
                        if (target == null) {
                            throw new XlsxFormatException("sheet relationship missing");
                        }
                        target = target.startsWith("/") ? target.substring(1) : target;
                        out.put(r.getAttributeValue(null, "name"), target.startsWith("xl/") ? target : "xl/" + target);
                    }
                }
                r.close();
            }
            return out;
        }

        Sheet sheet(String name, String target, List<String> shared)
                throws IOException, XMLStreamException, XlsxFormatException {
            List<TreeMap<Integer, String>> raw = new ArrayList<>();
            List<Integer> numbers = new ArrayList<>();
            try (InputStream in = open(required(target))) {
                XMLStreamReader r = xml.createXMLStreamReader(in);
                TreeMap<Integer, String> row = null;
                int rowNumber = 0;
                while (r.hasNext()) {
                    int ev = r.next();
                    if (ev == XMLStreamConstants.START_ELEMENT) {
                        switch (r.getLocalName()) {
                            case "row" -> {
                                row = new TreeMap<>();
                                String n = r.getAttributeValue(null, "r");
                                rowNumber = n == null ? rowNumber + 1 : parseInt(n);
                            }
                            case "c" -> {
                                if (row == null) {
                                    throw new XlsxFormatException("cell outside a row in sheet " + name);
                                }
                                row.put(column(r.getAttributeValue(null, "r"), row), cell(r, shared, name));
                            }
                            default -> { }
                        }
                    } else if (ev == XMLStreamConstants.END_ELEMENT && "row".equals(r.getLocalName()) && row != null) {
                        if (!row.isEmpty()) {
                            raw.add(row);
                            numbers.add(rowNumber);
                        }
                        row = null;
                    }
                }
                r.close();
            }
            if (raw.isEmpty()) {
                return new Sheet(name, List.of(), List.of());
            }
            TreeMap<Integer, String> head = raw.getFirst();
            List<String> header = new ArrayList<>();
            for (int i = 0; i <= head.lastKey(); i++) {
                header.add(head.get(i));
            }
            List<Row> rows = new ArrayList<>(raw.size() - 1);
            for (int i = 1; i < raw.size(); i++) {
                Map<String, String> values = new HashMap<>();
                for (int c = 0; c < header.size(); c++) {
                    if (header.get(c) != null) {
                        values.put(header.get(c), raw.get(i).get(c));
                    }
                }
                rows.add(new Row(numbers.get(i), values));
            }
            return new Sheet(name, Collections.unmodifiableList(header), Collections.unmodifiableList(rows));
        }

        /** 셀 하나의 값. 커서는 {@code <c>} 시작에 있고, 끝나면 {@code </c>}에 있다. */
        private static String cell(XMLStreamReader r, List<String> shared, String sheet)
                throws XMLStreamException, XlsxFormatException {
            String type = r.getAttributeValue(null, "t");
            String value = null;
            StringBuilder inline = null;
            while (r.hasNext()) {
                int ev = r.next();
                if (ev == XMLStreamConstants.START_ELEMENT) {
                    String local = r.getLocalName();
                    if ("v".equals(local)) {
                        value = r.getElementText();
                    } else if ("is".equals(local)) {
                        inline = new StringBuilder();
                    } else if ("t".equals(local) && inline != null) {
                        inline.append(r.getElementText());
                    }
                } else if (ev == XMLStreamConstants.END_ELEMENT && "c".equals(r.getLocalName())
                        && MAIN_NS.equals(r.getNamespaceURI())) {
                    break;
                }
            }
            if ("inlineStr".equals(type)) {
                return inline == null ? null : inline.toString();
            }
            if ("s".equals(type)) {
                if (value == null) {
                    return null;
                }
                int idx = parseInt(value.trim());
                if (idx < 0 || idx >= shared.size()) {
                    throw new XlsxFormatException("shared string index out of range in sheet " + sheet);
                }
                return shared.get(idx);
            }
            if ("b".equals(type) && value != null) {
                return "1".equals(value.trim()) ? "TRUE" : "FALSE";
            }
            return value;
        }

        /** "AB12" → 27. 참조가 없으면 그 행의 다음 열. */
        private static int column(String ref, TreeMap<Integer, String> row) throws XlsxFormatException {
            if (ref == null) {
                return row.isEmpty() ? 0 : row.lastKey() + 1;
            }
            int n = 0;
            int i = 0;
            while (i < ref.length() && Character.isLetter(ref.charAt(i))) {
                n = n * 26 + (Character.toUpperCase(ref.charAt(i)) - 'A' + 1);
                i++;
                if (n - 1 > MAX_COLUMN) {
                    throw new XlsxFormatException("cell reference beyond column XFD");
                }
            }
            if (i == 0) {
                throw new XlsxFormatException("bad cell reference");
            }
            return n - 1;
        }

        private static int parseInt(String s) throws XlsxFormatException {
            try {
                return Integer.parseInt(s);
            } catch (NumberFormatException e) {
                throw new XlsxFormatException("bad number in workbook structure");
            }
        }

        private ZipEntry required(String name) throws XlsxFormatException {
            ZipEntry entry = zip.getEntry(name);
            if (entry == null) {
                throw new XlsxFormatException("missing workbook part " + name);
            }
            return entry;
        }

        private InputStream open(ZipEntry entry) throws IOException {
            return new LimitedInputStream(zip.getInputStream(entry), maxEntryBytes, overLimit);
        }
    }

    /** 해제 후 크기 상한. zip 헤더의 크기 값은 믿지 않고 실제로 읽은 바이트를 센다. */
    private static final class LimitedInputStream extends java.io.FilterInputStream {

        private final long limit;
        private final boolean[] overLimit;
        private long count;

        LimitedInputStream(InputStream in, long limit, boolean[] overLimit) {
            super(in);
            this.limit = limit;
            this.overLimit = overLimit;
        }

        @Override
        public int read() throws IOException {
            int b = super.read();
            if (b >= 0) {
                add(1);
            }
            return b;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            int n = super.read(b, off, len);
            if (n > 0) {
                add(n);
            }
            return n;
        }

        private void add(long n) throws IOException {
            count += n;
            if (count > limit) {
                overLimit[0] = true;
                throw new IOException("workbook part exceeds size limit");
            }
        }
    }
}
