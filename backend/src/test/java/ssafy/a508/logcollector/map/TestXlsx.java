package ssafy.a508.logcollector.map;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

/**
 * 테스트용 xlsx를 직접 만든다. 값은 모두 지어낸 것이다(대외비 맵을 테스트에 쓰지 않는다).
 * 문자열은 sharedStrings(기본) 또는 inlineStr로, 숫자는 {@code <v>}로 쓴다. {@link #BLANK}는 값 없는 셀이다.
 */
final class TestXlsx {

    /** 서식만 있고 값이 없는 셀. */
    static final Object BLANK = new Object();

    private final Map<String, List<List<Object>>> sheets = new LinkedHashMap<>();
    private boolean inline;

    TestXlsx sheet(String name, List<List<Object>> rows) {
        sheets.put(name, rows);
        return this;
    }

    TestXlsx inlineStrings() {
        inline = true;
        return this;
    }

    Path write(Path file) throws IOException {
        List<String> shared = new ArrayList<>();
        try (OutputStream os = Files.newOutputStream(file); ZipOutputStream zip = new ZipOutputStream(os)) {
            StringBuilder wb = new StringBuilder(
                    "<workbook xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\" "
                            + "xmlns:r=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships\"><sheets>");
            StringBuilder rels = new StringBuilder(
                    "<Relationships xmlns=\"http://schemas.openxmlformats.org/package/2006/relationships\">");
            int i = 1;
            for (Map.Entry<String, List<List<Object>>> e : sheets.entrySet()) {
                wb.append("<sheet name=\"").append(e.getKey()).append("\" sheetId=\"").append(i)
                        .append("\" r:id=\"rId").append(i).append("\"/>");
                rels.append("<Relationship Id=\"rId").append(i).append("\" Target=\"worksheets/sheet").append(i)
                        .append(".xml\" Type=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet\"/>");
                put(zip, "xl/worksheets/sheet" + i + ".xml", sheetXml(e.getValue(), shared));
                i++;
            }
            put(zip, "xl/workbook.xml", wb.append("</sheets></workbook>").toString());
            put(zip, "xl/_rels/workbook.xml.rels", rels.append("</Relationships>").toString());
            if (!shared.isEmpty()) {
                StringBuilder sst = new StringBuilder(
                        "<sst xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\">");
                shared.forEach(s -> sst.append("<si><t>").append(escape(s)).append("</t></si>"));
                put(zip, "xl/sharedStrings.xml", sst.append("</sst>").toString());
            }
        }
        return file;
    }

    private String sheetXml(List<List<Object>> rows, List<String> shared) {
        StringBuilder sb = new StringBuilder(
                "<worksheet xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\"><sheetData>");
        for (int r = 0; r < rows.size(); r++) {
            sb.append("<row r=\"").append(r + 1).append("\">");
            List<Object> row = rows.get(r);
            for (int c = 0; c < row.size(); c++) {
                Object v = row.get(c);
                String ref = col(c) + (r + 1);
                if (v == null) {
                    continue;
                }
                if (v == BLANK) {
                    sb.append("<c r=\"").append(ref).append("\" s=\"1\"/>");
                } else if (v instanceof Number n) {
                    sb.append("<c r=\"").append(ref).append("\"><v>").append(n).append("</v></c>");
                } else if (inline) {
                    sb.append("<c r=\"").append(ref).append("\" t=\"inlineStr\"><is><t>").append(escape(v.toString()))
                            .append("</t></is></c>");
                } else {
                    int idx = shared.indexOf(v.toString());
                    if (idx < 0) {
                        shared.add(v.toString());
                        idx = shared.size() - 1;
                    }
                    sb.append("<c r=\"").append(ref).append("\" t=\"s\"><v>").append(idx).append("</v></c>");
                }
            }
            sb.append("</row>");
        }
        return sb.append("</sheetData></worksheet>").toString();
    }

    static String col(int c) {
        StringBuilder sb = new StringBuilder();
        for (int n = c + 1; n > 0; n = (n - 1) / 26) {
            sb.insert(0, (char) ('A' + (n - 1) % 26));
        }
        return sb.toString();
    }

    static void put(ZipOutputStream zip, String name, String body) throws IOException {
        zip.putNextEntry(new ZipEntry(name));
        zip.write(body.getBytes(StandardCharsets.UTF_8));
        zip.closeEntry();
    }

    private static String escape(String s) {
        return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;");
    }

    static List<Object> row(Object... values) {
        return new ArrayList<>(java.util.Arrays.asList(values));
    }

    /**
     * 지어낸 작은 맵: 3 m × 4 m 사각형 순환 + 대각선 지름길.
     * <pre>
     *   D(0,4000) ←── C(3000,4000)
     *     │   ↖ (AC 곡선)  ↑ (BC 곡선)
     *     ↓                │
     *   A(0,0)  ──→  B(3000,0)
     * </pre>
     */
    static TestXlsx sample() {
        return new TestXlsx()
                .sheet("Address", List.of(
                        row("NAME", "FAB_NAME", "POSITION_X", "POSITION_Y", "ZCU_NAME", "ZCU_TYPE"),
                        row("n_A", "TFAB", 0, 0, "Z1", "STOP"),
                        row("n_B", "TFAB", 3000, 0, "Z1", "RESET"),
                        row("n_C", "TFAB", 3000.0, 4000.0, ",", "NONE"),
                        row("n_D", "TFAB", 0, 4000, "Z2", "STOP")))
                .sheet("ZCU", List.of(row("NAME", "FAB_NAME"), row("Z1", "TFAB"), row("Z2", "TFAB"),
                        row("Z3", "TFAB")))
                .sheet("Rail", List.of(
                        row("NAME", "FAB_NAME", "BAY_NAME", "FROM_NODE", "TO_NODE", "MAX_SPEED", "CURVE"),
                        row("r_AB", "TFAB", "BAY1", "n_A", "n_B", 1, 0),
                        row("r_BC", "TFAB", "BAY1", "n_B", "n_C", 1, 1),
                        row("r_CD", "TFAB", "BAY2", "n_C", "n_D", 1, 0),
                        row("r_DA", "TFAB", "BAY2", "n_D", "n_A", 1, 0),
                        row("r_AC", "TFAB", "INTER", "n_A", "n_C", 1, 1)))
                .sheet("Bay", List.of(
                        row("NAME", "FAB_NAME", "TYPE", "RETICLE", "NEIGHBOR_BAY"),
                        row("BAY1", "TFAB", "INTRABAY", 0, "BAY2"),
                        row("BAY2", "TFAB", "INTRABAY", 0, "BAY1")))
                .sheet("Equipment", List.of(
                        row("NAME", "TOOL_GROUP", "BAY", "WIDTH", "HEIGHT", "POSITION_X", "POSITION_Y"),
                        row("EQ1", "TG", "BAY1", 1000, 800, 1500, -1000),
                        row("EQ2", "TG", "BAY2", 1000, 800, "not-a-number", 5000)))
                .sheet("Port", List.of(
                        row("NAME", "FAB_NAME", "PORT_TYPE", "EQP_NAME", "RAILLINE_NAME", "DISTANCE"),
                        row("P1", "TFAB", "LSTB", ",", "r_AB", 1000),
                        row("P2", "TFAB", "EQPPort", "EQ1", "r_AB", 1500),
                        row("P3", "TFAB", "UTB", ",", "r_BC", 2000),
                        row("P4", "TFAB", "RSTB", ",", "r_CD", 5000),
                        row("P5", "TFAB", "RSTB", ",", "r_XX", 100)))
                .sheet("VehicleType", List.of(
                        row("NAME", "SIZE", "MAX_SPEED", "ACCELERATION", "DECELERATION", "MIN_DISTANCE"),
                        row("V0", 700, 1200, 2000, 3000, 100)));
    }
}
