package ssafy.a508.logcollector.map;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import ssafy.a508.logcollector.map.RailMap.Bay;
import ssafy.a508.logcollector.map.RailMap.Bounds;
import ssafy.a508.logcollector.map.RailMap.Equipment;
import ssafy.a508.logcollector.map.RailMap.IdRules;
import ssafy.a508.logcollector.map.RailMap.Link;
import ssafy.a508.logcollector.map.RailMap.Node;
import ssafy.a508.logcollector.map.RailMap.Port;
import ssafy.a508.logcollector.map.RailMap.VehicleType;
import ssafy.a508.logcollector.map.RailMap.Warning;
import ssafy.a508.logcollector.map.RailMap.Zcu;
import ssafy.a508.logcollector.map.xlsx.XlsxFormatException;
import ssafy.a508.logcollector.map.xlsx.XlsxWorkbook;
import ssafy.a508.logcollector.map.xlsx.XlsxWorkbook.Row;
import ssafy.a508.logcollector.map.xlsx.XlsxWorkbook.Sheet;

/**
 * SMAT2022 형식 맵(xlsx) 변환기. 번호 규칙은 시트의 데이터 행 순서를 따른다.
 *
 * <ul>
 *   <li>노드 번호: Address 시트 데이터 행 순서(1부터)</li>
 *   <li>링크 번호: 300001 + Rail 시트 데이터 행 순서(0부터)</li>
 *   <li>링크 길이: 두 노드 좌표의 직선 거리 반올림(최소 1)</li>
 * </ul>
 *
 * 노드 · 링크는 로그와 번호가 맞아야 하므로 하나라도 틀리면 변환을 멈춘다(MAP_INVALID).
 * 베이 · 설비 · 포트 · ZCU는 화면 보조 정보라 잘못된 행을 건너뛰고 warnings에 건수를 남긴다.
 */
public class Smat2022Converter implements MapConverter {

    public static final String FORMAT = "smat2022";
    static final int LINK_ID_BASE = 300_001;

    private static final Set<String> SHEETS =
            Set.of("Address", "Rail", "Bay", "Equipment", "Port", "ZCU", "VehicleType");

    static final List<String> ASSUMPTIONS = List.of(
            "좌표 · 길이 단위는 mm이고 높이(Z)는 원본에 없다. 3D 높이는 화면에서 가정값으로 둔다.",
            "쉼표만 적힌 EQP_NAME · ZCU_NAME은 '없음'으로 본다(원본 표기 관례). 그런 노드는 어떤 ZCU에도 속하지 않는다.",
            "노드 번호 = Address 시트 데이터 행 순서(1부터), 링크 번호 = 300001 + Rail 시트 데이터 행 순서. "
                    + "실차 로그의 번호 규칙은 확인하지 않았다.",
            "링크 길이는 두 노드 사이 직선 거리(반올림)다. 곡선 링크의 실제 형상(반지름 · 중심)은 "
                    + "원본에 없어 정하지 않았고, 곡선 길이는 실제 궤적보다 짧다.",
            "포트 DISTANCE는 링크 출발 노드에서 잰 거리로 보고 두 노드를 잇는 직선 위에 놓았다. "
                    + "곡선 링크 위 포트와 거리가 링크를 벗어난 포트는 estimated다.",
            "설비 POSITION_X · Y의 기준점(중심 · 모서리)과 WIDTH · HEIGHT의 축은 원본에 정의가 없어 "
                    + "평면 가로 · 세로로 본다.");

    @Override
    public String format() {
        return FORMAT;
    }

    @Override
    public String version() {
        return FORMAT + "@2";
    }

    @Override
    public RailMap convert(Path file, long maxEntryBytes) throws MapFormatException, IOException {
        XlsxWorkbook wb;
        try {
            wb = XlsxWorkbook.read(file, SHEETS, maxEntryBytes);
        } catch (XlsxFormatException e) {
            throw new MapFormatException(e.getMessage());
        }
        return new Conversion(wb).run();
    }

    /** 한 번의 변환 상태(경고 누적). */
    private static final class Conversion {

        private final XlsxWorkbook wb;
        private final Map<String, Warning> warnings = new LinkedHashMap<>();

        Conversion(XlsxWorkbook wb) {
            this.wb = wb;
        }

        RailMap run() throws MapFormatException {
            Sheet address = required("Address", "NAME", "POSITION_X", "POSITION_Y");
            Sheet rail = required("Rail", "NAME", "FROM_NODE", "TO_NODE");

            List<Node> nodes = nodes(address);
            Map<String, Node> nodeByName = new HashMap<>();
            for (Node n : nodes) {
                nodeByName.put(n.name(), n);
            }
            List<Link> links = links(rail, nodeByName);
            Map<Integer, Node> nodeById = new HashMap<>();
            for (Node n : nodes) {
                nodeById.put(n.id(), n);
            }
            Map<String, Link> linkByName = new HashMap<>();
            for (Link l : links) {
                linkByName.put(l.name(), l);
            }

            List<Equipment> equipment = equipment();
            List<Bay> bays = bays(links, nodeById, equipment);
            List<Port> ports = ports(linkByName, nodeById, equipment);
            List<Zcu> zcus = zcus(nodes);
            List<VehicleType> vehicleTypes = vehicleTypes();

            return new RailMap(RailMap.SCHEMA_VERSION, RailMap.UNIT, null, bounds(nodes, equipment),
                    new IdRules("Address 시트 데이터 행 순서(1부터)", "300001 + Rail 시트 데이터 행 순서(0부터)"),
                    nodes, links, bays, equipment, ports, zcus, vehicleTypes, ASSUMPTIONS,
                    List.copyOf(warnings.values()));
        }

        private List<Node> nodes(Sheet sheet) throws MapFormatException {
            boolean hasZcu = sheet.header().contains("ZCU_NAME");
            List<Node> out = new ArrayList<>(sheet.rows().size());
            Set<String> seen = new java.util.HashSet<>();
            int id = 1;
            for (Row r : sheet.rows()) {
                String name = text(r.get("NAME"));
                if (name == null) {
                    throw invalid(sheet, r, "NAME is empty");
                }
                if (!seen.add(name)) {
                    throw invalid(sheet, r, "NAME is duplicated");
                }
                double x = number(sheet, r, "POSITION_X");
                double y = number(sheet, r, "POSITION_Y");
                String zcu = hasZcu ? placeholderToNull(text(r.get("ZCU_NAME"))) : null;
                String role = zcuRole(sheet, r);
                if (zcu == null && !"none".equals(role)) {
                    warn("ZCU_ROLE_WITHOUT_ZONE", sheet.name(), r.number(), "ZCU_TYPE is STOP/RESET but ZCU_NAME is empty; treated as none");
                    role = "none";
                }
                out.add(new Node(id++, name, x, y, zcu, role));
            }
            if (out.isEmpty()) {
                throw new MapFormatException("Address sheet has no nodes");
            }
            return List.copyOf(out);
        }

        private String zcuRole(Sheet sheet, Row r) {
            String type = text(r.get("ZCU_TYPE"));
            if (type == null || type.equalsIgnoreCase("NONE")) {
                return "none";
            }
            if (type.equalsIgnoreCase("STOP") || type.equalsIgnoreCase("RESET")) {
                return type.toLowerCase(Locale.ROOT);
            }
            warn("UNKNOWN_ZCU_TYPE", sheet.name(), r.number(), "ZCU_TYPE is not STOP/RESET/NONE; treated as none");
            return "none";
        }

        private List<Link> links(Sheet sheet, Map<String, Node> nodeByName) throws MapFormatException {
            boolean hasBay = sheet.header().contains("BAY_NAME");
            boolean hasCurve = sheet.header().contains("CURVE");
            List<Link> out = new ArrayList<>(sheet.rows().size());
            Set<String> seen = new java.util.HashSet<>();
            int index = 0;
            for (Row r : sheet.rows()) {
                String name = text(r.get("NAME"));
                if (name == null) {
                    throw invalid(sheet, r, "NAME is empty");
                }
                if (!seen.add(name)) {
                    throw invalid(sheet, r, "NAME is duplicated");
                }
                Node from = nodeByName.get(text(r.get("FROM_NODE")));
                if (from == null) {
                    throw invalid(sheet, r, "FROM_NODE does not match any Address NAME");
                }
                Node to = nodeByName.get(text(r.get("TO_NODE")));
                if (to == null) {
                    throw invalid(sheet, r, "TO_NODE does not match any Address NAME");
                }
                // 짝수 반올림. Math.round는 .5를 올려서 길이가 1mm 어긋날 수 있다
                int length = (int) Math.max(1, Math.rint(Math.hypot(to.x() - from.x(), to.y() - from.y())));
                String bay = hasBay ? text(r.get("BAY_NAME")) : null;
                boolean curve = hasCurve && flag(sheet, r, "CURVE");
                out.add(new Link(LINK_ID_BASE + index++, name, from.id(), to.id(), bay, length, curve));
            }
            if (out.isEmpty()) {
                throw new MapFormatException("Rail sheet has no links");
            }
            return List.copyOf(out);
        }

        private List<Equipment> equipment() {
            Sheet sheet = optional("Equipment", "NAME", "POSITION_X", "POSITION_Y");
            if (sheet == null) {
                return List.of();
            }
            List<Equipment> out = new ArrayList<>();
            for (Row r : sheet.rows()) {
                String name = text(r.get("NAME"));
                Double x = optionalNumber(r, "POSITION_X");
                Double y = optionalNumber(r, "POSITION_Y");
                Double w = optionalNumber(r, "WIDTH");
                Double h = optionalNumber(r, "HEIGHT");
                if (name == null || x == null || y == null) {
                    warn("SKIPPED_EQUIPMENT", sheet.name(), r.number(), "NAME or POSITION is empty or not a number");
                    continue;
                }
                out.add(new Equipment(name, text(r.get("TOOL_GROUP")), text(r.get("BAY")), x, y,
                        w == null ? 0 : w, h == null ? 0 : h));
            }
            return List.copyOf(out);
        }

        private List<Bay> bays(List<Link> links, Map<Integer, Node> nodeById, List<Equipment> equipment) {
            Map<String, double[]> extent = new HashMap<>();
            for (Link l : links) {
                if (l.bay() != null) {
                    for (int n : new int[] {l.from(), l.to()}) {
                        Node node = nodeById.get(n);
                        extend(extent.computeIfAbsent(l.bay(), k -> empty()), node.x(), node.y());
                    }
                }
            }
            Map<String, Bay> out = new LinkedHashMap<>();
            Sheet sheet = optional("Bay", "NAME");
            if (sheet != null) {
                for (Row r : sheet.rows()) {
                    String name = text(r.get("NAME"));
                    if (name == null || out.containsKey(name)) {
                        warn("SKIPPED_BAY", sheet.name(), r.number(), "NAME is empty or duplicated");
                        continue;
                    }
                    String kind = text(r.get("TYPE"));
                    out.put(name, new Bay(name, kind == null ? "unknown" : kind.toLowerCase(Locale.ROOT),
                            split(r.get("NEIGHBOR_BAY")), toBounds(extent.get(name))));
                }
            }
            Set<String> referenced = new java.util.LinkedHashSet<>();
            links.forEach(l -> referenced.add(l.bay()));
            equipment.forEach(e -> referenced.add(e.bay()));
            for (String name : referenced) {
                if (name != null && !out.containsKey(name)) {
                    warn("BAY_NOT_IN_SHEET", "Bay", null, "a bay used by Rail or Equipment is not in the Bay sheet");
                    out.put(name, new Bay(name, "unknown", List.of(), toBounds(extent.get(name))));
                }
            }
            return List.copyOf(out.values());
        }

        private List<Port> ports(Map<String, Link> linkByName, Map<Integer, Node> nodeById,
                                 List<Equipment> equipment) {
            Sheet sheet = optional("Port", "NAME", "RAILLINE_NAME", "DISTANCE");
            if (sheet == null) {
                return List.of();
            }
            Set<String> equipmentNames = new java.util.HashSet<>();
            equipment.forEach(e -> equipmentNames.add(e.id()));
            List<Port> out = new ArrayList<>();
            for (Row r : sheet.rows()) {
                String name = text(r.get("NAME"));
                Link link = linkByName.get(text(r.get("RAILLINE_NAME")));
                Double distance = optionalNumber(r, "DISTANCE");
                if (name == null || link == null || distance == null) {
                    warn("SKIPPED_PORT", sheet.name(), r.number(),
                            "NAME is empty, RAILLINE_NAME does not match any Rail NAME, or DISTANCE is not a number");
                    continue;
                }
                String eqp = placeholderToNull(text(r.get("EQP_NAME")));
                if (eqp != null && !equipmentNames.contains(eqp)) {
                    warn("UNKNOWN_PORT_EQUIPMENT", sheet.name(), r.number(),
                            "EQP_NAME does not match any Equipment NAME; kept as text");
                }
                Node a = nodeById.get(link.from());
                Node b = nodeById.get(link.to());
                double chord = Math.hypot(b.x() - a.x(), b.y() - a.y());
                double along = distance;
                String basis = link.curve() ? "curve-chord" : "straight";
                if (along < 0 || along > chord) {
                    along = Math.max(0, Math.min(chord, along));
                    basis = "clamped";
                    warn("PORT_DISTANCE_CLAMPED", sheet.name(), r.number(), "DISTANCE is outside the link; clamped");
                }
                double t = chord == 0 ? 0 : along / chord;
                out.add(new Port(name, text(r.get("PORT_TYPE")), eqp, link.id(), distance,
                        a.x() + (b.x() - a.x()) * t, a.y() + (b.y() - a.y()) * t, basis, !"straight".equals(basis)));
            }
            return List.copyOf(out);
        }

        private List<Zcu> zcus(List<Node> nodes) {
            Map<String, List<List<Integer>>> byName = new LinkedHashMap<>();
            Sheet sheet = optional("ZCU", "NAME");
            Set<String> listed = new java.util.HashSet<>();
            if (sheet != null) {
                for (Row r : sheet.rows()) {
                    String name = placeholderToNull(text(r.get("NAME")));
                    if (name != null && listed.add(name)) {
                        byName.put(name, newZcuLists());
                    }
                }
            }
            for (Node n : nodes) {
                if (n.zcu() == null) {
                    continue;
                }
                if (sheet != null && !listed.contains(n.zcu())) {
                    warn("ZCU_NOT_IN_SHEET", "Address", null, "nodes whose ZCU_NAME is not in the ZCU sheet (zone kept from Address)");
                }
                List<List<Integer>> lists = byName.computeIfAbsent(n.zcu(), k -> newZcuLists());
                lists.get(0).add(n.id());
                if ("stop".equals(n.zcuRole())) {
                    lists.get(1).add(n.id());
                } else if ("reset".equals(n.zcuRole())) {
                    lists.get(2).add(n.id());
                }
            }
            List<Zcu> out = new ArrayList<>(byName.size());
            for (Map.Entry<String, List<List<Integer>>> e : byName.entrySet()) {
                List<List<Integer>> l = e.getValue();
                if (l.get(0).isEmpty()) {
                    warn("ZCU_WITHOUT_NODES", "ZCU", null, "a ZCU has no nodes in the Address sheet");
                }
                out.add(new Zcu(e.getKey(), List.copyOf(l.get(0)), List.copyOf(l.get(1)), List.copyOf(l.get(2))));
            }
            return List.copyOf(out);
        }

        private List<VehicleType> vehicleTypes() {
            Sheet sheet = optional("VehicleType", "NAME");
            if (sheet == null) {
                return List.of();
            }
            List<VehicleType> out = new ArrayList<>();
            for (Row r : sheet.rows()) {
                String name = text(r.get("NAME"));
                if (name == null) {
                    warn("SKIPPED_VEHICLE_TYPE", sheet.name(), r.number(), "NAME is empty");
                    continue;
                }
                out.add(new VehicleType(name, optionalNumber(r, "SIZE"), optionalNumber(r, "MAX_SPEED"),
                        optionalNumber(r, "ACCELERATION"), optionalNumber(r, "DECELERATION"),
                        optionalNumber(r, "MIN_DISTANCE")));
            }
            return List.copyOf(out);
        }

        // ---------------------------------------------------------------- 읽기 도우미

        private Sheet required(String name, String... columns) throws MapFormatException {
            Sheet sheet = wb.sheet(name);
            if (sheet == null) {
                throw new MapFormatException("missing sheet " + name);
            }
            for (String c : columns) {
                if (!sheet.header().contains(c)) {
                    throw new MapFormatException(name + " sheet is missing column " + c);
                }
            }
            return sheet;
        }

        private Sheet optional(String name, String... columns) {
            Sheet sheet = wb.sheet(name);
            if (sheet == null) {
                warn("MISSING_SHEET", name, null, "optional sheet is missing; left empty");
                return null;
            }
            for (String c : columns) {
                if (!sheet.header().contains(c)) {
                    warn("MISSING_COLUMN", name, null, "column " + c + " is missing; sheet ignored");
                    return null;
                }
            }
            return sheet;
        }

        private static MapFormatException invalid(Sheet sheet, Row r, String what) {
            return new MapFormatException(sheet.name() + " row " + r.number() + ": " + what);
        }

        private static double number(Sheet sheet, Row r, String column) throws MapFormatException {
            Double v = optionalNumber(r, column);
            if (v == null) {
                throw invalid(sheet, r, column + " is empty or not a number");
            }
            return v;
        }

        private static Double optionalNumber(Row r, String column) {
            String s = text(r.get(column));
            if (s == null) {
                return null;
            }
            try {
                double v = Double.parseDouble(s);
                return Double.isFinite(v) ? v : null;
            } catch (NumberFormatException e) {
                return null;
            }
        }

        private boolean flag(Sheet sheet, Row r, String column) {
            String s = text(r.get(column));
            if (s == null || s.equals("0") || s.equalsIgnoreCase("FALSE")) {
                return false;
            }
            if (s.equals("1") || s.equalsIgnoreCase("TRUE")) {
                return true;
            }
            warn("UNKNOWN_FLAG", sheet.name(), r.number(), column + " is not 0/1; treated as 0");
            return false;
        }

        private static String text(String s) {
            if (s == null) {
                return null;
            }
            String t = s.trim();
            return t.isEmpty() ? null : t;
        }

        /** 원본은 "없음"을 ","로 적는다(설비 없는 포트의 EQP_NAME, 구간 밖 노드의 ZCU_NAME). 쉼표만 있으면 빈 값이다. */
        private static String placeholderToNull(String s) {
            return s == null || s.replace(",", "").isBlank() ? null : s;
        }

        private static List<String> split(String s) {
            String t = text(s);
            if (t == null) {
                return List.of();
            }
            List<String> out = new ArrayList<>();
            for (String p : t.split(",")) {
                if (!p.isBlank()) {
                    out.add(p.trim());
                }
            }
            return List.copyOf(out);
        }

        /** 같은 코드 · 시트는 한 줄로 모으고 처음 행 번호와 건수만 남긴다. */
        private void warn(String code, String sheet, Integer row, String message) {
            warnings.merge(code + "|" + sheet, new Warning(code, sheet, row, 1, message),
                    (a, b) -> new Warning(a.code(), a.sheet(), a.row(), a.count() + 1, a.message()));
        }

        private static List<List<Integer>> newZcuLists() {
            return List.of(new ArrayList<>(), new ArrayList<>(), new ArrayList<>());
        }

        private static double[] empty() {
            return new double[] {Double.POSITIVE_INFINITY, Double.POSITIVE_INFINITY,
                    Double.NEGATIVE_INFINITY, Double.NEGATIVE_INFINITY};
        }

        private static void extend(double[] e, double x, double y) {
            e[0] = Math.min(e[0], x);
            e[1] = Math.min(e[1], y);
            e[2] = Math.max(e[2], x);
            e[3] = Math.max(e[3], y);
        }

        private static Bounds toBounds(double[] e) {
            return e == null || e[0] > e[2] ? null : new Bounds(e[0], e[1], e[2], e[3]);
        }

        private static Bounds bounds(List<Node> nodes, List<Equipment> equipment) {
            double[] e = empty();
            nodes.forEach(n -> extend(e, n.x(), n.y()));
            equipment.forEach(q -> extend(e, q.x(), q.y()));
            return toBounds(e);
        }
    }
}
