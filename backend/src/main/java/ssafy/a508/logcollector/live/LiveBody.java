package ssafy.a508.logcollector.live;

import java.util.List;
import java.util.Map;

/**
 * 정규화 이벤트의 종류별 필드(계약 v0.2 §2-2 표). 프론트 {@code normalize.ts}의 body와 1:1이고, 전송 모양은 {@code liveContract.ts}의
 * {@code LiveWireBody}다. 종류에 속한 null 필드도 JSON에 null로 나가야 한다(프론트 codec이 "없음"과 "null"을 구분해 없으면 계약 위반).
 */
public sealed interface LiveBody {

    /** 전송 이름({@code kind}). */
    String kind();

    /** 종류별 필드를 순서대로 넣는다(null 포함). */
    void writeTo(Map<String, Object> out);

    /** 프론트 계산기가 쓰는 위치 · 명령 · 상태 이벤트인가(false = heard · pause처럼 전송하지 않거나 수신 기록만 하는 것). */
    default boolean sendable() {
        return true;
    }

    /** 소수부 없는 실수는 정수로 내보낸다(JSON 크기 · 프론트 isNum은 둘 다 받는다). */
    static Object num(Double v) {
        if (v == null) {
            return null;
        }
        double d = v;
        if (d == Math.rint(d) && Math.abs(d) < 9.0e15) {
            return (long) d;
        }
        return v;
    }

    record Status(int curNode, Integer nextNode, Double remainMm, Double speedMmS, Integer destNode) implements LiveBody {
        @Override
        public String kind() {
            return "status";
        }

        @Override
        public void writeTo(Map<String, Object> out) {
            out.put("curNode", curNode);
            out.put("nextNode", nextNode);
            out.put("remainMm", num(remainMm));
            out.put("speedMmS", num(speedMmS));
            out.put("destNode", destNode);
        }
    }

    record Through(int linkId, int fromNode, int toNode) implements LiveBody {
        @Override
        public String kind() {
            return "through";
        }

        @Override
        public void writeTo(Map<String, Object> out) {
            out.put("linkId", linkId);
            out.put("fromNode", fromNode);
            out.put("toNode", toNode);
        }
    }

    record Arrival(int node) implements LiveBody {
        @Override
        public String kind() {
            return "arrival";
        }

        @Override
        public void writeTo(Map<String, Object> out) {
            out.put("node", node);
        }
    }

    record AtNode(int node) implements LiveBody {
        @Override
        public String kind() {
            return "at-node";
        }

        @Override
        public void writeTo(Map<String, Object> out) {
            out.put("node", node);
        }
    }

    record Go(int fromNode, int toNode, Integer stopNode) implements LiveBody {
        @Override
        public String kind() {
            return "go";
        }

        @Override
        public void writeTo(Map<String, Object> out) {
            out.put("fromNode", fromNode);
            out.put("toNode", toNode);
            out.put("stopNode", stopNode);
        }
    }

    record Path(List<Integer> nodes) implements LiveBody {
        public Path {
            nodes = List.copyOf(nodes);
        }

        @Override
        public String kind() {
            return "path";
        }

        @Override
        public void writeTo(Map<String, Object> out) {
            out.put("nodes", nodes);
        }
    }

    record PassWait(int linkId, int node, String by, String holder, String zcu) implements LiveBody {
        @Override
        public String kind() {
            return "pass-wait";
        }

        @Override
        public void writeTo(Map<String, Object> out) {
            out.put("linkId", linkId);
            out.put("node", node);
            out.put("by", by);
            out.put("holder", holder);
            out.put("zcu", zcu);
        }
    }

    record PassOk(int linkId, int node, Double waitMs) implements LiveBody {
        @Override
        public String kind() {
            return "pass-ok";
        }

        @Override
        public void writeTo(Map<String, Object> out) {
            out.put("linkId", linkId);
            out.put("node", node);
            out.put("waitMs", num(waitMs));
        }
    }

    /** MOT/HALT — 프론트 계산기가 쓰지 않아 보내지 않는다(제안서 §2-2). 변환 규칙 대조용으로만 남긴다. */
    /**
     * DSH-531 이재 호이스트(TRF/LIFT_ORDER → 목표만, TRF/LIFT_SAMPLE → 실제 위치만, mm). 3D 견학이 호이스트 · 슬라이드를 그대로 그린다.
     * 위치 계산기는 모르는 종류로 받아 '수신'으로만 센다.
     */
    record Hoist(Double hoistMm, Double slideMm, Double hoistTargetMm, Double slideTargetMm) implements LiveBody {
        @Override
        public String kind() {
            return "hoist";
        }

        @Override
        public void writeTo(Map<String, Object> out) {
            out.put("hoistMm", num(hoistMm));
            out.put("slideMm", num(slideMm));
            out.put("hoistTargetMm", num(hoistTargetMm));
            out.put("slideTargetMm", num(slideTargetMm));
        }
    }

    record Pause(String phase, String reason) implements LiveBody {
        @Override
        public String kind() {
            return "pause";
        }

        @Override
        public void writeTo(Map<String, Object> out) {
            out.put("phase", phase);
            out.put("reason", reason);
        }

        @Override
        public boolean sendable() {
            return false;
        }
    }

    /** 위치 정보 없는 수신(무수신 판단용). 서버가 차량당 일정 간격으로 합쳐 보낸다. */
    record Heard() implements LiveBody {
        public static final Heard INSTANCE = new Heard();

        @Override
        public String kind() {
            return "heard";
        }

        @Override
        public void writeTo(Map<String, Object> out) {
            // 종류별 필드 없음
        }

        @Override
        public boolean sendable() {
            return false;
        }
    }
}
