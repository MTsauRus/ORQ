package ssafy.a508.logcollector.live;

import java.time.Instant;

import ssafy.a508.logcollector.pipeline.LogEvent;

/** 합성 Kafka 메시지(원문 없음 — 대외비 §0). */
final class LiveTestEvents {

    static final String SRC_SIDEA = "run-x/OHT-0001/SideLogger/SIDEA_20300101_00.jsonl";
    static final String SRC_SIDEB = "run-x/OHT-0001/SideLogger/SIDEB_20300101_00.jsonl";

    private LiveTestEvents() {
    }

    static LogEvent log(String device, String source, long offset, long eventTimeMs, String grp, String ev, String dataJson) {
        Instant t = Instant.ofEpochMilli(eventTimeMs);
        String logType = source.contains("/SIDEB_") ? "SIDEB" : source.contains("/MAIN_A_") ? "MAIN_A" : "SIDEA";
        return new LogEvent(LogEvent.SCHEMA_VERSION, device, source, offset, "normalized", logType, t, t, t,
                LogEvent.TIME_FROM_RAW, "INFO", grp, ev, dataJson, "VALID", null, "{}");
    }

    static LogEvent status(String device, long offset, long t, int cur, Integer next, int remain, int vel) {
        return log(device, SRC_SIDEA, offset, t, "COM", "UNIT_REPORT", "{\"at_point\":" + cur + ",\"ahead_point\":" + next
                + ",\"gap_mm\":" + remain + ",\"vel\":" + vel + ",\"goal_point\":null}");
    }

    static LogEvent through(String device, long offset, long t, int link, int from, int to) {
        return log(device, SRC_SIDEA, offset, t, "MOT", "GATE_CHECK", "{\"gate\":\"through\",\"edge_id\":" + link
                + ",\"src_point\":" + from + ",\"dst_point\":" + to + "}");
    }

    static LogEvent arrival(String device, long offset, long t, int node) {
        return log(device, SRC_SIDEA, offset, t, "MOT", "REACHED", "{\"node\":" + node + "}");
    }

    static LogEvent passWait(String device, long offset, long t, int link, int node) {
        return log(device, SRC_SIDEA, offset, t, "MOT", "GATE_CHECK", "{\"gate\":\"blocked\",\"edge_id\":" + link
                + ",\"node\":" + node + ",\"by\":\"zcu\"}");
    }

    static LogEvent passOk(String device, long offset, long t, int link, int node) {
        return log(device, SRC_SIDEA, offset, t, "MOT", "GATE_CHECK", "{\"gate\":\"approved\",\"edge_id\":" + link
                + ",\"node\":" + node + ",\"held_ms\":300}");
    }

    static LogEvent go(String device, long offset, long t, int from, int to) {
        return log(device, SRC_SIDEB, offset, t, "MOT", "MOVE_ORDER", "{\"step\":\"exec\",\"src_point\":" + from + ",\"dst_point\":" + to + "}");
    }

    static LogEvent path(String device, long offset, long t, String nodes) {
        return log(device, SRC_SIDEA, offset, t, "MOT", "ROUTE_PLAN", "{\"action\":\"full\",\"path\":[" + nodes + "]}");
    }

    static LogEvent unrelated(String device, long offset, long t) {
        return log(device, SRC_SIDEA, offset, t, "HTH", "VITALS", "{\"cpu\":1}");
    }
}
