package ssafy.a508.logcollector.live;

import static org.assertj.core.api.Assertions.assertThat;
import static ssafy.a508.logcollector.live.LiveTestEvents.SRC_SIDEA;
import static ssafy.a508.logcollector.live.LiveTestEvents.arrival;
import static ssafy.a508.logcollector.live.LiveTestEvents.go;
import static ssafy.a508.logcollector.live.LiveTestEvents.log;
import static ssafy.a508.logcollector.live.LiveTestEvents.passOk;
import static ssafy.a508.logcollector.live.LiveTestEvents.passWait;
import static ssafy.a508.logcollector.live.LiveTestEvents.path;
import static ssafy.a508.logcollector.live.LiveTestEvents.status;
import static ssafy.a508.logcollector.live.LiveTestEvents.through;
import static ssafy.a508.logcollector.live.LiveTestEvents.unrelated;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.LongAdder;

import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import ssafy.a508.logcollector.ingest.LiveTap;
import ssafy.a508.logcollector.pipeline.LogEvent;
import ssafy.a508.logcollector.pipeline.RecordDecoder;

/**
 * SRV-215 위치 전용 토픽(결정 0028): 같은 합성 입력을 원래 토픽(모든 줄 — 되돌릴 때의 경로)으로 읽었을 때와 ingest 복사 토픽으로
 * 읽었을 때 화면이 받는 결과가 같은지. 차이는 heard 수(합치기 시점이 요청 끝으로 모임)와 그에 따른 순번뿐이어야 한다.
 * 입력은 모두 합성이다(대외비 §0).
 */
class LiveTapEquivalenceTest {

    static final ObjectMapper mapper = JsonMapper.builder().build();
    static final long T0 = 1_900_000_000_000L;
    /** 수집 요청 하나에 들어가는 줄 수(여러 차량이 섞임). */
    static final int REQUEST_LINES = 40;

    final LiveProperties props = new LiveProperties(true, "t", "b", Duration.ofMinutes(5), Duration.ofMillis(200),
            Duration.ofSeconds(2), 32, 4, 256, Duration.ofSeconds(2), Duration.ofMinutes(5), 8, 128, Duration.ofMillis(500),
            2000, 64);

    /** @param wallMs 그 줄을 처리하는 서버 시각(heard 합치기 기준) */
    record Line(LogEvent event, long wallMs) {
    }

    record Run(List<Map<String, Object>> positional, long heard, List<Map<String, Object>> snapshot, long records) {
    }

    /**
     * 3대 · 차량당 약 1,600줄. 상태 송신 · 통과 · 대기/허가 · 주행 명령 · 경로 · 도착 사이에 위치와 무관한 줄이 약 4분의 3,
     * 그룹 · 이름이 없는 줄(파싱 실패)도 섞는다. 서버 시각은 줄마다 0~40 ms씩 나아가 heard 합치기 경계를 여러 번 지난다.
     */
    static List<Line> stream() {
        Random rnd = new Random(516);
        List<Line> out = new ArrayList<>();
        String[] devices = {"OHT-T001", "OHT-T002", "OHT-T003"};
        long[] offset = new long[devices.length];
        long wall = T0;
        long t = T0;
        for (int i = 0; i < 4_800; i++) {
            int d = rnd.nextInt(devices.length);
            String v = devices[d];
            long off = ++offset[d] * 10;
            t += rnd.nextInt(30);
            wall += rnd.nextInt(41);
            int node = 1 + (i / 50) % 40;
            int pick = rnd.nextInt(100);
            LogEvent e;
            if (pick < 72) {
                e = unrelated(v, off, t);
            } else if (pick < 74) {
                e = log(v, SRC_SIDEA, off, t, null, null, "{}");
            } else if (pick < 84) {
                e = status(v, off, t, node, node + 1, 100 * rnd.nextInt(10), 1000);
            } else if (pick < 87) {
                e = through(v, off, t, 100 + node, node, node + 1);
            } else if (pick < 90) {
                e = passWait(v, off, t, 100 + node, node + 1);
            } else if (pick < 93) {
                e = passOk(v, off, t, 100 + node, node + 1);
            } else if (pick < 96) {
                e = go(v, off, t, node, node + 1);
            } else if (pick < 98) {
                e = arrival(v, off, t, node + 1);
            } else {
                e = path(v, off, t, node + "," + (node + 1) + "," + (node + 2));
            }
            out.add(new Line(e, wall));
        }
        return out;
    }

    /** 원래 토픽 경로: 모든 줄을 받아 봉투를 연다. */
    Run viaLogsTopic(List<Line> lines) {
        List<byte[]> values = new ArrayList<>();
        List<Long> walls = new ArrayList<>();
        for (Line l : lines) {
            values.add(mapper.writeValueAsBytes(l.event()));
            walls.add(l.wallMs());
        }
        return apply(values, walls);
    }

    /** 복사 토픽 경로: 요청마다 LiveTap을 거친 레코드만 받는다. */
    Run viaLiveTopic(List<Line> lines) {
        MockProducer<String, String> p = new MockProducer<>(true, null, new StringSerializer(), new StringSerializer());
        LiveTap tap = new LiveTap(p, "oht.live.v1", mapper, new SimpleMeterRegistry());
        List<Long> walls = new ArrayList<>();
        for (int from = 0; from < lines.size(); from += REQUEST_LINES) {
            List<Line> request = lines.subList(from, Math.min(lines.size(), from + REQUEST_LINES));
            LiveTap.Request r = tap.begin();
            for (Line l : request) {
                int before = p.history().size();
                r.offer(l.event(), mapper.writeValueAsString(l.event()));
                for (int i = before; i < p.history().size(); i++) {
                    walls.add(l.wallMs());
                }
            }
            int before = p.history().size();
            r.finish();
            for (int i = before; i < p.history().size(); i++) {
                walls.add(request.getLast().wallMs());
            }
        }
        List<byte[]> values = new ArrayList<>();
        for (ProducerRecord<String, String> pr : p.history()) {
            assertThat(pr.headers().toArray()).as("복사 레코드에는 헤더를 붙이지 않는다").isEmpty();
            values.add(pr.value().getBytes(StandardCharsets.UTF_8));
        }
        return apply(values, walls);
    }

    Run apply(List<byte[]> values, List<Long> walls) {
        LiveState state = new LiveState(new LiveNormalizer(mapper), props);
        RecordDecoder decoder = new RecordDecoder(mapper);
        LongAdder defects = new LongAdder();
        List<Map<String, Object>> positional = new ArrayList<>();
        long heard = 0;
        long last = T0;
        for (int i = 0; i < values.size(); i++) {
            LogEvent log = LiveKafkaSource.decodeOrCount(values.get(i), decoder, defects);
            last = walls.get(i);
            LiveEvent e = log == null ? null : state.apply(log, last);
            if (e == null) {
                continue;
            }
            if (e.body() instanceof LiveBody.Heard) {
                heard++;
                continue;
            }
            Map<String, Object> w = withoutSeq(e.wire());
            w.put("deviceId", e.deviceId());
            positional.add(w);
        }
        assertThat(defects.sum()).isZero();
        List<Map<String, Object>> snap = new ArrayList<>();
        for (Map<String, Object> v : state.snapshotVehicles(last)) {
            Map<String, Object> m = new LinkedHashMap<>(v);
            m.remove("seq");
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> events = (List<Map<String, Object>>) m.get("events");
            m.put("events", events.stream().map(LiveTapEquivalenceTest::withoutSeq).toList());
            snap.add(m);
        }
        snap.sort(Comparator.comparing(m -> (String) m.get("deviceId")));
        return new Run(positional, heard, snap, values.size());
    }

    static Map<String, Object> withoutSeq(Map<String, Object> wire) {
        Map<String, Object> m = new LinkedHashMap<>(wire);
        m.remove("seq");
        return m;
    }

    @Test
    @DisplayName("복사 토픽으로 읽어도 위치 이벤트 · Snapshot(마지막 수신 시각 포함)이 같고, 받는 레코드는 훨씬 적다")
    void 결과_동일() {
        List<Line> lines = stream();
        Run logs = viaLogsTopic(lines);
        Run live = viaLiveTopic(lines);

        assertThat(live.positional()).as("위치 이벤트(순번 제외)").isEqualTo(logs.positional());
        assertThat(live.snapshot()).as("Snapshot(순번 제외)").isEqualTo(logs.snapshot());
        assertThat(live.heard()).as("heard는 요청 끝에만 생기므로 더 많아지지 않는다").isLessThanOrEqualTo(logs.heard());
        assertThat(live.records()).as("api가 받는 레코드 수").isLessThan(logs.records() / 2);
    }

    @Test
    @DisplayName("위치와 무관한 줄만 내는 차량도 heard와 마지막 수신 시각이 같게 나온다")
    void 무관한_줄만() {
        List<Line> lines = new ArrayList<>();
        long t = T0;
        long wall = T0;
        for (int i = 1; i <= 400; i++) {
            t += 25;
            wall += 50; // 20초 동안 — heard 간격(2초)을 여러 번 지난다
            lines.add(new Line(unrelated("OHT-Q001", i * 10L, t), wall));
        }
        Run logs = viaLogsTopic(lines);
        Run live = viaLiveTopic(lines);

        assertThat(live.snapshot()).as("Snapshot(마지막 수신 시각)").isEqualTo(logs.snapshot());
        assertThat(logs.heard()).isPositive();
        assertThat(live.heard()).as("요청 경계(40줄 = 2초)마다라 같은 수").isEqualTo(logs.heard());
        assertThat(live.records()).as("요청마다 요약 1건").isEqualTo(lines.size() / REQUEST_LINES);
    }
}
