package ssafy.a508.logcollector.ingest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import tools.jackson.databind.json.JsonMapper;

import ssafy.a508.logcollector.pipeline.LogEvent;
import ssafy.a508.logcollector.pipeline.RecordDecoder;

/** SRV-215 위치 전용 토픽 복사. 레코드는 합성(원문 없음 — 대외비 §0). */
class LiveTapTest {

    private static final String TOPIC = "oht.live.v1";
    private final JsonMapper mapper = JsonMapper.builder().build();
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();

    private static LogEvent line(String device, long offset, long t, String grp, String ev, String data) {
        Instant at = Instant.ofEpochMilli(t);
        return new LogEvent(LogEvent.SCHEMA_VERSION, device, "run-x/" + device + "/SideLogger/SIDEA_20300101_00.jsonl", offset,
                "normalized", "SIDEA", at, at, at, LogEvent.TIME_FROM_RAW, "INFO", grp, ev, data, "VALID", null,
                "synthetic-" + offset);
    }

    private static LogEvent status(String device, long offset, long t) {
        return line(device, offset, t, "COM", "UNIT_REPORT", "{\"at_point\":1,\"ahead_point\":2}");
    }

    private static LogEvent leveled(LogEvent e, String level) {
        return new LogEvent(e.schemaVersion(), e.deviceId(), e.source(), e.offset(), e.logFamily(), e.logType(), e.collectedAt(),
                e.receivedAt(), e.eventTime(), e.eventTimeSource(), level, e.eventGroup(), e.eventName(), e.dataJson(),
                e.parseStatus(), e.parseError(), e.raw());
    }

    private static LogEvent unrelated(String device, long offset, long t) {
        return line(device, offset, t, "HTH", "VITALS", "{\"cpu\":1}");
    }

    private MockProducer<String, String> producer() {
        return new MockProducer<>(true, null, new StringSerializer(), new StringSerializer());
    }

    private void offerAll(LiveTap.Request r, List<LogEvent> events) {
        for (LogEvent e : events) {
            r.offer(e, mapper.writeValueAsString(e));
        }
    }

    private double count(String kind, String result) {
        return meters.counter("oht.live.tap.records", "kind", kind, "result", result).count();
    }

    @Test
    @DisplayName("위치 관련 줄은 원래 토픽과 같은 키 · 값으로 바로 복사한다(헤더 없음)")
    void 위치_줄_복사() {
        MockProducer<String, String> p = producer();
        LiveTap tap = new LiveTap(p, TOPIC, mapper, meters);
        LogEvent s = status("OHT-0001", 7, 1_000);
        String json = mapper.writeValueAsString(s);

        LiveTap.Request r = tap.begin();
        r.offer(s, json);
        assertThat(p.history()).as("요청이 끝나기 전에 바로 보낸다").hasSize(1);
        r.finish();

        ProducerRecord<String, String> rec = p.history().getFirst();
        assertThat(rec.topic()).isEqualTo(TOPIC);
        assertThat(rec.key()).isEqualTo("OHT-0001");
        assertThat(rec.value()).isSameAs(json);
        assertThat(rec.headers().toArray()).isEmpty();
        assertThat(count("event", "sent")).isEqualTo(1);
    }

    @Test
    @DisplayName("DSH-524 MAIN 상태 변경(SEQ/PHASE_SHIFT) · 알람(ALM/ALARM)도 요약하지 않고 바로 복사한다")
    void 상태_신호_복사() {
        MockProducer<String, String> p = producer();
        LiveTap tap = new LiveTap(p, TOPIC, mapper, meters);
        LogEvent seq = line("OHT-0001", 1, 1_000, "SEQ", "PHASE_SHIFT", "{\"mth\":\"MainTask\",\"from\":\"READY\",\"to\":\"STOP\"}");
        LogEvent alm = line("OHT-0001", 2, 1_000, "ALM", "ALARM", "{\"code\":\"9007\",\"state\":\"set\"}");

        LiveTap.Request r = tap.begin();
        offerAll(r, List.of(seq, alm));
        assertThat(p.history()).as("요청이 끝나기 전에 바로 보낸다").hasSize(2);
        r.finish();
        assertThat(p.history()).as("요약할 나머지 줄이 없다").hasSize(2);
        assertThat(count("event", "sent")).isEqualTo(2);
    }

    @Test
    @DisplayName("나머지 줄은 요청이 끝날 때 차량마다 발생 시각이 가장 늦은 줄 하나로 요약한다(같으면 나중 줄)")
    void 수신_요약() {
        MockProducer<String, String> p = producer();
        LiveTap tap = new LiveTap(p, TOPIC, mapper, meters);

        LiveTap.Request r = tap.begin();
        offerAll(r, List.of(
                unrelated("OHT-0001", 1, 3_000),
                unrelated("OHT-0001", 2, 5_000),
                unrelated("OHT-0001", 3, 4_000), // 다른 파일의 늦게 온 줄 — 발생 시각이 더 이르다
                unrelated("OHT-0002", 10, 2_000),
                unrelated("OHT-0002", 11, 2_000)));
        assertThat(p.history()).as("요약은 finish에서만").isEmpty();
        r.finish();

        Map<String, LogEvent> byDevice = new java.util.HashMap<>();
        for (ProducerRecord<String, String> rec : p.history()) {
            byDevice.put(rec.key(), mapper.readValue(rec.value(), LogEvent.class));
            assertThat(rec.headers().toArray()).isEmpty();
        }
        assertThat(p.history()).hasSize(2);
        assertThat(byDevice.get("OHT-0001").offset()).isEqualTo(2);
        assertThat(byDevice.get("OHT-0001").eventTime()).isEqualTo(Instant.ofEpochMilli(5_000));
        assertThat(byDevice.get("OHT-0002").offset()).isEqualTo(11);
        assertThat(byDevice.get("OHT-0001").eventName()).as("이벤트 종류는 그대로").isEqualTo("VITALS");
        assertThat(count("heard", "sent")).isEqualTo(2);

        // 다음 요청은 새로 센다
        LiveTap.Request next = tap.begin();
        next.finish();
        assertThat(p.history()).hasSize(2);
    }

    @Test
    @DisplayName("수신 요약은 원문 · 오류 문구를 비우고 data 에 그 요청의 줄 수를 실으며, 봉투 검사를 그대로 통과한다")
    void 요약_봉투() {
        MockProducer<String, String> p = producer();
        LiveTap tap = new LiveTap(p, TOPIC, mapper, meters);
        LiveTap.Request r = tap.begin();
        offerAll(r, List.of(unrelated("OHT-0001", 1, 3_000)));
        r.finish();

        String value = p.history().getFirst().value();
        assertThat(value).doesNotContain("synthetic-").doesNotContain("cpu");
        RecordDecoder.Result decoded = new RecordDecoder(mapper).decode(value.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        assertThat(decoded).isInstanceOf(RecordDecoder.Valid.class);
        LogEvent e = ((RecordDecoder.Valid) decoded).event();
        assertThat(e.raw()).isEmpty();
        assertThat(e.dataJson()).isEqualTo("{\"heard_lines\":1,\"heard_errors\":0}");
        assertThat(e.parseError()).isNull();
        assertThat(e.source()).endsWith("SIDEA_20300101_00.jsonl");
        assertThat(e.logType()).isEqualTo("SIDEA");
    }

    @Test
    @DisplayName("파싱 실패 줄(이벤트 종류 없음)도 수신 요약으로 간다")
    void 파싱_실패_줄() {
        MockProducer<String, String> p = producer();
        LiveTap tap = new LiveTap(p, TOPIC, mapper, meters);
        LiveTap.Request r = tap.begin();
        offerAll(r, List.of(line("OHT-0001", 1, 3_000, null, null, null)));
        r.finish();
        assertThat(p.history()).hasSize(1);
        LogEvent e = mapper.readValue(p.history().getFirst().value(), LogEvent.class);
        assertThat(e.eventGroup()).isNull();
        assertThat(e.eventTime()).isEqualTo(Instant.ofEpochMilli(3_000));
    }

    @Test
    @DisplayName("복사 실패는 예외 없이 세기만 한다(send 예외 · 비동기 실패 모두)")
    void 실패() {
        MockProducer<String, String> p = producer();
        p.sendException = new KafkaException("synthetic");
        LiveTap tap = new LiveTap(p, TOPIC, mapper, meters);
        LiveTap.Request r = tap.begin();
        offerAll(r, List.of(status("OHT-0001", 1, 1_000), unrelated("OHT-0001", 2, 2_000)));
        r.finish();
        assertThat(count("event", "failed")).isEqualTo(1);
        assertThat(count("heard", "failed")).isEqualTo(1);

        MockProducer<String, String> manual = new MockProducer<>(false, null, new StringSerializer(), new StringSerializer());
        LiveTap tap2 = new LiveTap(manual, TOPIC, mapper, meters);
        LiveTap.Request r2 = tap2.begin();
        offerAll(r2, List.of(status("OHT-0001", 3, 3_000)));
        r2.finish();
        manual.errorNext(new KafkaException("synthetic"));
        assertThat(count("event", "failed")).isEqualTo(2);
    }

    @Test
    @DisplayName("꺼져 있으면 아무것도 보내지 않는다")
    void 꺼짐() {
        LiveTap off = LiveTap.create(new LiveTapProperties(false, TOPIC, 6, Duration.ofMinutes(30), Duration.ofMinutes(5),
                Duration.ZERO), "oht.logs.v1", Map.of(), mapper, meters);
        assertThat(off.enabled()).isFalse();
        assertThat(off.begin()).isSameAs(LiveTap.Request.NONE);
        off.close();
    }

    @Test
    @DisplayName("복사 토픽이 원래 토픽과 같으면 시작하지 않는다")
    void 같은_토픽() {
        assertThatThrownBy(() -> LiveTap.create(new LiveTapProperties(true, "oht.logs.v1", 6, Duration.ofMinutes(30),
                Duration.ofMinutes(5), Duration.ZERO), "oht.logs.v1", Map.of(), mapper, meters))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    @DisplayName("세그먼트가 보존보다 길면 설정 오류")
    void 설정_검사() {
        assertThatThrownBy(() -> new LiveTapProperties(true, TOPIC, 6, Duration.ofMinutes(5), Duration.ofMinutes(30),
                Duration.ZERO)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("DSH-524 수신 요약은 그 요청에서 요약된 줄 수와 ERROR · FATAL 줄 수를 싣는다(바로 복사한 줄은 api 가 직접 센다)")
    void 요약_건수() {
        MockProducer<String, String> p = producer();
        LiveTap tap = new LiveTap(p, TOPIC, mapper, meters);
        LiveTap.Request r = tap.begin();
        offerAll(r, List.of(
                leveled(unrelated("OHT-0001", 1, 1_000), "ERROR"),
                leveled(unrelated("OHT-0001", 2, 2_000), "fatal"),
                leveled(unrelated("OHT-0001", 3, 3_000), "WARN"),
                leveled(status("OHT-0001", 4, 4_000), "ERROR"),
                leveled(unrelated("OHT-0002", 5, 1_000), "DEBUG")));
        r.finish();

        java.util.Map<String, String> data = new java.util.HashMap<>();
        for (ProducerRecord<String, String> rec : p.history()) {
            RecordDecoder.Result d = new RecordDecoder(mapper).decode(rec.value().getBytes(java.nio.charset.StandardCharsets.UTF_8));
            LogEvent e = ((RecordDecoder.Valid) d).event();
            if (!"UNIT_REPORT".equals(e.eventName())) {
                data.put(e.deviceId(), e.dataJson());
            }
        }
        assertThat(data).containsEntry("OHT-0001", "{\"heard_lines\":3,\"heard_errors\":2}")
                .containsEntry("OHT-0002", "{\"heard_lines\":1,\"heard_errors\":0}");
    }
}
