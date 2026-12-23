package ssafy.a508.logcollector.pipeline;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

import ssafy.a508.logcollector.role.StoreRole;
import ssafy.a508.logcollector.store.LogWriter;
import ssafy.a508.logcollector.store.StoreException;

/**
 * Kafka poll 묶음 하나 = ClickHouse INSERT 한 번. 메서드가 정상 반환한 뒤에만 컨테이너가 이 묶음의 offset을
 * commit한다(ack-mode=batch, 동기 commit, 파티션마다 묶음 안 마지막 offset + 1). 유입이 적으면 묶음에 1건만 들어올 수 있다.
 *
 * <p>BUF-303 commit 경계: 묶음 안 모든 레코드가 <b>저장 또는 격리 ACK</b>된 뒤에만 반환한다. 둘 중 하나라도 실패하면 예외를
 * 던져 commit을 막고, 오류 처리기가 같은 묶음을 횟수 제한 없이 다시 시도한다({@link PipelineConfig}).
 * <ol>
 *   <li>레코드마다 해독: 정상 / 봉투 결함({@link RecordDecoder}).</li>
 *   <li>결함이 있는데 격리가 꺼져 있으면 저장하지 않고 워커를 멈춘다(건너뛰지도 commit하지도 않는다).</li>
 *   <li>정상 레코드를 INSERT(동기).</li>
 *   <li>결함 레코드를 격리 토픽에 쓰고 ACK를 기다린다. INSERT 뒤에 하는 이유: 저장소가 멈춘 동안 재시도마다 같은 결함이
 *       격리 토픽에 계속 쌓이지 않게.</li>
 * </ol>
 */
@Component
@StoreRole
public class LogBatchListener {

    public static final String LISTENER_ID = "oht-store";
    private static final Logger log = LoggerFactory.getLogger(LogBatchListener.class);

    private final RecordDecoder decoder;
    private final LogWriter writer;
    private final QuarantinePublisher quarantine;
    private final PipelineStatus status;
    private final MeterRegistry meters;
    private final String haltMarker;
    private final Timer decodeTime;
    private final Timer storeTime;
    private final Timer quarantineTime;
    private final Timer batchTime;

    public LogBatchListener(RecordDecoder decoder, LogWriter writer, QuarantinePublisher quarantine,
                            PipelineStatus status, MeterRegistry meters, PipelineProperties props) {
        this.decoder = decoder;
        this.writer = writer;
        this.quarantine = quarantine;
        this.status = status;
        this.meters = meters;
        this.haltMarker = props.haltAfterInsertMarker();
        // QA-916: 워커가 묶음 하나에 쓰는 시간을 단계별로 센다. batch(메서드 전체) 밖의 시간은 가져오기 · commit · 대기다.
        this.decodeTime = stageTimer(meters, "decode");
        this.storeTime = stageTimer(meters, "store");
        this.quarantineTime = stageTimer(meters, "quarantine");
        this.batchTime = stageTimer(meters, "batch");
    }

    private static Timer stageTimer(MeterRegistry meters, String stage) {
        return Timer.builder("oht.pipeline.stage").description("store worker time per poll batch by stage")
                .tag("stage", stage).register(meters);
    }

    // idIsGroup=false: 리스너 id가 컨슈머 그룹 이름을 덮지 않게 한다(그룹은 spring.kafka.consumer.group-id = oht-store-v1).
    // concurrency: 이 인스턴스의 워커 수. 같은 그룹의 워커들이 파티션을 나눠 맡는다(BUF-302).
    // 값은 바이트로 받는다(BUF-303): 문자열로 받으면 깨진 UTF-8이 바뀌어 원본 그대로 격리할 수 없다.
    @KafkaListener(id = LISTENER_ID, idIsGroup = false, topics = "${oht.pipeline.topic}", batch = "true",
            concurrency = "${oht.pipeline.concurrency:12}")
    public void onBatch(List<ConsumerRecord<byte[], byte[]>> records) {
        long started = System.nanoTime();
        try {
            handle(records, started);
        } finally {
            batchTime.record(System.nanoTime() - started, TimeUnit.NANOSECONDS);
        }
    }

    private void handle(List<ConsumerRecord<byte[], byte[]>> records, long started) {
        List<LogEvent> events = new ArrayList<>(records.size());
        List<QuarantinePublisher.Entry> defects = new ArrayList<>(0);
        // poll 한 번에 여러 파티션이 섞여 온다. 상태는 파티션별로 남긴다.
        Map<Integer, Long> lastOffsets = new TreeMap<>();
        for (ConsumerRecord<byte[], byte[]> r : records) {
            lastOffsets.merge(r.partition(), r.offset(), Math::max);
            switch (decoder.decode(r.value())) {
                case RecordDecoder.Valid v -> events.add(v.event());
                case RecordDecoder.Defect d -> defects.add(quarantineOrStop(r, d));
            }
        }
        decodeTime.record(System.nanoTime() - started, TimeUnit.NANOSECONDS);
        if (!events.isEmpty()) {
            store(events, dedupToken(records), lastOffsets.keySet());
        }
        if (!defects.isEmpty()) {
            quarantine(defects, lastOffsets.keySet());
        }
        String lastReason = defects.isEmpty() ? null : defects.getLast().defect().reason().name();
        status.stored(lastOffsets, events.size(), defects.size(), lastReason);
        meters.counter("oht.pipeline.batches", "result", "stored").increment();
        meters.counter("oht.pipeline.records").increment(events.size());
        haltOnceIfRequested(records.size());
    }

    /** 격리가 꺼져 있으면 지금(BUF-302까지)처럼 멈춘다. 이 묶음은 아무것도 저장되지 않는다. */
    private QuarantinePublisher.Entry quarantineOrStop(ConsumerRecord<byte[], byte[]> r, RecordDecoder.Defect d) {
        if (!quarantine.enabled()) {
            String reason = "undecodable record (" + d.reason() + ") at " + r.topic() + "-" + r.partition() + "@"
                    + r.offset();
            status.stopped(reason);
            throw new UnrecoverableRecordException(reason);
        }
        return new QuarantinePublisher.Entry(r, d);
    }

    /**
     * STO-402: 이 poll 묶음의 INSERT 중복 토큰. topic · partition마다 첫/끝 offset과 레코드 수를 정렬해 SHA-256으로 줄인다.
     * 오류 처리기는 같은 레코드 목록을 다시 넘기므로 재시도는 같은 토큰이 되고, ClickHouse가 이미 들어간 블록을 버린다.
     * 재시작 · 리밸런스 뒤에는 묶음 경계가 달라져 토큰도 달라진다(그 중복은 병합 · FINAL이 접는다).
     * 행 내용이 아니라 Kafka 위치로 만든다: 같은 줄을 다시 해석해 보낸 것은 새 offset이라 걸러지지 않아야 한다.
     */
    static String dedupToken(List<ConsumerRecord<byte[], byte[]>> records) {
        Map<String, long[]> ranges = new TreeMap<>();
        for (ConsumerRecord<byte[], byte[]> r : records) {
            long[] range = ranges.computeIfAbsent(r.topic() + "\u0000" + r.partition(),
                    k -> new long[] {Long.MAX_VALUE, Long.MIN_VALUE, 0});
            range[0] = Math.min(range[0], r.offset());
            range[1] = Math.max(range[1], r.offset());
            range[2]++;
        }
        StringBuilder key = new StringBuilder("v1");
        ranges.forEach((tp, range) -> key.append('|').append(tp).append(':').append(range[0]).append('-')
                .append(range[1]).append(':').append(range[2]));
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(key.toString().getBytes(StandardCharsets.UTF_8));
            return "oht-store-" + HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    private void store(List<LogEvent> events, String dedupToken, Collection<Integer> partitions) {
        long started = System.nanoTime();
        try {
            writer.insertBatch(events, dedupToken);
        } catch (StoreException e) {
            status.failed(partitions, e.getMessage());
            meters.counter("oht.pipeline.batches", "result", "store_failed").increment();
            throw e;
        } finally {
            storeTime.record(System.nanoTime() - started, TimeUnit.NANOSECONDS);
        }
    }

    private void quarantine(List<QuarantinePublisher.Entry> defects, Collection<Integer> partitions) {
        long started = System.nanoTime();
        try {
            quarantine.publishAll(defects);
        } catch (QuarantineException e) {
            status.failed(partitions, e.getMessage());
            meters.counter("oht.pipeline.batches", "result", "quarantine_failed").increment();
            throw e;
        } finally {
            quarantineTime.record(System.nanoTime() - started, TimeUnit.NANOSECONDS);
        }
        for (QuarantinePublisher.Entry e : defects) {
            meters.counter("oht.pipeline.quarantined", "reason", e.defect().reason().name()).increment();
        }
        log.warn("quarantined {} record(s) to {} (last reason {})", defects.size(), quarantine.topic(),
                defects.getLast().defect().reason());
    }

    /** AC4 재현용 결함 주입. 저장(+ 격리)은 끝났지만 offset commit 전인 순간에 JVM을 멈춘다. 기본은 꺼져 있다. */
    private void haltOnceIfRequested(int records) {
        if (haltMarker == null || haltMarker.isBlank()) {
            return;
        }
        Path marker = Path.of(haltMarker);
        if (Files.exists(marker)) {
            return;
        }
        try {
            Files.createDirectories(marker.toAbsolutePath().getParent());
            Files.writeString(marker, Instant.now() + " halted after insert of " + records + " records\n");
        } catch (IOException ex) {
            log.error("fault injection marker could not be written; not halting");
            return;
        }
        log.warn("FAULT INJECTION: halting JVM after ClickHouse insert, before Kafka offset commit");
        Runtime.getRuntime().halt(137);
    }
}
