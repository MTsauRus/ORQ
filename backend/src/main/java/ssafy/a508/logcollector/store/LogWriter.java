package ssafy.a508.logcollector.store;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.OutputStream;
import java.time.Duration;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.IntSupplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;

import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.DataStreamWriter;
import com.clickhouse.client.api.insert.InsertResponse;
import com.clickhouse.client.api.insert.InsertSettings;
import com.clickhouse.client.api.metrics.Metric;
import com.clickhouse.client.api.metrics.OperationMetrics;
import com.clickhouse.client.api.metrics.ServerMetrics;
import com.clickhouse.data.ClickHouseFormat;

import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

import ssafy.a508.logcollector.pipeline.LogEvent;
import ssafy.a508.logcollector.pipeline.PipelineProperties;
import ssafy.a508.logcollector.role.StoreRole;

import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.ObjectWriter;
import tools.jackson.databind.SerializationFeature;
import tools.jackson.core.JsonGenerator;
import tools.jackson.core.StreamWriteFeature;

/**
 * 컨슈머 배치를 정상 로그와 원문 보존이 필요한 실패 로그로 나눠 테이블마다 INSERT 한 번으로 저장한다.
 * 전송 형식은 JSONEachRow(기본) 또는 RowBinary이며, 둘 다 본문을 스트리밍한다.
 * 두 테이블의 성공 응답과 정리를 모두 기다리는 동기 경로다(대기 상한은
 * {@code insert-timeout}, {@link #insertBatch} 참고).
 * 행마다 INSERT하지 않는다. stored_at은 넣지 않아 DB 기본값 now64(3)이 들어간다.
 *
 * <p>저장 성공(SRV-212) = 아래 설정을 명시한 INSERT의 완전한 서버 성공 응답을 받고 응답 정리까지 끝난 것.
 * 오류 · 취소 · 시간 초과 · 응답 정리 실패는 모두 {@link StoreException}이다(기존 오류 처리기가 같은 묶음을 다시 시도한다).
 * <ul>
 *   <li>{@code async_insert=0}: 응답이 오면 이미 테이블에 쓰인 상태여야 commit할 수 있다.</li>
 *   <li>{@code input_format_allow_errors_num=0} · {@code input_format_allow_errors_ratio=0}: 해석 못 한 행을 건너뛴 채
 *       성공하지 않는다.</li>
 *   <li>{@code input_format_skip_unknown_fields=0}: 테이블에 없는 열이 있으면 조용히 버리지 않고 실패한다.</li>
 *   <li>{@code optimize_on_insert=0} · {@code max_dynamic_subcolumns_in_json_type_parsing=64}(STO-408):
 *       블록 안 중복도 물리 행으로 남기고 병합 · FINAL에 맡기며, part당 JSON 경로 파일 수를 제한한다.
 *       성공 기준이 아니라 INSERT CPU · 메모리 설정이다.</li>
 *   <li>{@code insert_deduplication_token}(STO-402): 호출자가 배치 토큰을 주면 테이블 이름을 붙여 요청마다 넣는다.
 *       같은 배치를 다시 시도하면 같은 토큰이라, 테이블 설정 {@code non_replicated_deduplication_window}(migration 007)가
 *       켜져 있을 때 ClickHouse가 이미 들어간 블록을 버린다. 토큰은 Kafka 위치로 만들어야 한다: 같은 토큰이면 내용이
 *       달라도 버리므로 행 내용(identity)으로 만들면 재해석 결과를 잃는다.</li>
 * </ul>
 * written_rows는 관측용이다. 없거나 행 수와 달라도 성공 응답이면 성공으로 두고 계수만 한다(materialized view ·
 * INSERT 중복 제거로 통계가 입력 수와 다를 수 있다). 원인 예외 · 서버 메시지는 붙이지 않는다(입력 일부가 섞일 수 있다).
 */
@Component
@StoreRole
public class LogWriter implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(LogWriter.class);
    private static final DateTimeFormatter MICROS =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC);
    private static final DateTimeFormatter MILLIS =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS").withZone(ZoneOffset.UTC);

    static final String WRITTEN_ROWS_METER = "oht.store.insert.written.rows.anomaly";
    static final String BATCH_ROWS_METER = "oht.store.batch.rows";
    static final String INSERT_METER = "oht.store.insert";
    static final String FAILURE_TABLE = "log_failures";
    // EPHEMERAL columns are excluded from INSERT's implicit column list, even with JSONEachRow.
    private static final List<String> NORMAL_INSERT_COLUMNS = List.of("schema_version", "device_id", "source",
            "offset", "log_family", "log_type", "collected_at", "received_at", "event_time", "event_time_source",
            "level", "event_group", "event_name", "data_input", "parse_status", "parse_error", "raw_input", "shape");
    private static final List<String> FAILURE_INSERT_COLUMNS = List.of("schema_version", "device_id", "source",
            "offset", "log_family", "log_type", "collected_at", "received_at", "event_time", "event_time_source",
            "level", "event_group", "event_name", "data_json", "parse_status", "parse_error", "raw", "failure_reason");
    /** 종료할 때 작업 스레드가 끝나기를 기다리는 상한. 넘으면 기다리지 않고 client를 닫는다(작업 스레드는 daemon). */
    static final Duration CLOSE_WAIT = Duration.ofSeconds(5);

    private final Client client;
    private final ObjectWriter jsonWriter;
    private final StoreProperties.Clickhouse props;
    private final MeterRegistry meters;
    private final DistributionSummary batchRows;
    private final Timer insertOk;
    private final Timer insertFailed;
    /** 동시에 살아 있을 수 있는 시도 수(실행 · 대기 · 포기했지만 아직 풀리지 않은 것). */
    private final int capacity;
    private final Semaphore permits;
    private final ThreadPoolExecutor workers;
    private final Set<Attempt> outstanding = ConcurrentHashMap.newKeySet();
    /** 호출 스레드(consumer)별로 deadline을 넘겨 포기했지만 아직 풀리지 않은 시도. */
    private final ThreadLocal<Attempt> unreleased = new ThreadLocal<>();
    private final AtomicBoolean closed = new AtomicBoolean();

    @Autowired
    public LogWriter(@Qualifier(StoreWriterConfig.INSERT_CLIENT) Client client, ObjectMapper mapper,
                     StoreProperties props, PipelineProperties pipeline, MeterRegistry meters) {
        this(client, mapper, props, props.clickhouse().insertConcurrency() == null ? pipeline.concurrency()
                : Math.min(pipeline.concurrency(), props.clickhouse().insertConcurrency()), meters, daemonThreads());
    }

    /** consumer 1개 · 지표 없이 만든다(테스트 · 도구용). */
    public LogWriter(Client client, ObjectMapper mapper, StoreProperties props) {
        this(client, mapper, props, 1, new SimpleMeterRegistry(), daemonThreads());
    }

    LogWriter(Client client, ObjectMapper mapper, StoreProperties props, int concurrency, MeterRegistry meters,
              ThreadFactory threads) {
        if (concurrency < 1) {
            throw new IllegalArgumentException("concurrency must be >= 1");
        }
        this.client = client;
        this.jsonWriter = mapper.writer()
                .without(SerializationFeature.INDENT_OUTPUT)
                .without(StreamWriteFeature.AUTO_CLOSE_TARGET)
                .without(StreamWriteFeature.AUTO_CLOSE_CONTENT)
                .without(StreamWriteFeature.FLUSH_PASSED_TO_STREAM)
                .withRootValueSeparator("");
        this.props = props.clickhouse();
        this.meters = meters;
        // OPS-806: 시도당 행 수와 시도 전체 시간(거절 · 실패 포함). 결과 태그는 ok · failed 두 개뿐이다.
        this.batchRows = DistributionSummary.builder(BATCH_ROWS_METER).description("rows per INSERT attempt")
                .register(meters);
        this.insertOk = insertTimer(meters, "ok");
        this.insertFailed = insertTimer(meters, "failed");
        this.capacity = concurrency;
        this.permits = new Semaphore(concurrency, true);
        meters.gauge("oht.store.insert.capacity", capacity);
        meters.gauge("oht.store.insert.outstanding", outstanding, Set::size);
        meters.gauge("oht.store.insert.rowbinary", props.clickhouse().insertFormat()
                == StoreProperties.Clickhouse.InsertFormat.ROW_BINARY ? 1 : 0);
        // 작업 스레드 · 대기열 모두 저장 동시성 수. 입장 허가가 같은 수라 거절은 종료 뒤에만 난다. 대기열은 앞 작업을 끝낸
        // 스레드가 다음 작업을 받으러 돌아오기 전에 새 작업이 들어오는 순간을 받는다. 스레드는 첫 작업 때 만들고
        // 30초 쉬면 정리한다(시작할 때 스레드 · 접속 없음).
        this.workers = new ThreadPoolExecutor(concurrency, concurrency, 30, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(concurrency), threads, new ThreadPoolExecutor.AbortPolicy());
        this.workers.allowCoreThreadTimeOut(true);
    }

    private static Timer insertTimer(MeterRegistry meters, String result) {
        return Timer.builder(INSERT_METER).description("INSERT attempt duration including early rejection")
                .tag("result", result).register(meters);
    }

    private static ThreadFactory daemonThreads() {
        AtomicInteger seq = new AtomicInteger();
        return r -> {
            Thread t = new Thread(r, "oht-store-insert-" + seq.incrementAndGet());
            t.setDaemon(true);
            return t;
        };
    }

    /**
     * 배치를 INSERT하고 완전한 성공 응답과 응답 정리가 끝날 때까지 기다린다. 대기 상한은 {@code insert-timeout}(caller
     * deadline)이고 본문 직렬화 · 요청 · 응답 읽기 · 응답 정리를 모두 포함한다.
     *
     * <p>저장 client는 동기 실행이라 {@code client.insert}가 반환하기 전에 요청 · 응답 읽기를 모두 끝낸다. 그래서 이 일을
     * 전용 작업 스레드에서 하고 이 스레드는 deadline까지만 기다린다. deadline을 넘기거나 interrupt되면 {@link StoreException}을
     * 던지고 취소를 요청한다: 진행 중 HTTP 교환 끊기({@code cancelTransportRequest(query_id)}) · client Future 취소 · 작업
     * 스레드 interrupt(시작 전이면 작업 자체를 취소). 서버에서 이미 실행 중인 INSERT가 멈춘다는 보장은 없다(query_id로 관측).
     *
     * <p>자원 상한: 같은 호출 스레드의 앞선 시도가 아직 풀리지 않았으면 새 INSERT를 시작하지 않는다. 진입할 때마다 포기한
     * 모든 시도에 전송 취소를 다시 요청한다(첫 요청이 HTTP 교환 등록보다 먼저 가서 헛돈 경우도 다음 재시도에서 정리).
     * 전체 시도 수는 consumer 수를 넘지 않는다: 교체된 consumer가 남긴 시도도 셈에 들어가 풀릴 때까지 새 시도는 실패한다.
     */
    public void insertBatch(List<LogEvent> events) {
        insertBatch(events, null);
    }

    /**
     * {@link #insertBatch(List)}와 같고, {@code dedupToken}이 있으면 테이블별 {@code insert_deduplication_token}을 붙인다.
     * 같은 배치의 재시도에는 같은 토큰을 줘야 한다(STO-402). null이면 붙이지 않는다.
     */
    public void insertBatch(List<LogEvent> events, String dedupToken) {
        if (events.isEmpty()) {
            return;
        }
        batchRows.record(events.size());
        Timer.Sample sample = Timer.start(meters);
        boolean ok = false;
        try {
            insertNonEmpty(events, dedupToken);
            ok = true;
        } finally {
            sample.stop(ok ? insertOk : insertFailed);
        }
    }

    private void insertNonEmpty(List<LogEvent> events, String dedupToken) {
        long deadline = System.nanoTime() + props.insertTimeout().toNanos();
        if (closed.get()) {
            throw new StoreException("insert rejected: writer is closed");
        }
        outstanding.forEach(Attempt::recancel);
        Attempt previous = unreleased.get();
        if (previous != null) {
            if (!previous.released()) {
                throw new StoreException("previous insert attempt is still being released (queryId="
                        + previous.queryId + "); not starting another");
            }
            unreleased.remove();
        }
        acquirePermit(deadline);
        if (closed.get() || System.nanoTime() >= deadline) {
            permits.release();
            throw new StoreException("insert rejected: closed or deadline exceeded before starting");
        }
        Attempt attempt = new Attempt(events, insertSettings(), dedupToken);
        outstanding.add(attempt);
        try {
            workers.execute(attempt.task);
        } catch (RejectedExecutionException e) {
            attempt.abandon();
            throw new StoreException("insert rejected: worker unavailable (queryId=" + attempt.queryId + ")");
        }
        if (closed.get()) {
            // close()가 위 execute와 겹쳤다. close가 이 시도를 못 봤어도 여기서 취소한다.
            giveUp(attempt);
            throw new StoreException("insert rejected: writer is closed (queryId=" + attempt.queryId + ")");
        }
        await(attempt, deadline);
    }

    /** 소비자 스레드에서 기다리므로 별도 무제한 큐나 추가 배치 복사를 만들지 않는다. */
    private void acquirePermit(long deadline) {
        if (props.insertConcurrency() == null) {
            if (!permits.tryAcquire()) {
                throw new StoreException("insert capacity exhausted: " + capacity
                        + " attempt(s) still being released; not starting another");
            }
            return;
        }
        Timer.Sample waiting = Timer.start(meters);
        try {
            while (!closed.get()) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    throw new StoreException("insert timed out waiting for capacity; no new attempt started");
                }
                if (permits.tryAcquire(Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(100)),
                        TimeUnit.NANOSECONDS)) {
                    return;
                }
                outstanding.forEach(Attempt::recancel);
            }
            throw new StoreException("insert rejected: writer is closed while waiting for capacity");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new StoreException("insert interrupted while waiting for capacity; no new attempt started");
        } finally {
            waiting.stop(meters.timer("oht.store.insert.admission.wait"));
        }
    }

    private void await(Attempt attempt, long deadline) {
        String queryId = attempt.queryId;
        try {
            attempt.task.get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
        } catch (TimeoutException e) {
            giveUp(attempt);
            throw new StoreException("insert timed out after " + props.insertTimeout().toMillis()
                    + " ms; cancellation requested (queryId=" + queryId + ")");
        } catch (InterruptedException e) {
            giveUp(attempt);
            Thread.currentThread().interrupt();
            throw new StoreException("insert interrupted; cancellation requested (queryId=" + queryId + ")");
        } catch (CancellationException e) {
            // close()가 진행 중 시도를 취소했다(종료 중).
            giveUp(attempt);
            throw new StoreException("insert cancelled (queryId=" + queryId + ")");
        } catch (ExecutionException e) {
            throw new StoreException("insert failed: " + StoreException.describe(e.getCause())
                    + " (queryId=" + queryId + ")");
        } catch (RuntimeException e) {
            throw new StoreException("insert failed: " + StoreException.describe(e) + " (queryId=" + queryId + ")");
        }
    }

    private void giveUp(Attempt attempt) {
        attempt.abandon();
        if (!attempt.released()) {
            unreleased.set(attempt);
        }
    }

    /** 아직 풀리지 않은 시도 수(실행 · 대기 · 포기했지만 작업 스레드가 아직 붙잡고 있는 것). */
    int outstandingAttempts() {
        return outstanding.size();
    }

    int availablePermits() {
        return permits.availablePermits();
    }

    /** 지금까지 동시에 있었던 작업 스레드 수의 최댓값. */
    int largestWorkerCount() {
        return workers.getLargestPoolSize();
    }

    boolean workersTerminated() {
        return workers.isTerminated();
    }

    /**
     * 진행 중 시도를 모두 취소하고 작업 스레드를 정리한다. 저장 client를 닫기 전에 불린다(이 bean이 client에 의존하므로
     * Spring이 먼저 닫는다). 여러 번 불러도 된다. 작업 스레드는 {@link #CLOSE_WAIT}까지만 기다린다.
     */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        outstanding.forEach(Attempt::abandon);
        workers.shutdownNow();
        try {
            if (!workers.awaitTermination(CLOSE_WAIT.toMillis(), TimeUnit.MILLISECONDS)) {
                log.warn("ClickHouse insert workers did not stop within {} ms ({} attempt(s) still held)",
                        CLOSE_WAIT.toMillis(), outstanding.size());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * 배치 한 번. 작업 스레드에서 shape 검증 · 테이블별 요청 · 응답 확인 · 응답 정리까지 끝낸다. caller가 deadline으로
     * 포기한 뒤에 끝나도 응답은 여기서 닫힌다. 입장 허가는 정확히 한 번 돌려준다: 시작했으면 작업이 끝날 때,
     * 시작 전에 취소됐으면 취소할 때.
     */
    private final class Attempt implements Callable<Void> {

        private static final int QUEUED = 0;
        private static final int RUNNING = 1;
        private static final int FINISHED = 2;
        private static final int CANCELLED = 3;

        final String queryId;
        final FutureTask<Void> task = new FutureTask<>(this);
        private final List<LogEvent> events;
        private final InsertSettings settings;
        private final String dedupToken;
        private final AtomicInteger state = new AtomicInteger(QUEUED);
        private final AtomicBoolean permitReturned = new AtomicBoolean();
        private volatile boolean abandoned;
        private volatile CompletableFuture<InsertResponse> pending;
        private volatile String activeQueryId;

        Attempt(List<LogEvent> events, InsertSettings settings, String dedupToken) {
            this.events = events;
            this.settings = settings;
            this.dedupToken = dedupToken;
            this.queryId = settings.getQueryId();
            this.activeQueryId = queryId;
        }

        @Override
        public Void call() throws Exception {
            if (!state.compareAndSet(QUEUED, RUNNING)) {
                throw new CancellationException("abandoned before start");
            }
            try {
                List<PreparedLog> failures = new ArrayList<>();
                PreparedLog firstNormal = null;
                int firstNormalIndex = 0;
                for (; firstNormalIndex < events.size(); firstNormalIndex++) {
                    checkCancelled(() -> abandoned);
                    LogEvent event = events.get(firstNormalIndex);
                    checkCancelled(() -> abandoned);
                    LogBodyCodec.Encoded body = LogBodyCodec.encode(event);
                    PreparedLog row = new PreparedLog(event, body);
                    if (body.failureReason().isEmpty()) {
                        firstNormal = row;
                        break;
                    }
                    failures.add(row);
                }
                // Only prepare through the first normal row: all-failure batches never open an empty INSERT.
                // Subsequent normal shapes live for one output row, not for the entire batch/ACK lifetime.
                if (firstNormal != null) {
                    insertNormalRows(firstNormalIndex, firstNormal, failures);
                }
                if (!failures.isEmpty()) {
                    insertRows(failures, true, firstNormal == null ? settings : insertSettings());
                }
                return null;
            } finally {
                state.set(FINISHED);
                returnPermit();
                if (abandoned) {
                    log.warn("ClickHouse insert attempt released after the caller gave up (queryId={})", queryId);
                }
            }
        }

        private void insertNormalRows(int firstIndex, PreparedLog first, List<PreparedLog> failures) throws Exception {
            AtomicInteger written = new AtomicInteger();
            int initialFailures = failures.size();
            insertRequest(false, settings, output -> {
                // Keep the body callback repeatable without accumulating failure entries if invoked again.
                failures.subList(initialFailures, failures.size()).clear();
                written.set(0);
                RowSource source = new RowSource() {
                    private int index = firstIndex;

                    @Override
                    public PreparedLog next() throws IOException {
                        while (index < events.size()) {
                            checkCancelled(() -> abandoned);
                            PreparedLog row;
                            if (index == firstIndex) {
                                row = first;
                                index++;
                            } else {
                                LogEvent event = events.get(index++);
                                checkCancelled(() -> abandoned);
                                row = new PreparedLog(event, LogBodyCodec.encode(event));
                            }
                            if (row.body().failureReason().isEmpty()) {
                                written.incrementAndGet();
                                return row;
                            }
                            failures.add(row);
                        }
                        return null;
                    }
                };
                writeRows(source, output, () -> abandoned, false);
            }, written::get);
        }

        private void insertRows(List<PreparedLog> rows, boolean failure, InsertSettings requestSettings) throws Exception {
            insertRequest(failure, requestSettings, output -> {
                Iterator<PreparedLog> iterator = rows.iterator();
                writeRows(() -> iterator.hasNext() ? iterator.next() : null, output, () -> abandoned, failure);
            }, rows::size);
        }

        private void insertRequest(boolean failure, InsertSettings requestSettings, DataStreamWriter body,
                                   IntSupplier rowCount) throws Exception {
            checkCancelled(() -> abandoned);
            activeQueryId = requestSettings.getQueryId();
            checkCancelled(() -> abandoned);
            String table = failure ? FAILURE_TABLE : props.table();
            if (dedupToken != null) {
                // 테이블마다 다른 토큰: 한쪽만 들어간 시도를 다시 해도 들어간 쪽만 걸러진다. 실패 행만 있는 배치는
                // 정상 테이블용 settings를 다시 쓰므로 여기서 매번 덮어쓴다.
                requestSettings.serverSetting("insert_deduplication_token", dedupToken + ":" + table);
            }
            CompletableFuture<InsertResponse> p = client.insert(table,
                    failure ? FAILURE_INSERT_COLUMNS : NORMAL_INSERT_COLUMNS,
                    body, props.insertFormat() == StoreProperties.Clickhouse.InsertFormat.ROW_BINARY
                            ? ClickHouseFormat.RowBinary : ClickHouseFormat.JSONEachRow, requestSettings);
            pending = p;
            if (abandoned) {
                p.cancel(true);
            }
            InsertResponse response;
            try {
                response = p.get();
            } catch (ExecutionException e) {
                throw e.getCause() instanceof Exception cause ? cause : e;
            }
            OperationMetrics metrics;
            try (response) {
                metrics = response.getMetrics();
            }
            observeWrittenRows(metrics, rowCount.getAsInt(), activeQueryId);
            pending = null;
        }

        /** 취소 요청. 반복해도 된다. 서버 쪽 INSERT 중단은 보장하지 않는다. */
        void abandon() {
            abandoned = true;
            if (state.compareAndSet(QUEUED, CANCELLED)) {
                // 작업 스레드가 아직 받지 않았다: 실행되지 않게 하고 허가를 여기서 돌려준다.
                task.cancel(false);
                workers.remove(task);
                returnPermit();
                return;
            }
            recancel();
            CompletableFuture<InsertResponse> p = pending;
            if (p != null) {
                p.cancel(true);
            }
            task.cancel(true);
        }

        /** 포기한 시도가 아직 실행 중이면 전송 취소를 다시 요청한다. */
        void recancel() {
            if (!abandoned || state.get() != RUNNING) {
                return;
            }
            try {
                client.cancelTransportRequest(activeQueryId);
            } catch (RuntimeException e) {
                log.warn("ClickHouse insert cancellation request failed (queryId={}): {}", queryId,
                        StoreException.describe(e));
            }
        }

        boolean released() {
            return permitReturned.get();
        }

        private void returnPermit() {
            if (permitReturned.compareAndSet(false, true)) {
                outstanding.remove(this);
                permits.release();
            }
        }
    }

    InsertSettings insertSettings() {
        InsertSettings settings = new InsertSettings();
        settings.setQueryId("oht-store-" + UUID.randomUUID());
        // 비동기 insert(서버 버퍼링)를 쓰지 않는다: 응답이 오면 이미 테이블에 쓰인 상태여야 commit할 수 있다.
        settings.serverSetting("async_insert", "0");
        settings.serverSetting("input_format_allow_errors_num", "0");
        settings.serverSetting("input_format_allow_errors_ratio", "0");
        settings.serverSetting("input_format_skip_unknown_fields", "0");
        // STO-408: INSERT 블록 안의 ReplacingMergeTree 중복 정리를 끈다. 행마다 native JSON 전체를 복사하는 비용이
        // INSERT CPU의 대부분이었다. 같은 identity는 INSERT 사이 중복과 똑같이 병합과 FINAL 조회가 접는다.
        settings.serverSetting("optimize_on_insert", "0");
        // STO-408: INSERT part의 native JSON 동적 경로를 64개까지만 별도 파일로 둔다(나머지는 shared data).
        // 병합 결과 part의 같은 상한은 테이블 설정(003-insert-merge-memory.sql)이다.
        settings.serverSetting("max_dynamic_subcolumns_in_json_type_parsing", "64");
        return settings;
    }

    /** client-v2 0.10.0: 통계 헤더가 없으면 값이 -1이고, 지표 자체가 없으면 getWrittenRows()는 NPE다. 둘 다 missing. */
    private void observeWrittenRows(OperationMetrics metrics, int rows, String queryId) {
        Metric written = metrics == null ? null : metrics.getMetric(ServerMetrics.NUM_ROWS_WRITTEN);
        if (written == null || written.getLong() < 0) {
            meters.counter(WRITTEN_ROWS_METER, "check", "missing").increment();
            log.warn("ClickHouse insert succeeded without written_rows for batch of {} (queryId={})", rows, queryId);
        } else if (written.getLong() != rows) {
            meters.counter(WRITTEN_ROWS_METER, "check", "mismatch").increment();
            log.warn("ClickHouse insert succeeded with written_rows={} for batch of {} (queryId={})",
                    written.getLong(), rows, queryId);
        }
    }

    /**
     * 배치 전체/행별 byte[]나 ObjectNode를 만들지 않고 SDK 소유 스트림에 UTF-8 JSONEachRow를 쓴다.
     * 이벤트 목록은 배치가 끝날 때까지 유지하지만 직렬화 버퍼는 배치 크기와 함께 늘지 않는다.
     * generator만 닫아 버퍼를 반환하며 HTTP 스트림의 flush/close는 SDK에 맡긴다.
     */
    record PreparedLog(LogEvent event, LogBodyCodec.Encoded body) { }

    void writeJsonEachRow(List<PreparedLog> events, OutputStream output, BooleanSupplier cancelled, boolean failure)
            throws IOException {
        Iterator<PreparedLog> rows = events.iterator();
        writeJsonEachRow(() -> rows.hasNext() ? rows.next() : null, output, cancelled, failure);
    }

    @FunctionalInterface
    private interface RowSource {
        PreparedLog next() throws IOException;
    }

    private void writeRows(RowSource rows, OutputStream output, BooleanSupplier cancelled, boolean failure)
            throws IOException {
        if (props.insertFormat() == StoreProperties.Clickhouse.InsertFormat.ROW_BINARY) {
            writeRowBinary(rows, output, cancelled, failure);
        } else {
            writeJsonEachRow(rows, output, cancelled, failure);
        }
    }

    private void writeRowBinary(RowSource rows, OutputStream output, BooleanSupplier cancelled, boolean failure)
            throws IOException {
        RowBinaryOutput binary = new RowBinaryOutput(output, cancelled);
        PreparedLog prepared;
        while ((prepared = rows.next()) != null) {
            checkCancelled(cancelled);
            LogEvent e = prepared.event();
            // Exactly NORMAL_INSERT_COLUMNS / FAILURE_INSERT_COLUMNS order; computed JSON and indexes
            // are still produced by the same DDL. Normal raw_input/data_input are not persisted.
            binary.uint8(e.schemaVersion());
            binary.string(e.deviceId());
            binary.string(e.source());
            binary.offset(e.offset());
            binary.string(e.logFamily());
            binary.string(e.logType());
            binary.dateTime64(e.collectedAt(), 6);
            binary.dateTime64(e.receivedAt(), 3);
            binary.dateTime64(e.eventTime(), 3);
            binary.string(e.eventTimeSource());
            binary.string(e.level());
            binary.string(e.eventGroup());
            binary.string(e.eventName());
            binary.string(e.dataJson());
            binary.string(e.parseStatus());
            binary.string(e.parseError());
            binary.string(e.raw());
            binary.string(failure ? prepared.body().failureReason() : prepared.body().shape());
        }
        binary.finish();
    }

    private void writeJsonEachRow(RowSource rows, OutputStream output, BooleanSupplier cancelled, boolean failure)
            throws IOException {
        // 큰 raw 한 행을 쓰는 중에도 generator의 각 출력 청크마다 취소를 확인한다.
        OutputStream guarded = new OutputStream() {
            private boolean failed;

            private void check() throws IOException {
                if (failed) {
                    throw new IOException("insert output already failed");
                }
                checkCancelled(cancelled);
            }

            @Override
            public void write(int value) throws IOException {
                check();
                try {
                    output.write(value);
                } catch (IOException | RuntimeException e) {
                    failed = true;
                    throw e;
                }
            }

            @Override
            public void write(byte[] bytes, int offset, int length) throws IOException {
                check();
                try {
                    output.write(bytes, offset, length);
                } catch (IOException | RuntimeException e) {
                    failed = true;
                    throw e;
                }
            }
        };
        try (JsonGenerator json = jsonWriter.createGenerator(guarded)) {
            PreparedLog prepared;
            while ((prepared = rows.next()) != null) {
                checkCancelled(cancelled);
                LogEvent e = prepared.event();
                json.writeStartObject();
                json.writeNumberProperty("schema_version", e.schemaVersion());
                json.writeStringProperty("device_id", e.deviceId());
                json.writeStringProperty("source", e.source());
                json.writeNumberProperty("offset", e.offset());
                json.writeStringProperty("log_family", e.logFamily());
                json.writeStringProperty("log_type", e.logType());
                json.writeStringProperty("collected_at", MICROS.format(e.collectedAt()));
                json.writeStringProperty("received_at", MILLIS.format(e.receivedAt()));
                json.writeStringProperty("event_time", MILLIS.format(e.eventTime()));
                json.writeStringProperty("event_time_source", e.eventTimeSource());
                json.writeStringProperty("level", e.level());
                json.writeStringProperty("event_group", e.eventGroup());
                json.writeStringProperty("event_name", e.eventName());
                json.writeStringProperty(failure ? "data_json" : "data_input", e.dataJson());
                json.writeStringProperty("parse_status", e.parseStatus());
                json.writeStringProperty("parse_error", e.parseError());
                if (failure) {
                    json.writeStringProperty("raw", e.raw());
                    json.writeStringProperty("failure_reason", prepared.body().failureReason());
                } else {
                    json.writeStringProperty("raw_input", e.raw());
                    json.writeStringProperty("shape", prepared.body().shape());
                }
                json.writeEndObject();
                json.writeRaw('\n');
            }
            checkCancelled(cancelled);
        }
    }

    private static void checkCancelled(BooleanSupplier cancelled) throws InterruptedIOException {
        if (cancelled.getAsBoolean() || Thread.currentThread().isInterrupted()) {
            throw new InterruptedIOException("insert output cancelled");
        }
    }
}
