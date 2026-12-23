package ssafy.a508.logcollector.ingest;

import java.io.IOException;
import java.io.InputStream;
import java.time.Clock;
import java.time.Instant;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;

import jakarta.servlet.http.HttpServletRequest;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

import io.micrometer.core.instrument.MeterRegistry;

import ssafy.a508.logcollector.pipeline.LogEvent;
import ssafy.a508.logcollector.role.IngestRole;

/**
 * {@code POST /api/v1/logs} — Fluent Bit HTTP 출력(json_lines)을 받는다.
 *
 * <ol>
 *   <li>인코딩(identity · gzip)으로 본문 해석 구현체를 고르고 선언된 길이를 본문 읽기 전에 확인한다. 아니면 415 · 413.</li>
 *   <li>유입 상한 자리를 잡는다. 없으면 503 INGEST_BUSY(SRV-201).</li>
 *   <li>body를 읽고(gzip이면 해제) 모든 envelope를 먼저 검증한다. 틀리면 Kafka에 아무것도 보내지 않고 4xx.
 *       읽는 도중 대기 바이트 상한을 넘으면 503 INGEST_BUSY.</li>
 *   <li>각 원문을 해석해(형식이 틀려도 INVALID로 유지) Kafka에 보낸다.</li>
 *   <li>모든 발행 ACK가 오면 200 {@code {"accepted":N}}. ClickHouse 상태와는 무관하다.</li>
 * </ol>
 *
 * 유입 상한 자리와 바이트는 응답이 정해질 때까지(ACK 대기 포함) 잡고 있다가 반납한다.
 */
@RestController
@IngestRole
public class IngestController {

    public static final String NDJSON = "application/x-ndjson";
    private static final Logger log = LoggerFactory.getLogger(IngestController.class);

    private final RequestBodyReader bodyReader;
    private final AdmissionLimiter limiter;
    private final EnvelopeReader envelopeReader;
    private final LogEventFactory eventFactory;
    private final LogPublisher publisher;
    private final MeterRegistry meters;
    private final Clock clock;

    public IngestController(RequestBodyReader bodyReader, AdmissionLimiter limiter, EnvelopeReader envelopeReader,
                            LogEventFactory eventFactory, LogPublisher publisher, MeterRegistry meters, Clock clock) {
        this.bodyReader = bodyReader;
        this.limiter = limiter;
        this.envelopeReader = envelopeReader;
        this.eventFactory = eventFactory;
        this.publisher = publisher;
        this.meters = meters;
        this.clock = clock;
    }

    @PostMapping(path = "/api/v1/logs", consumes = NDJSON, produces = "application/json")
    public IngestResponse ingest(HttpServletRequest request) throws IOException {
        Instant receivedAt = clock.instant();
        try {
            RequestBodyDecoder decoder = bodyReader.decoderFor(request.getHeader("Content-Encoding"));
            bodyReader.checkDeclaredLength(request.getContentLengthLong());
            try (AdmissionLimiter.Permit permit = limiter.acquire()) {
                // 메서드 경계를 벗어나면 큰 body byte[] 참조는 남지 않는다. 모든 envelope의
                // 4xx 검증을 마친 뒤에만 event 생성과 Kafka 발행을 시작한다.
                ValidatedRequest validated = readValidated(request, decoder, permit);
                PendingEvents events = new PendingEvents(validated.envelopes(), eventFactory, receivedAt);
                publisher.publishAll(events);

                meters.counter("oht.ingest.requests", "result", "accepted").increment();
                meters.counter("oht.ingest.records", "parse_status", "VALID").increment(events.size - events.invalid);
                meters.counter("oht.ingest.records", "parse_status", "INVALID").increment(events.invalid);
                meters.summary("oht.ingest.body.bytes", "encoding", decoder.tag()).record(validated.wireBytes());
                meters.summary("oht.ingest.inflated.bytes", "encoding", decoder.tag()).record(validated.inflatedBytes());
                return new IngestResponse(events.size);
            }
        } catch (IngestRejectedException e) {
            meters.counter("oht.ingest.requests", "result", rejectedResult(e)).increment();
            log.warn("ingest rejected status={} code={} reason={}", e.status().value(), e.code(), e.getMessage());
            throw e;
        } catch (IngestBusyException e) {
            // 과부하 때 요청마다 찍히므로 경고 대신 디버그. 건수는 메트릭으로 본다.
            meters.counter("oht.ingest.requests", "result", "rejected_busy").increment();
            log.debug("ingest busy: {}", e.getMessage());
            throw e;
        } catch (LogPublisher.PublishFailedException e) {
            meters.counter("oht.ingest.requests", "result", "kafka_unavailable").increment();
            log.warn("ingest not acknowledged by Kafka: {}", e.getMessage());
            throw e;
        }
    }

    /** 빈 본문은 버려지는 레코드가 없다(발생기 preflight가 일부러 보낸다). 묶음을 버리는 4xx와 나눠 세어 유실 신호를 띄우지 않는다. */
    private static String rejectedResult(IngestRejectedException e) {
        return "EMPTY_BODY".equals(e.code()) ? "empty_body" : "rejected_" + e.status().value();
    }

    private ValidatedRequest readValidated(HttpServletRequest request, RequestBodyDecoder decoder,
                                           AdmissionLimiter.Permit permit) throws IOException {
        RequestBodyReader.Body body;
        try (InputStream in = request.getInputStream()) {
            body = bodyReader.read(in, decoder, permit::ensure);
        }
        return new ValidatedRequest(envelopeReader.read(body.bytes()), body.wireBytes(), body.bytes().length);
    }

    private record ValidatedRequest(List<LogEnvelope> envelopes, long wireBytes, int inflatedBytes) { }

    /** 검증 완료 봉투의 소유권을 받아 1회만 소비한다. 이미 발행한 원문은 리스트에서 해제한다. */
    static final class PendingEvents implements Iterable<LogEvent>, Iterator<LogEvent> {
        private final List<LogEnvelope> envelopes;
        private final LogEventFactory factory;
        private final Instant receivedAt;
        private final int size;
        private int index;
        private int invalid;

        PendingEvents(List<LogEnvelope> envelopes, LogEventFactory factory, Instant receivedAt) {
            this.envelopes = envelopes;
            this.factory = factory;
            this.receivedAt = receivedAt;
            this.size = envelopes.size();
        }

        @Override public Iterator<LogEvent> iterator() { return this; }
        @Override public boolean hasNext() { return index < size; }
        @Override public LogEvent next() {
            if (!hasNext()) throw new NoSuchElementException();
            LogEnvelope envelope = envelopes.set(index++, null);
            LogEvent event = factory.create(envelope, receivedAt);
            if (!"VALID".equals(event.parseStatus())) invalid++;
            return event;
        }
    }

    public record IngestResponse(int accepted) {
    }
}
