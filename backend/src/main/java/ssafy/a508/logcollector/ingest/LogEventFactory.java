package ssafy.a508.logcollector.ingest;

import java.time.Instant;

import ssafy.a508.logcollector.ingest.NormalizedLineParser.ParsedLine;
import ssafy.a508.logcollector.pipeline.LogEvent;

/** envelope + 원문 해석 결과 + 경로 분류를 Kafka 메시지 하나로 합친다. */
public class LogEventFactory {

    private final NormalizedLineParser parser;

    public LogEventFactory(NormalizedLineParser parser) {
        this.parser = parser;
    }

    public LogEvent create(LogEnvelope envelope, Instant receivedAt) {
        ParsedLine parsed = parser.parse(envelope.raw());
        SourcePath.Classification c = SourcePath.classify(envelope.source());
        boolean fromRaw = parsed.eventTime() != null;
        return new LogEvent(
                LogEvent.SCHEMA_VERSION,
                envelope.deviceId(),
                envelope.source(),
                envelope.offset(),
                c.family(),
                c.type(),
                envelope.collectedAt(),
                receivedAt,
                fromRaw ? parsed.eventTime() : envelope.collectedAt(),
                fromRaw ? LogEvent.TIME_FROM_RAW : LogEvent.TIME_FROM_COLLECTED_AT,
                parsed.level(),
                parsed.group(),
                parsed.name(),
                parsed.dataJson(),
                parsed.status().name(),
                parsed.parseError(),
                envelope.raw());
    }
}
