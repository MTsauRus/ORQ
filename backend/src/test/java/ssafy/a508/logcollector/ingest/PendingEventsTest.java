package ssafy.a508.logcollector.ingest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import ssafy.a508.logcollector.pipeline.LogEvent;
import tools.jackson.databind.json.JsonMapper;

class PendingEventsTest {
    @Test
    @DisplayName("검증된 봉투를 소비할 때만 이벤트를 만들고 소비한 원문 참조는 즉시 해제한다")
    void lazy_single_pass_releases_consumed_envelopes() {
        Instant now = Instant.parse("2030-06-01T00:00:00Z");
        LogEnvelope first = new LogEnvelope("TEST-0001", "run/TEST-0001/MAIN_A/a.jsonl", 0, now,
                "{\"time\":\"2030-01-01T00:00:00Z\",\"lvl\":\"INFO\",\"grp\":\"SEQ\",\"ev\":\"PHASE_SHIFT\",\"data\":{}}");
        LogEnvelope second = new LogEnvelope("TEST-0001", first.source(), 100, now, "synthetic-invalid");
        List<LogEnvelope> envelopes = new ArrayList<>(List.of(first, second));
        LogEventFactory factory = spy(new LogEventFactory(new NormalizedLineParser(JsonMapper.builder().build())));
        IngestController.PendingEvents events = new IngestController.PendingEvents(envelopes, factory, now);

        assertThat(events.iterator()).isSameAs(events);
        assertThat(events.hasNext()).isTrue();
        verifyNoInteractions(factory);
        LogEvent valid = events.next();
        verify(factory).create(first, now);
        assertThat(valid.raw()).isEqualTo(first.raw());
        assertThat(valid.parseStatus()).isEqualTo("VALID");
        assertThat(envelopes).containsExactly(null, second);

        LogEvent invalid = events.next();
        assertThat(invalid.raw()).isEqualTo(second.raw());
        assertThat(invalid.parseStatus()).isEqualTo("INVALID");
        assertThat(envelopes).containsExactly(null, null);
        assertThat(events.iterator().hasNext()).isFalse();
        assertThatThrownBy(events::next).isInstanceOf(NoSuchElementException.class);
    }
}
