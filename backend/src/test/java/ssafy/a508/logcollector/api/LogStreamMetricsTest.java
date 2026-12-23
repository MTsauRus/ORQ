package ssafy.a508.logcollector.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.util.List;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import ssafy.a508.logcollector.store.LogContentSearchReader;
import ssafy.a508.logcollector.store.StoreException;

/** QA-916 SSE 연결 지표: 연결 수 · 상한 · 거절 수. */
class LogStreamMetricsTest {

    @Test
    @DisplayName("연결 수와 상한을 내보내고 상한을 넘은 연결은 거절 수로 센다. 끊기면 연결 수가 돌아온다")
    void 연결_지표() throws Exception {
        SimpleMeterRegistry meters = new SimpleMeterRegistry();
        LogContentSearchReader reader = mock(LogContentSearchReader.class);
        when(reader.recent(any(), any(), anyInt())).thenReturn(List.of());
        LogStreamController controller = new LogStreamController(reader, Clock.systemUTC(), meters);

        for (int i = 0; i < 4; i++) {
            controller.stream(null, null);
        }
        assertThat(meters.get("oht.sse.connections").gauge().value()).isEqualTo(4.0);
        assertThat(meters.get("oht.sse.connections.limit").gauge().value()).isEqualTo(4.0);
        assertThatThrownBy(() -> controller.stream(null, null)).isInstanceOf(StoreException.class);
        assertThat(meters.get("oht.sse.rejected").counter().count()).isEqualTo(1);

        controller.stop();
        long deadline = System.nanoTime() + 5_000_000_000L;
        while (meters.get("oht.sse.connections").gauge().value() > 0 && System.nanoTime() < deadline) {
            Thread.sleep(20);
        }
        assertThat(meters.get("oht.sse.connections").gauge().value()).isZero();
    }
}
