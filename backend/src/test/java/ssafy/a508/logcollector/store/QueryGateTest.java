package ssafy.a508.logcollector.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

/** QA-916 조회 동시 실행 상한: 거절 동작은 그대로 두고 사용량 · 거절 수만 내보낸다. */
class QueryGateTest {

    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();

    @Test
    @DisplayName("상한까지 받고 넘으면 바로 거절해 reader 라벨로 센다. 반납하면 다시 받는다")
    void 상한과_거절() {
        QueryGate gate = new QueryGate("documented", 2, meters);
        assertThat(meters.get("oht.query.inflight.limit").tag("reader", "documented").gauge().value()).isEqualTo(2.0);

        gate.acquire();
        gate.acquire();
        assertThat(meters.get("oht.query.inflight").tag("reader", "documented").gauge().value()).isEqualTo(2.0);
        assertThatThrownBy(gate::acquire).isInstanceOf(StoreException.class)
                .hasMessageContaining("search concurrency limit reached");
        assertThat(meters.get("oht.query.rejected").tag("reader", "documented").counter().count()).isEqualTo(1);

        gate.release();
        gate.acquire();
        assertThat(meters.get("oht.query.inflight").tag("reader", "documented").gauge().value()).isEqualTo(2.0);
        gate.release();
        gate.release();
        assertThat(meters.get("oht.query.inflight").tag("reader", "documented").gauge().value()).isZero();
    }
}
