package ssafy.a508.logcollector.ingest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

/** SRV-201 유입 상한: 동시 요청 수 · 대기 바이트 · 반납. */
class AdmissionLimiterTest {

    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();

    @Test
    @DisplayName("동시 요청 N개까지 받고 N+1번째는 503 대상. 하나를 반납하면 다시 받는다")
    void 동시_요청() {
        AdmissionLimiter limiter = new AdmissionLimiter(3, 1000, meters);
        List<AdmissionLimiter.Permit> held = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            held.add(limiter.acquire());
        }
        assertThat(limiter.inFlightRequests()).isEqualTo(3);
        assertThatThrownBy(limiter::acquire).isInstanceOf(IngestBusyException.class)
                .hasMessageContaining("concurrent");

        held.getFirst().close();
        AdmissionLimiter.Permit again = limiter.acquire();
        assertThat(limiter.inFlightRequests()).isEqualTo(3);
        again.close();
        held.forEach(AdmissionLimiter.Permit::close);
        assertThat(limiter.inFlightRequests()).isZero();
    }

    @Test
    @DisplayName("요청들의 바이트 합이 상한을 넘으면 거절하고, 거절된 몫은 예약에 남기지 않는다")
    void 대기_바이트() {
        AdmissionLimiter limiter = new AdmissionLimiter(10, 1000, meters);
        AdmissionLimiter.Permit a = limiter.acquire();
        AdmissionLimiter.Permit b = limiter.acquire();
        a.ensure(600);
        b.ensure(300);
        assertThat(limiter.inFlightBytes()).isEqualTo(900);

        assertThatThrownBy(() -> b.ensure(500)).isInstanceOf(IngestBusyException.class)
                .hasMessageContaining("bytes");
        assertThat(limiter.inFlightBytes()).isEqualTo(900);
        assertThat(b.reserved()).isEqualTo(300);

        a.close();
        assertThat(limiter.inFlightBytes()).isEqualTo(300);
        b.ensure(1000);
        assertThat(limiter.inFlightBytes()).isEqualTo(1000);
        b.close();
        assertThat(limiter.inFlightBytes()).isZero();
    }

    @Test
    @DisplayName("ensure는 합계 기준이라 같은 값이나 작은 값을 다시 알려도 예약이 늘지 않는다")
    void 합계_기준() {
        AdmissionLimiter limiter = new AdmissionLimiter(1, 1000, meters);
        try (AdmissionLimiter.Permit p = limiter.acquire()) {
            p.ensure(100);
            p.ensure(100);
            p.ensure(50);
            p.ensure(250);
            assertThat(limiter.inFlightBytes()).isEqualTo(250);
        }
        assertThat(limiter.inFlightBytes()).isZero();
    }

    @Test
    @DisplayName("반납은 한 번만 반영된다(예외 경로에서 두 번 닫아도 자리가 늘지 않는다)")
    void 중복_반납() {
        AdmissionLimiter limiter = new AdmissionLimiter(1, 1000, meters);
        AdmissionLimiter.Permit p = limiter.acquire();
        p.ensure(400);
        p.close();
        p.close();
        p.ensure(900);
        assertThat(limiter.inFlightBytes()).isZero();
        assertThat(limiter.inFlightRequests()).isZero();
        AdmissionLimiter.Permit first = limiter.acquire();
        assertThatThrownBy(limiter::acquire).isInstanceOf(IngestBusyException.class);
        first.close();
        assertThat(limiter.inFlightRequests()).isZero();
    }

    @Test
    @DisplayName("게이지로 현재 자리 수와 예약 바이트를 내보낸다")
    void 게이지() {
        AdmissionLimiter limiter = new AdmissionLimiter(4, 1000, meters);
        try (AdmissionLimiter.Permit p = limiter.acquire()) {
            p.ensure(123);
            assertThat(meters.get("oht.ingest.inflight.requests").gauge().value()).isEqualTo(1.0);
            assertThat(meters.get("oht.ingest.inflight.bytes").gauge().value()).isEqualTo(123.0);
        }
        assertThat(meters.get("oht.ingest.inflight.requests").gauge().value()).isZero();
        assertThat(meters.get("oht.ingest.inflight.bytes").gauge().value()).isZero();
    }

    @Test
    @DisplayName("QA-916: 503을 어느 상한에서 냈는지 limit 라벨로 나눠 센다")
    void 거절_사유() {
        AdmissionLimiter limiter = new AdmissionLimiter(1, 1000, meters);
        assertThat(meters.get("oht.ingest.busy").tag("limit", "requests").counter().count()).isZero();
        assertThat(meters.get("oht.ingest.busy").tag("limit", "bytes").counter().count()).isZero();

        try (AdmissionLimiter.Permit p = limiter.acquire()) {
            assertThatThrownBy(limiter::acquire).isInstanceOf(IngestBusyException.class);
            assertThat(meters.get("oht.ingest.busy").tag("limit", "requests").counter().count()).isEqualTo(1);

            assertThatThrownBy(() -> p.ensure(1001)).isInstanceOf(IngestBusyException.class);
            assertThat(meters.get("oht.ingest.busy").tag("limit", "bytes").counter().count()).isEqualTo(1);
            assertThat(meters.get("oht.ingest.busy").tag("limit", "requests").counter().count()).isEqualTo(1);
        }
    }

    @Test
    @DisplayName("OPS-806: 설정 상한(동시 요청 수 · 바이트)을 게이지로 내보내고 사용량과 상관없이 그대로다")
    void 상한_게이지() {
        AdmissionLimiter limiter = new AdmissionLimiter(4, 67_108_864L, meters);
        assertThat(meters.get("oht.ingest.inflight.limit.requests").gauge().value()).isEqualTo(4.0);
        assertThat(meters.get("oht.ingest.inflight.limit.bytes").gauge().value()).isEqualTo(67_108_864.0);
        assertThat(meters.get("oht.ingest.inflight.limit.bytes").gauge().getId().getBaseUnit()).isEqualTo("bytes");
        try (AdmissionLimiter.Permit p = limiter.acquire()) {
            p.ensure(123);
            assertThat(meters.get("oht.ingest.inflight.limit.requests").gauge().value()).isEqualTo(4.0);
            assertThat(meters.get("oht.ingest.inflight.limit.bytes").gauge().value()).isEqualTo(67_108_864.0);
        }
    }
}
