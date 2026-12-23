package ssafy.a508.logcollector.device;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import ssafy.a508.logcollector.live.LiveHub;
import ssafy.a508.logcollector.live.LiveState;
import ssafy.a508.logcollector.live.LiveUnavailableException;
import ssafy.a508.logcollector.store.DeviceStatusReader;
import ssafy.a508.logcollector.store.StoreException;

class DeviceStatusServiceTest {

    static final long NOW = 1_900_000_000_000L;

    LiveHub hub;
    DeviceStatusReader reader;
    MutableClock clock;
    DeviceStatusService service;

    @BeforeEach
    void setUp() {
        hub = mock(LiveHub.class);
        reader = mock(DeviceStatusReader.class);
        clock = new MutableClock(NOW);
        service = new DeviceStatusService(hub, reader, DeviceStatusJudgeTest.PROPS, clock);
        when(hub.receipts(anyLong())).thenReturn(new LiveHub.Receipts(LiveHub.Source.READY, NOW, List.of(
                new LiveState.Receipt("OHT-0002", NOW - 500, NOW - 700),
                new LiveState.Receipt("OHT-0001", NOW - 400, NOW - 600))));
        when(reader.latest(any())).thenReturn(Map.of(
                "OHT-0001", new DeviceStatusReader.Latest(NOW - 900, NOW - 800, NOW - 1_000, "WARN"),
                "OHT-0009", new DeviceStatusReader.Latest(NOW - 200_000, NOW - 199_000, NOW - 200_100)));
        when(reader.errors(any())).thenReturn(Map.of("OHT-0002", 4L, "OHT-0077", 1L));
    }

    @Test
    @DisplayName("실시간 · 저장 · 오류 쪽 장비를 모두 합친다(한쪽에만 있는 장비 포함), 창은 지금 기준")
    void 합치기() {
        DeviceStatusJudge.Report r = service.report();

        // OHT-0077 은 오류 줄만 있고 수신 기록이 없어 뺀다(DSH-524)
        assertThat(r.devices()).extracting(DeviceStatusJudge.Device::deviceId)
                .containsExactly("OHT-0001", "OHT-0002", "OHT-0009");
        assertThat(r.devices()).extracting(DeviceStatusJudge.Device::status).containsExactly(
                DeviceStatusJudge.Status.RECEIVING, DeviceStatusJudge.Status.ERROR, DeviceStatusJudge.Status.SILENT);
        assertThat(r.devices().get(1).errors()).isEqualTo(4);
        // DSH-524 최신 로그 상태: 저장 창의 마지막 줄 레벨을 그대로 넘긴다(저장에 없는 장비는 null)
        assertThat(r.devices()).extracting(DeviceStatusJudge.Device::lastLevel).containsExactly("WARN", null, null);
        verify(reader).latest(Instant.ofEpochMilli(NOW).minus(Duration.ofMinutes(5)));
        verify(reader).errors(Instant.ofEpochMilli(NOW).minus(Duration.ofMinutes(15)));
    }

    @Test
    @DisplayName("DSH-524 관제 상태: 실시간의 MAIN 상태와 30분 창 안 알람 발생만 세어 판정에 넘긴다")
    void 관제_상태_입력() {
        long window = Duration.ofMinutes(30).toMillis();
        when(hub.receipts(anyLong())).thenReturn(new LiveHub.Receipts(LiveHub.Source.READY, NOW, List.of(
                new LiveState.Receipt("OHT-0001", NOW - 400, NOW - 600, "READY", NOW - 60_000,
                        List.of(NOW - window - 1, NOW - window, NOW - 1_000)),
                new LiveState.Receipt("OHT-0002", NOW - 500, NOW - 700, "STOP", NOW - 2_000, List.of(NOW - 2_000)))));

        DeviceStatusJudge.Report r = service.report();

        assertThat(r.devices().get(0).deviceId()).isEqualTo("OHT-0001");
        assertThat(r.devices().get(0).health()).as("창 밖 하나는 빼고 2회 = 반복 알람").isEqualTo(DeviceStatusJudge.Health.CAUTION);
        assertThat(r.devices().get(0).mainState()).isEqualTo("READY");
        assertThat(r.devices().get(1).health()).isEqualTo(DeviceStatusJudge.Health.ABNORMAL);
        assertThat(r.devices().get(1).healthReason()).isEqualTo("alarm-stop");
        assertThat(r.devices().get(2).health()).as("실시간에 없는 무수신 장비").isEqualTo(DeviceStatusJudge.Health.ABNORMAL);
        assertThat(r.devices()).as("수신 기록 없는 OHT-0077 은 빠진다").hasSize(3);
    }

    @Test
    @DisplayName("캐시: 2초 안에 다시 부르면 DB를 다시 읽지 않고, 지나면 새로 읽는다")
    void 캐시() {
        DeviceStatusJudge.Report first = service.report();
        clock.ms += 1_999;
        assertThat(service.report()).isSameAs(first);
        verify(reader, times(1)).latest(any());

        clock.ms += 1;
        assertThat(service.report()).isNotSameAs(first);
        verify(reader, times(2)).latest(any());
        verify(hub, times(2)).receipts(anyLong());
    }

    @Test
    @DisplayName("실시간 허브를 읽지 못해도 API는 살아 있고 저장 기준으로 판정한다")
    void 실시간_읽기_실패() {
        when(hub.receipts(anyLong())).thenThrow(new LiveUnavailableException(LiveUnavailableException.UNAVAILABLE, "boom", 2));
        DeviceStatusJudge.Report r = service.report();
        assertThat(r.liveFallback()).isTrue();
        assertThat(r.receiptSource()).isEqualTo("store");
        assertThat(r.devices()).extracting(DeviceStatusJudge.Device::deviceId)
                .as("저장에 수신 기록이 없는 장비(실시간에만 · 오류 줄만)는 뺀다").containsExactly("OHT-0001", "OHT-0009");
    }

    @Test
    @DisplayName("DB 실패: 2초 안에는 같은 실패를 돌려주고 DB를 다시 부르지 않으며, 지나면 다시 시도한다")
    void DB_실패_캐시() {
        RuntimeException down = new StoreException("store down");
        when(reader.latest(any())).thenThrow(down);
        assertThatThrownBy(service::report).isSameAs(down);
        clock.ms += 1_999;
        assertThatThrownBy(service::report).isSameAs(down);
        verify(reader, times(1)).latest(any());

        clock.ms += 1;
        assertThatThrownBy(service::report).isSameAs(down);
        verify(reader, times(2)).latest(any());
    }

    @Test
    @DisplayName("DB가 느리게 실패해도(5초 걸려 실패) 실패한 때부터 2초 동안 다시 부르지 않는다")
    void DB_느린_실패() {
        RuntimeException down = new StoreException("store timeout");
        when(reader.latest(any())).thenAnswer(inv -> {
            clock.ms += 5_000;
            throw down;
        });
        assertThatThrownBy(service::report).isSameAs(down);
        clock.ms += 1_000;
        assertThatThrownBy(service::report).isSameAs(down);
        verify(reader, times(1)).latest(any());
    }

    @Test
    @DisplayName("DSH-530 동시에 불러도(장비 상태 · 부품 상태) DB 조회는 한 번이고 모두 같은 시점을 받는다")
    void 동시_호출_single_flight() throws Exception {
        java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);
        Map<String, DeviceStatusReader.Latest> stored = Map.of(
                "OHT-0001", new DeviceStatusReader.Latest(NOW - 900, NOW - 800, NOW - 1_000, "WARN"));
        when(reader.latest(any())).thenAnswer(inv -> {
            if (!release.await(5, java.util.concurrent.TimeUnit.SECONDS)) {
                throw new IllegalStateException("latch timeout");
            }
            return stored;
        });
        java.util.concurrent.ExecutorService pool = java.util.concurrent.Executors.newFixedThreadPool(6);
        try {
            List<java.util.concurrent.Future<DeviceStatusJudge.Report>> reports = new java.util.ArrayList<>();
            List<java.util.concurrent.Future<PartStatusJudge.Result>> parts = new java.util.ArrayList<>();
            for (int i = 0; i < 3; i++) {
                reports.add(pool.submit(service::report));
                parts.add(pool.submit(() -> service.parts("OHT-0001")));
            }
            Thread.sleep(100); // 모두 진행 중인 조회를 기다리게
            release.countDown();
            DeviceStatusJudge.Report first = reports.get(0).get(5, java.util.concurrent.TimeUnit.SECONDS);
            for (var f : reports) {
                assertThat(f.get(5, java.util.concurrent.TimeUnit.SECONDS)).isSameAs(first);
            }
            for (var f : parts) {
                assertThat(f.get(5, java.util.concurrent.TimeUnit.SECONDS).asOf()).isEqualTo(first.asOf());
            }
        } finally {
            pool.shutdownNow();
        }
        verify(reader, times(1)).latest(any());
        verify(hub, times(1)).receipts(anyLong());
    }

    @Test
    @DisplayName("DSH-530 공용 캐시를 쓰면 키 devices|status 로 담고, StoreException 이 아닌 실패는 담지 않는다")
    void 공용_캐시() {
        io.micrometer.core.instrument.simple.SimpleMeterRegistry meters = new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
        ssafy.a508.logcollector.cache.InMemoryQueryCache shared = new ssafy.a508.logcollector.cache.InMemoryQueryCache(clock, 10, meters);
        DeviceStatusService svc = new DeviceStatusService(hub, reader, DeviceStatusJudgeTest.PROPS, clock, shared);

        IllegalStateException bug = new IllegalStateException("bug");
        when(reader.errors(any())).thenThrow(bug).thenReturn(Map.of());
        assertThatThrownBy(svc::report).isSameAs(bug);
        DeviceStatusJudge.Report r = svc.report();
        assertThat(svc.parts("OHT-0001").asOf()).isEqualTo(r.asOf());
        verify(reader, times(2)).errors(any());

        assertThat(meters.get("oht.cache.loads").tag("cache", "devices").tag("result", "failure").counter().count()).isEqualTo(1);
        assertThat(meters.get("oht.cache.loads").tag("cache", "devices").tag("result", "success").counter().count()).isEqualTo(1);
        assertThat(meters.get("oht.cache.requests").tag("cache", "devices").tag("result", "hit").counter().count()).isEqualTo(1);
        shared.invalidate(DeviceStatusService.CACHE_KEY);
        assertThat(svc.report()).isNotSameAs(r);
    }

    static final class MutableClock extends Clock {
        volatile long ms;

        MutableClock(long ms) {
            this.ms = ms;
        }

        @Override
        public ZoneOffset getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(java.time.ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return Instant.ofEpochMilli(ms);
        }
    }

    @Test
    @DisplayName("DSH-524 오류 비율: 실시간 허브에 창 30초를 넘겨 받은 줄 수 · ERROR 줄 수로 판정한다")
    void 오류_비율_입력() {
        when(hub.receipts(30_000L)).thenReturn(new LiveHub.Receipts(LiveHub.Source.READY, NOW, List.of(
                new LiveState.Receipt("OHT-0001", NOW - 400, NOW - 600, "DRIVING", NOW - 60_000, List.of(), 1_000, 5),
                new LiveState.Receipt("OHT-0002", NOW - 500, NOW - 700, "DRIVING", NOW - 60_000, List.of(), 1_000, 1))));

        DeviceStatusJudge.Report r = service.report();

        assertThat(r.devices().get(0).healthReason()).isEqualTo("error-rate");
        assertThat(r.devices().get(1).health()).isEqualTo(DeviceStatusJudge.Health.NORMAL);
        verify(hub).receipts(30_000L);
    }

    @Test
    @DisplayName("DSH-527 부품 상태: 장비 상태와 같은 캐시 시점의 실시간 기록으로 판정하고, 캐시가 지나면 둘 다 새로 읽는다")
    void 부품_상태() {
        when(hub.receipts(anyLong())).thenReturn(new LiveHub.Receipts(LiveHub.Source.READY, NOW, List.of(
                new LiveState.Receipt("OHT-0001", NOW - 400, NOW - 600, "STOP", NOW - 2_000, List.of(NOW - 2_000), 0, 0, false,
                        List.of(new ssafy.a508.logcollector.live.LiveAlarm("9007", NOW - 2_000, null))))));

        PartStatusJudge.Result r = service.parts("OHT-0001");
        assertThat(r.reason()).isNull();
        assertThat(r.parts()).filteredOn(p -> p.id().equals("gripper")).singleElement()
                .satisfies(p -> assertThat(p.state()).isEqualTo(PartStatusJudge.PartState.ERROR));
        assertThat(service.parts("OHT-0009").reason()).as("실시간에 없는 무수신 장비").isEqualTo("silent");
        assertThat(service.parts("NOPE").reason()).isEqualTo("inactive");
        verify(hub, times(1)).receipts(anyLong());

        when(hub.receipts(anyLong())).thenReturn(new LiveHub.Receipts(LiveHub.Source.READY, NOW, List.of(
                new LiveState.Receipt("OHT-0001", NOW - 400, NOW - 600, "READY", NOW - 1_000, List.of(NOW - 2_000), 0, 0, false,
                        List.of(new ssafy.a508.logcollector.live.LiveAlarm("9007", NOW - 2_000, NOW - 1_000))))));
        clock.ms += 2_000;
        assertThat(service.parts("OHT-0001").parts()).filteredOn(p -> p.id().equals("gripper")).singleElement()
                .satisfies(p -> assertThat(p.state()).isEqualTo(PartStatusJudge.PartState.WARN));
    }
}
