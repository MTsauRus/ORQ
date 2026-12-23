package ssafy.a508.logcollector.device;

import java.time.Clock;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import ssafy.a508.logcollector.cache.QueryCache;
import ssafy.a508.logcollector.live.LiveHub;
import ssafy.a508.logcollector.role.ApiRole;
import ssafy.a508.logcollector.store.DeviceStatusReader;

/**
 * DSH-505 장비 상태 구성(api · all 역할). 실시간 허브는 실시간 기능이 꺼져도 빈으로 남는다(출처 DISABLED).
 * DSH-530 결과 캐시는 같은 역할의 공용 조회 캐시({@link QueryCache})를 쓴다.
 */
@Configuration(proxyBeanMethods = false)
@ApiRole
@EnableConfigurationProperties(DeviceProperties.class)
class DeviceConfig {

    @Bean
    DeviceStatusService deviceStatusService(LiveHub hub, DeviceStatusReader reader, DeviceProperties props, Clock clock,
                                            QueryCache cache) {
        return new DeviceStatusService(hub, reader, props, clock, cache);
    }
}
