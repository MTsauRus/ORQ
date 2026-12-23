package ssafy.a508.logcollector.map;

import java.time.Clock;
import java.util.List;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import ssafy.a508.logcollector.role.ApiRole;

/** 레일 맵 제공(DSH-514). 조회 화면이 쓰므로 api · all 역할에서만 만든다. */
@Configuration(proxyBeanMethods = false)
@ApiRole
@EnableConfigurationProperties({MapProperties.class, Map3dProperties.class})
class MapConfig {

    // 현장 맵 형식이 늘면 변환기 빈을 하나 더 두고 oht.map.format으로 고른다.
    @Bean
    Smat2022Converter smat2022Converter() {
        return new Smat2022Converter();
    }

    @Bean
    MapService mapService(MapProperties props, List<MapConverter> converters, Clock clock) {
        MapConverter converter = converters.stream()
                .filter(c -> c.format().equals(props.format()))
                .findFirst()
                .orElseThrow(() -> new IllegalStateException("oht.map.format must be one of "
                        + converters.stream().map(MapConverter::format).toList()));
        return new MapService(props, converter, clock);
    }

    /** DSH-531 3D 견학 모드 맵(map3d.json). 지금 레일 맵과 맞는지 sha256 으로 확인한다 */
    @Bean
    Map3dService map3dService(Map3dProperties props, MapService maps, tools.jackson.databind.ObjectMapper mapper) {
        return new Map3dService(props, maps, mapper);
    }
}
