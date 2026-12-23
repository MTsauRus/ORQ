package ssafy.a508.logcollector;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

// Kafka · ClickHouse 없이도 뜨는지 본다: 리스너 자동 시작 · 시작 시 토픽 생성 · 큐 상태 수집만 끈다.
@SpringBootTest(properties = {
        "spring.kafka.listener.auto-startup=false",
        "spring.kafka.admin.auto-create=false",
        "oht.pipeline.monitor-interval=0s"})
class LogCollectorApplicationTests {

    @Test
    @DisplayName("스프링 컨텍스트가 뜬다")
    void 컨텍스트_로딩() {
    }
}
