package ssafy.a508.logcollector.ingest;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Duration;
import java.util.function.BooleanSupplier;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;

/**
 * BUF-302 완료 기준 "Kafka 불가 시 200 금지"를 실제 프로듀서(acks=all)로 확인한다. 입력은 합성.
 * 프로듀서 대기 시간은 테스트용으로 줄인다(운영값의 관계 max.block &lt; delivery.timeout &lt; publish-timeout은 같다).
 * ISR 부족은 {@link KafkaClusterAcceptanceTest}(브로커 3대, 기본 build 밖).
 */
@SpringBootTest(properties = {
        // 아무것도 듣지 않는 주소. 브로커가 꺼진 상태와 같다.
        "spring.kafka.bootstrap-servers=127.0.0.1:1",
        "spring.kafka.admin.auto-create=false",
        "spring.kafka.listener.auto-startup=false",
        "spring.kafka.producer.properties.max.block.ms=1000",
        "spring.kafka.producer.properties.request.timeout.ms=1000",
        "spring.kafka.producer.properties.delivery.timeout.ms=2000",
        "oht.ingest.publish-timeout=10s",
        "oht.pipeline.monitor-interval=0s"})
@DirtiesContext
@DisplayName("Kafka 없음")
class KafkaAcceptanceTest {

    @Autowired
    WebApplicationContext context;

    static String envelope(long offset) {
        return """
                {"device_id":"TEST-0001","source":"/logs/run-a/TEST-0001/SideLogger/SIDEA_20300101_00.jsonl",\
                "offset":%d,"collected_at":"2030-01-01T00:00:01Z","raw":"{\\"synthetic\\":1}"}
                """.formatted(offset);
    }

    static ResultActions ingest(WebApplicationContext context, long offset) throws Exception {
        MockMvc mvc = MockMvcBuilders.webAppContextSetup(context).build();
        return mvc.perform(post("/api/v1/logs").contentType(IngestController.NDJSON).content(envelope(offset)));
    }

    static void await(BooleanSupplier condition, String what) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting for " + what);
            }
            Thread.sleep(200);
        }
    }

    @Test
    @DisplayName("브로커에 닿지 않으면 503 KAFKA_UNAVAILABLE")
    void 거절() throws Exception {
        ingest(context, 0).andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.error").value("KAFKA_UNAVAILABLE"));
    }
}
