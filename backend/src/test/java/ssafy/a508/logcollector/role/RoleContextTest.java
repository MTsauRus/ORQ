package ssafy.a508.logcollector.role;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Clock;

import javax.sql.DataSource;

import com.clickhouse.client.api.Client;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;

import com.querydsl.sql.SQLQueryFactory;

import ssafy.a508.logcollector.api.ApiExceptionHandler;
import ssafy.a508.logcollector.cache.QueryCache;
import ssafy.a508.logcollector.api.LiveController;
import ssafy.a508.logcollector.api.LogQueryController;
import ssafy.a508.logcollector.live.LiveHub;
import ssafy.a508.logcollector.live.LiveKafkaSource;
import ssafy.a508.logcollector.ingest.AdmissionLimiter;
import ssafy.a508.logcollector.ingest.IngestController;
import ssafy.a508.logcollector.ingest.IngestProperties;
import ssafy.a508.logcollector.ingest.RequestBodyReader;
import ssafy.a508.logcollector.pipeline.LogBatchListener;
import ssafy.a508.logcollector.pipeline.PipelineStatus;
import ssafy.a508.logcollector.store.LogReader;
import ssafy.a508.logcollector.store.LogWriter;

/** 외부 서버 없이 역할의 실제 Bean 그래프와 HTTP 매핑을 확인한다. 연결 성공은 E2E에서 별도로 검사한다. */
@SpringBootTest(properties = {
        "spring.kafka.listener.auto-startup=false",
        "spring.kafka.admin.auto-create=false",
        // BUF-302 큐 상태 표본은 브로커가 없으면 오류만 남기므로 역할 그래프 검사에서는 끈다.
        "oht.pipeline.monitor-interval=0s",
        // DSH-516 라이브 소비자는 브로커가 없으면 재접속만 반복하므로 역할 그래프 검사에서는 끈다(Bean 등록 여부만 본다).
        "oht.live.enabled=false",
        "logging.level.org.apache.kafka=ERROR"})
class RoleContextTest {

    @Autowired WebApplicationContext defaultContext;

    @Test
    void 기본_all은_기존_세_역할을_함께_등록한다() {
        assertThat(defaultContext.getBeansOfType(IngestController.class)).hasSize(1);
        assertThat(defaultContext.getBeansOfType(LogBatchListener.class)).hasSize(1);
        assertThat(defaultContext.getBeansOfType(LogQueryController.class)).hasSize(1);
        assertThat(defaultContext.getBeansOfType(LiveController.class)).hasSize(1);
        assertThat(defaultContext.getBeansOfType(QueryCache.class)).hasSize(1);
        assertStoreAndQueryClients(defaultContext);
    }

    @Test
    void 기본_all의_유입_상한은_통합_JVM_기준값이다() {
        IngestProperties props = defaultContext.getBean(IngestProperties.class);
        assertThat(props.maxBodyBytes()).isEqualTo(8 * MIB);
        assertThat(props.maxInflatedBytes()).isEqualTo(8 * MIB);
        assertThat(props.maxConcurrentRequests()).isEqualTo(64);
        assertThat(props.maxInFlightBytes()).isEqualTo(64L * MIB);
        assertThat(defaultContext.getBeansOfType(AdmissionLimiter.class)).hasSize(1);
        assertThat(defaultContext.getBeansOfType(RequestBodyReader.class)).hasSize(1);
    }

    static final int MIB = 1024 * 1024;

    @Nested
    @ActiveProfiles({"ingest"})
    class Ingest {
        @Autowired WebApplicationContext context;

        @Test
        void 수신만_등록하고_조회와_저장은_등록하지_않는다() throws Exception {
            assertThat(context.getBeansOfType(IngestController.class)).hasSize(1);
            assertThat(context.getBeansOfType(KafkaTemplate.class)).hasSize(1);
            assertThat(context.getBeansOfType(Client.class)).isEmpty();
            assertThat(context.getBeansOfType(LogBatchListener.class)).isEmpty();
            assertThat(context.getBeansOfType(LogReader.class)).isEmpty();
            assertThat(context.getBeansOfType(LogWriter.class)).isEmpty();
            assertThat(context.getBeansOfType(LogQueryController.class)).isEmpty();
            assertThat(context.getBeansOfType(SQLQueryFactory.class)).isEmpty();
            assertThat(context.getBeansOfType(QueryCache.class)).isEmpty();
            assertThat(context.getBeansOfType(ApiExceptionHandler.class)).hasSize(1);
            var mvc = MockMvcBuilders.webAppContextSetup(context).build();
            mvc.perform(get("/api/v1/logs")).andExpect(status().isMethodNotAllowed());
            mvc.perform(post("/api/v1/logs").contentType("application/x-ndjson").content(""))
                    .andExpect(status().isBadRequest()).andExpect(jsonPath("$.error").value("EMPTY_BODY"));
        }

        @Test
        void ingest_역할은_동시_64개와_대기_64_MiB를_쓴다() {
            IngestProperties props = context.getBean(IngestProperties.class);
            assertThat(props.maxInFlightBytes()).isEqualTo(64L * MIB);
            assertThat(props.maxInflatedBytes()).isEqualTo(8 * MIB);
            assertThat(props.maxConcurrentRequests()).isEqualTo(64);
            assertThat(context.getBeansOfType(AdmissionLimiter.class)).hasSize(1);
            assertThat(context.getBeansOfType(RequestBodyReader.class)).hasSize(1);
            RequestBodyReader reader = context.getBean(RequestBodyReader.class);
            assertThat(reader.decoderFor(null).tag()).isEqualTo("identity");
            assertThat(reader.decoderFor("x-gzip").tag()).isEqualTo("gzip");
        }
    }

    @Nested
    @ActiveProfiles({"store"})
    class Store {
        @Autowired WebApplicationContext context;

        @Test
        void 소비와_저장만_등록하고_공통_Clock을_사용한다() throws Exception {
            assertThat(context.getBeansOfType(IngestController.class)).isEmpty();
            assertThat(context.getBeansOfType(LogQueryController.class)).isEmpty();
            assertThat(context.getBeansOfType(LogReader.class)).isEmpty();
            assertThat(context.getBeansOfType(SQLQueryFactory.class)).isEmpty();
            assertThat(context.getBeansOfType(LogWriter.class)).hasSize(1);
            assertThat(context.getBeansOfType(PipelineStatus.class)).hasSize(1);
            assertThat(context.getBeansOfType(Clock.class)).hasSize(1);
            assertThat(context.getBeansOfType(AdmissionLimiter.class)).isEmpty();
            assertThat(context.getBeansOfType(QueryCache.class)).isEmpty();
            assertThat(context.getBean(KafkaListenerEndpointRegistry.class)
                    .getListenerContainer(LogBatchListener.LISTENER_ID)).isNotNull();
            assertStoreAndQueryClients(context);
            MockMvcBuilders.webAppContextSetup(context).build().perform(get("/api/v1/logs"))
                    .andExpect(status().isNotFound());
        }
    }

    @Nested
    @ActiveProfiles({"api"})
    class Api {
        @Autowired WebApplicationContext context;

        @Test
        void 조회만_등록하고_Kafka_자동설정을_제외한다() throws Exception {
            assertThat(context.getBeansOfType(LogReader.class)).hasSize(1);
            assertThat(context.getBeansOfType(Client.class)).hasSize(1);
            assertThat(context.containsBean("storeInsertClient")).isFalse();
            assertThat(ReflectionTestUtils.getField(context.getBean(LogReader.class), "client"))
                    .isSameAs(context.getBean("clickHouseClient"));
            assertThat(context.getBeansOfType(SQLQueryFactory.class)).hasSize(1);
            // DataSource Bean이 있으면 devtools(bootRun)가 없는 JDBC 자동설정 클래스를 찾다가 시작에 실패한다.
            assertThat(context.getBeansOfType(DataSource.class)).isEmpty();
            assertThat(context.getBeansOfType(IngestController.class)).isEmpty();
            assertThat(context.getBeansOfType(LogWriter.class)).isEmpty();
            assertThat(context.getBeansOfType(KafkaTemplate.class)).isEmpty();
            assertThat(context.getBeansOfType(KafkaAdmin.class)).isEmpty();
            assertThat(context.getBeansOfType(LogBatchListener.class)).isEmpty();
            assertThat(context.getBeansOfType(AdmissionLimiter.class)).isEmpty();
            // DSH-516: 라이브 허브 · 소비자 · 엔드포인트는 api 역할에 있다(소비자는 Kafka 자동 구성과 무관하게 직접 붙는다).
            assertThat(context.getBeansOfType(LiveHub.class)).hasSize(1);
            assertThat(context.getBeansOfType(LiveKafkaSource.class)).hasSize(1);
            assertThat(context.getBeansOfType(LiveController.class)).hasSize(1);
            // DSH-530 조회 캐시는 조회 역할에만 있다
            assertThat(context.getBeansOfType(QueryCache.class)).hasSize(1);
            var mvc = MockMvcBuilders.webAppContextSetup(context).build();
            mvc.perform(get("/api/v1/logs")).andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.error").value("INVALID_QUERY"));
            mvc.perform(get("/api/v1/live/snapshot")).andExpect(status().isServiceUnavailable())
                    .andExpect(jsonPath("$.error").value("LIVE_UNAVAILABLE"));
            mvc.perform(post("/api/v1/logs").contentType("application/x-ndjson"))
                    .andExpect(status().isMethodNotAllowed());
        }
    }

    @Nested
    @ActiveProfiles({"store","api"})
    class StoreApi {
        @Autowired WebApplicationContext context;

        @Test
        void 조합_역할은_Kafka와_조회_둘_다_유지한다() {
            assertCombined(context);
        }
    }

    @Nested
    @ActiveProfiles({"api","store"})
    class ApiStore {
        @Autowired WebApplicationContext context;

        @Test
        void 조합_순서가_바뀌어도_동일하다() {
            assertCombined(context);
        }
    }

    static void assertCombined(WebApplicationContext context) {
        assertThat(context.getBeansOfType(KafkaTemplate.class)).hasSize(1);
        assertThat(context.getBeansOfType(LogBatchListener.class)).hasSize(1);
        assertThat(context.getBeansOfType(LogQueryController.class)).hasSize(1);
        assertThat(context.getBeansOfType(IngestController.class)).isEmpty();
        assertThat(context.getEnvironment().getProperty("management.endpoint.health.group.readiness.include"))
                .isEqualTo("readinessState,pipeline,clickhouse");
        assertStoreAndQueryClients(context);
        assertThat(ReflectionTestUtils.getField(context.getBean(LogReader.class), "client"))
                .isSameAs(context.getBean("clickHouseClient"));
    }

    /**
     * SRV-212: 저장 역할에는 Client가 둘이다. LogWriter만 저장 전용 client(이름 지정 주입)를 받고, 이름 없이 받는 곳(health ·
     * 조회)은 기존 clickHouseClient를 그대로 받는다.
     */
    static void assertStoreAndQueryClients(WebApplicationContext context) {
        Object query = context.getBean("clickHouseClient");
        Object insert = context.getBean("storeInsertClient");
        assertThat(context.getBeansOfType(Client.class)).hasSize(2);
        assertThat(insert).isNotSameAs(query);
        assertThat(context.getBean(Client.class)).isSameAs(query);
        assertThat(ReflectionTestUtils.getField(context.getBean(LogWriter.class), "client")).isSameAs(insert);
        assertThat(ReflectionTestUtils.getField(context.getBean("clickhouse"), "client")).isSameAs(query);
    }

    @Test
    void 역할_없는_환경_프로파일은_시작을_거절한다() {
        new ApplicationContextRunner().withUserConfiguration(CommonConfig.class)
                .withInitializer(c -> c.getEnvironment().setActiveProfiles("stroe"))
                .run(c -> assertThat(c.getStartupFailure()).hasRootCauseMessage(
                        "Set an execution profile: all, ingest, store or api "
                                + "(environment profiles must include an execution profile)"));
    }
}
