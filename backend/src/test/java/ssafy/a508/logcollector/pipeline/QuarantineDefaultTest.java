package ssafy.a508.logcollector.pipeline;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;

import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.core.io.ClassPathResource;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.TestPropertySource;

/**
 * 격리는 기본으로 켜져 있다(2026-10-26 담당자 결정). 기본값 두 곳(@DefaultValue · application.yaml)은 파일에서 직접 읽어
 * 개발자 환경 변수 · backend/.env에 흔들리지 않게 보고, 역할별 빈 구성은 켜짐을 고정해 본다(브로커 없이, RoleContextTest와 같은 설정).
 */
class QuarantineDefaultTest {

    @Test
    @DisplayName("설정이 하나도 없으면 켜짐(@DefaultValue)")
    void 설정_없음() {
        PipelineProperties props = new Binder(new MapConfigurationPropertySource(Map.of()))
                .bindOrCreate("oht.pipeline", PipelineProperties.class);
        assertThat(props.quarantine().enabled()).isTrue();
        assertThat(props.quarantine().topic()).isEqualTo("oht.logs.quarantine.v1");
    }

    @Test
    @DisplayName("application.yaml도 켜짐")
    void application_yaml() throws Exception {
        var sources = new YamlPropertySourceLoader().load("application", new ClassPathResource("application.yaml"));
        assertThat(sources).anySatisfy(s ->
                assertThat(String.valueOf(s.getProperty("oht.pipeline.quarantine.enabled"))).isEqualTo("true"));
    }

    @SpringBootTest(properties = {
            "spring.kafka.listener.auto-startup=false",
            "spring.kafka.admin.auto-create=false",
            "oht.pipeline.monitor-interval=0s",
            "logging.level.org.apache.kafka=ERROR",
            "oht.pipeline.quarantine.enabled=true"})
    abstract static class Roles {
        @Autowired
        ApplicationContext context;
    }

    @Nested
    @DisplayName("기본 역할(all)")
    class All extends Roles {
        @Test
        @DisplayName("격리 발행기가 켜지고 격리 토픽 빈이 있다")
        void 통합() {
            assertThat(context.getBean(QuarantinePublisher.class).enabled()).isTrue();
            assertThat(context.containsBean("quarantineTopic")).isTrue();
        }
    }

    @Nested
    @ActiveProfiles({"store"})
    @DisplayName("store 역할")
    class Store extends Roles {
        @Test
        @DisplayName("격리 발행기가 켜지고 격리 토픽 빈이 있다")
        void 저장_역할() {
            assertThat(context.getBean(QuarantinePublisher.class).enabled()).isTrue();
            assertThat(context.containsBean("quarantineTopic")).isTrue();
        }
    }

    @Nested
    @ActiveProfiles({"ingest"})
    // 원 토픽 보존을 격리 보존(기본 30일)보다 길게: 격리를 쓰지 않는 수신 역할은 이 조합으로도 떠야 한다.
    @TestPropertySource(properties = "oht.pipeline.retention=60d")
    @DisplayName("ingest 역할")
    class Ingest extends Roles {
        @Test
        @DisplayName("격리를 쓰지 않으므로 격리 발행기도 격리 토픽 빈도 없다(원 토픽만 만든다). 원 토픽 보존 60일 > 격리 보존 30일이어도 뜬다")
        void 수신_역할() {
            assertThat(context.getBeansOfType(QuarantinePublisher.class)).isEmpty();
            assertThat(context.containsBean("quarantineTopic")).isFalse();
            assertThat(context.getBeansOfType(NewTopic.class)).hasSize(1);
        }
    }
}
