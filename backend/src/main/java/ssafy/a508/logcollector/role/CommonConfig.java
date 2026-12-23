package ssafy.a508.logcollector.role;

import java.time.Clock;

import org.springframework.beans.factory.InitializingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;

/** 실행 역할과 환경 프로파일을 함께 쓸 수 있지만, 실행 역할이 없는 서버는 허용하지 않는다. */
@Configuration(proxyBeanMethods = false)
public class CommonConfig implements InitializingBean {

    private final Environment environment;

    public CommonConfig(Environment environment) {
        this.environment = environment;
    }

    @Override
    public void afterPropertiesSet() {
        if (!environment.acceptsProfiles(Profiles.of("all | ingest | store | api"))) {
            throw new IllegalStateException("Set an execution profile: all, ingest, store or api "
                    + "(environment profiles must include an execution profile)");
        }
    }

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }
}
