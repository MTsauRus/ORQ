package ssafy.a508.logcollector.store;

import org.springframework.boot.health.contributor.AbstractHealthIndicator;
import org.springframework.boot.health.contributor.Health;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import com.clickhouse.client.api.Client;

/** {@code /actuator/health}의 clickhouse 항목. 저장 대상 테이블이 실제로 읽히는지까지 본다. */
@Component("clickhouse")
@Profile({"store", "api", "all"})
class ClickHouseHealthIndicator extends AbstractHealthIndicator {

    private final Client client;
    private final StoreProperties.Clickhouse props;

    ClickHouseHealthIndicator(Client client, StoreProperties props) {
        this.client = client;
        this.props = props.clickhouse();
    }

    @Override
    protected void doHealthCheck(Health.Builder builder) {
        try {
            // FINAL 없이 센 물리 행 수(병합 전 중복 포함). 논리 건수는 /api/v1/logs/summary.
            long physical = client.queryAll("SELECT count() AS n FROM " + props.table()).getFirst().getLong("n");
            builder.up().withDetail("table", props.database() + "." + props.table())
                    .withDetail("physicalRows", physical);
        } catch (RuntimeException e) {
            builder.down().withDetail("error", StoreException.describe(e));
        }
    }
}
