package ssafy.a508.logcollector.store;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import com.querydsl.sql.SQLQueryFactory;
import com.zaxxer.hikari.HikariDataSource;

import ssafy.a508.logcollector.role.ApiRole;
import ssafy.a508.logcollector.store.query.ClickHouseTemplates;
import ssafy.a508.logcollector.store.query.QLogs;

/**
 * 조회 전용 JDBC 연결과 QueryDSL. 저장 워커의 client-v2(HTTP)와 별개이며 api · all 역할에서만 만든다.
 * 접속 정보는 {@code oht.store.clickhouse}를 그대로 쓴다. 풀은 첫 조회 때 열려 DB가 없어도 컨텍스트는 뜬다.
 */
@Configuration(proxyBeanMethods = false)
@ApiRole
class QueryConfig {

    @Bean(destroyMethod = "close")
    QueryPool queryPool(StoreProperties props) {
        StoreProperties.Clickhouse ch = props.clickhouse();
        HikariDataSource ds = new HikariDataSource();
        ds.setPoolName("clickhouse-query");
        ds.setJdbcUrl("jdbc:clickhouse:" + ch.url() + "/" + ch.database());
        ds.setUsername(ch.user());
        ds.setPassword(ch.password());
        ds.setConnectionTimeout(5_000);
        return new QueryPool(ds);
    }

    @Bean
    SQLQueryFactory sqlQueryFactory(QueryPool queryPool) {
        return new SQLQueryFactory(new com.querydsl.sql.Configuration(new ClickHouseTemplates()), queryPool.dataSource());
    }

    @Bean
    QLogs logsTable(StoreProperties props) {
        return new QLogs("logs", props.clickhouse().database(), props.clickhouse().table());
    }

    /**
     * 풀을 DataSource 타입 Bean으로 내놓지 않는다. Spring의 JDBC 자동설정 모듈을 쓰지 않는데, devtools(bootRun)는
     * DataSource Bean이 하나 있으면 그 모듈의 DataSourceProperties를 찾다가 시작에 실패한다.
     */
    record QueryPool(HikariDataSource dataSource) implements AutoCloseable {
        @Override
        public void close() {
            dataSource.close();
        }
    }
}
