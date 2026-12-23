package ssafy.a508.logcollector.store.query;

import java.time.Instant;

import com.querydsl.core.types.PathMetadataFactory;
import com.querydsl.core.types.dsl.DateTimePath;
import com.querydsl.core.types.dsl.NumberPath;
import com.querydsl.core.types.dsl.StringPath;
import com.querydsl.sql.ColumnMetadata;
import com.querydsl.sql.RelationalPathBase;

/**
 * {@code infra/clickhouse/init/001-oht-logs.sql}의 로그 테이블. 테이블이 하나라 생성기 없이 손으로 쓴다.
 * 스키마를 바꾸면 이 파일도 같이 고친다. DB · 테이블 이름은 설정({@code oht.store.clickhouse})을 따른다.
 */
public class QLogs extends RelationalPathBase<QLogs> {

    public final NumberPath<Integer> schemaVersion = createNumber("schemaVersion", Integer.class);
    public final StringPath deviceId = createString("deviceId");
    public final StringPath source = createString("source");
    /** UInt64. 파일 byte 위치라 2^63 안쪽이다. */
    public final NumberPath<Long> offset = createNumber("offset", Long.class);
    public final StringPath logFamily = createString("logFamily");
    public final StringPath logType = createString("logType");
    public final DateTimePath<Instant> collectedAt = createDateTime("collectedAt", Instant.class);
    public final DateTimePath<Instant> receivedAt = createDateTime("receivedAt", Instant.class);
    public final DateTimePath<Instant> eventTime = createDateTime("eventTime", Instant.class);
    public final StringPath eventTimeSource = createString("eventTimeSource");
    public final StringPath level = createString("level");
    public final StringPath eventGroup = createString("eventGroup");
    public final StringPath eventName = createString("eventName");
    public final StringPath dataJson = createString("dataJson");
    public final StringPath parseStatus = createString("parseStatus");
    public final StringPath parseError = createString("parseError");
    public final StringPath raw = createString("raw");
    public final DateTimePath<Instant> storedAt = createDateTime("storedAt", Instant.class);

    public QLogs(String alias, String database, String table) {
        super(QLogs.class, PathMetadataFactory.forVariable(alias), database, table);
        addMetadata(schemaVersion, ColumnMetadata.named("schema_version"));
        addMetadata(deviceId, ColumnMetadata.named("device_id"));
        addMetadata(source, ColumnMetadata.named("source"));
        addMetadata(offset, ColumnMetadata.named("offset"));
        addMetadata(logFamily, ColumnMetadata.named("log_family"));
        addMetadata(logType, ColumnMetadata.named("log_type"));
        addMetadata(collectedAt, ColumnMetadata.named("collected_at"));
        addMetadata(receivedAt, ColumnMetadata.named("received_at"));
        addMetadata(eventTime, ColumnMetadata.named("event_time"));
        addMetadata(eventTimeSource, ColumnMetadata.named("event_time_source"));
        addMetadata(level, ColumnMetadata.named("level"));
        addMetadata(eventGroup, ColumnMetadata.named("event_group"));
        addMetadata(eventName, ColumnMetadata.named("event_name"));
        addMetadata(dataJson, ColumnMetadata.named("data_json"));
        addMetadata(parseStatus, ColumnMetadata.named("parse_status"));
        addMetadata(parseError, ColumnMetadata.named("parse_error"));
        addMetadata(raw, ColumnMetadata.named("raw"));
        addMetadata(storedAt, ColumnMetadata.named("stored_at"));
    }
}
