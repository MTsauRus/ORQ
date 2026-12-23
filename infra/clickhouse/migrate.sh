#!/bin/sh
# STO-401: init SQL을 새/기존 볼륨에 명시적으로 적용한다. 한 번에 한 프로세스만 실행한다.
set -eu

ch() {
    clickhouse-client --async_insert=0 --host "${CLICKHOUSE_HOST:-clickhouse}" \
        --user "${CLICKHOUSE_USER:-oht}" --password "${CLICKHOUSE_PASSWORD:?password required}" "$@"
}

ch --multiquery --query "
CREATE DATABASE IF NOT EXISTS oht;
CREATE TABLE IF NOT EXISTS oht.schema_migrations
(
    name String,
    checksum String,
    applied_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree ORDER BY name;"

for file in /migrations/sql/*.sql; do
    [ -f "$file" ] || { echo 'No SQL migrations found' >&2; exit 1; }
    name=$(basename "$file")
    checksum=$(sha256sum "$file" | cut -d ' ' -f 1)
    previous=$(ch --param_name="$name" --query \
        'SELECT checksum FROM oht.schema_migrations FINAL WHERE name = {name:String} FORMAT TSV')
    if [ -n "$previous" ]; then
        [ "$previous" = "$checksum" ] || {
            echo "Previously applied migration changed: $name. Add a new migration instead." >&2
            exit 1
        }
        echo "Already applied: $name"
        continue
    fi
    ch --multiquery --queries-file "$file"
    if [ "$name" = '001-oht-logs.sql' ]; then
        ch --multiquery --queries-file /migrations/validate-baseline.sql
    fi
    ch --param_name="$name" --param_checksum="$checksum" --query \
        'INSERT INTO oht.schema_migrations (name, checksum) SELECT {name:String}, {checksum:String}'
    echo "Applied: $name"
done
