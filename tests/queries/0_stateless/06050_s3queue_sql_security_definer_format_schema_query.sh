#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, zookeeper
# Tag no-fasttest: depends on S3 and Protobuf
# Tag no-replicated-database: users are not replicated, so the definers exist on one replica only
# Tag zookeeper: S3Queue keeps its state in Keeper

# The background consumer of an S3Queue table runs the schema query of `format_schema_source = 'query'`
# as the definer of the table. A file whose schema query is refused is not committed, so the consumer
# reads it again after the definer changes.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}"
u="u_${CLICKHOUSE_DATABASE}"
path="${CLICKHOUSE_DATABASE}/06050"

# The schema is cached on disk by the hash of the schema query, so the query has to be unique per run.
message="M_${CLICKHOUSE_DATABASE}"
schema="syntax = \"proto3\"; message ${message} { int64 id = 1; string name = 2; }"
schema_query="SELECT schema FROM ${db}.pb_schemas WHERE name = ''${message}''"

cleanup()
{
    for t in mv queue dst pb_schemas; do
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS $t SYNC" 2>/dev/null
    done
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${u}_reader, ${u}_noreader" 2>/dev/null
}
trap cleanup EXIT

start=$($CLICKHOUSE_CLIENT -q "SELECT toUnixTimestamp64Micro(now64(6))")

# Waits until the consumer of the queue logs an error containing all the given texts.
wait_for_error()
{
    local condition="1"
    for text in "$@"; do
        condition="$condition AND position(message, '$text') > 0"
    done
    local found=0
    for _ in $(seq 1 120); do
        $CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS text_log"
        # `event_date` is in the server time zone, and the session one is randomized.
        found=$($CLICKHOUSE_CLIENT -q "
            SELECT count() > 0 FROM system.text_log
            WHERE event_date >= yesterday()
              AND event_time_microseconds >= fromUnixTimestamp64Micro($start)
              AND logger_name = 'StorageS3Queue (${db}.queue)'
              AND $condition")
        [ "$found" = "1" ] && break
        sleep 0.5
    done
    echo "$found"
}

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE pb_schemas (name String, schema String) ENGINE = MergeTree ORDER BY name;
    INSERT INTO pb_schemas VALUES ('${message}', '${schema}');
    CREATE USER ${u}_reader, ${u}_noreader;
    GRANT SELECT ON ${db}.pb_schemas TO ${u}_reader;

    INSERT INTO FUNCTION s3(s3_conn, filename = '${path}/data.pb', format = 'Protobuf')
    SETTINGS format_schema_source = 'string', format_schema = '${schema}', format_schema_message_name = '${message}',
             s3_truncate_on_insert = 1
    SELECT number + 1 AS id, toString(number + 1) AS name FROM numbers(3);

    CREATE TABLE dst (id Int64, name String) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE queue (id Int64, name String) ENGINE = S3Queue(s3_conn, filename = '${path}/*.pb', format = 'Protobuf')
    SETTINGS mode = 'unordered', keeper_path = '/clickhouse/${db}/${CLICKHOUSE_TEST_UNIQUE_NAME}', processing_threads_num = 1,
             polling_min_timeout_ms = 100, polling_max_timeout_ms = 1000,
             format_schema_source = 'query', format_schema = '${schema_query}', format_schema_message_name = '${message}';
    CREATE MATERIALIZED VIEW mv TO dst AS SELECT id, name FROM queue;
"

echo "-- no definer: the consumer has no user"
wait_for_error "can only be executed on behalf of a user"

echo "-- the definer is access-checked"
$CLICKHOUSE_CLIENT -q "ALTER TABLE queue MODIFY SQL SECURITY DEFINER DEFINER = ${u}_noreader"
wait_for_error "${u}_noreader: Not enough privileges" "pb_schemas"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM dst"

echo "-- the definer can read the schema"
$CLICKHOUSE_CLIENT -q "ALTER TABLE queue MODIFY SQL SECURITY DEFINER DEFINER = ${u}_reader"
for _ in $(seq 1 120); do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM dst")" -ge 3 ] && break
    sleep 0.5
done
$CLICKHOUSE_CLIENT -q "SELECT id, name FROM dst ORDER BY id"
