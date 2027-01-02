#!/usr/bin/env bash
# Tags: no-fasttest, zookeeper, no-replicated-database, no-random-detach
# Tag no-fasttest: the `S3Queue` engine is not built in the fast test.
# Tag zookeeper: `S3Queue` keeps its state in Keeper.
# Tag no-replicated-database: the data can be inserted on a different node.
# Tag no-random-detach: each polling query can reattach the `S3Queue` tables, which restarts their consumers and
#   resets their entries in `system.s3queue_metadata_cache` that the test samples

# The background consumer of an `S3Queue` table runs the schema query of `format_schema_source = 'query'` as the
# definer of the table, like `Kafka` does (see `05996_kafka_sql_security_definer_format_schema_query`). The format
# settings of an `S3Queue` table are built from its `SETTINGS` at creation, so the definer has to be attached to them.
# Without a definer the consumer has no user, and the schema query is refused.

set -e

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}"
u="u_${CLICKHOUSE_DATABASE}"
S3_PATH="test/${CLICKHOUSE_DATABASE}_s3queue_schema_query"
KEEPER_PATH="/clickhouse/${CLICKHOUSE_DATABASE}/s3queue_schema_query"

# The schema is cached on disk by the hash of the schema query, so the query has to be unique per run.
message="M_${CLICKHOUSE_DATABASE}"
schema="syntax = \"proto3\"; message ${message} { int64 id = 1; string name = 2; }"
schema_query="SELECT schema FROM ${db}.pb_schemas WHERE name = ''${message}''"

cleanup()
{
    local exit_code=$?
    trap - EXIT
    set +e
    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS mv_definer SYNC;
        DROP TABLE IF EXISTS mv_invoker SYNC;
        DROP TABLE IF EXISTS q_definer SYNC;
        DROP TABLE IF EXISTS q_invoker SYNC;
        DROP USER IF EXISTS ${u}_reader;
    "
    exit $exit_code
}
trap cleanup EXIT

function upload()
{
    $CLICKHOUSE_CLIENT -q "
        INSERT INTO FUNCTION s3(s3_conn, url = 'http://localhost:11111/${S3_PATH}/$1', format = 'ProtobufSingle',
            structure = 'id Int64, name String')
        SELECT 1, 'a'
        SETTINGS s3_truncate_on_insert = 1, format_schema_source = 'string', format_schema = '${schema}',
            format_schema_message_name = '${message}'
    "
}

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE pb_schemas (name String, schema String) ENGINE = MergeTree ORDER BY name;
    INSERT INTO pb_schemas VALUES ('${message}', '${schema}');
    CREATE USER ${u}_reader;
    GRANT SELECT ON ${db}.pb_schemas TO ${u}_reader;
    CREATE TABLE dst_definer (id Int64, name String) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE dst_invoker (id Int64, name String) ENGINE = MergeTree ORDER BY id;
"

upload definer/data.bin
upload invoker/data.bin

for kind in definer invoker; do
    if [ "$kind" = "definer" ]; then security="DEFINER = ${u}_reader SQL SECURITY DEFINER"; else security="SQL SECURITY INVOKER"; fi
    $CLICKHOUSE_CLIENT --send_logs_level=error -q "
        CREATE TABLE q_${kind} (id Int64, name String)
        ENGINE = S3Queue('http://localhost:11111/${S3_PATH}/${kind}/*.bin', 'ProtobufSingle')
        SETTINGS
            keeper_path = '${KEEPER_PATH}/${kind}',
            mode = 'unordered',
            after_processing = 'keep',
            loading_retries = 0,
            format_schema_source = 'query',
            format_schema = '${schema_query}',
            format_schema_message_name = '${message}'
        ${security};
        CREATE MATERIALIZED VIEW mv_${kind} TO dst_${kind} AS SELECT id, name FROM q_${kind};
    "
done

# The file of the definer is processed, the one of the invoker is refused. A refused file can be retried and go back to
# `Processing`, so its state is sampled once, at the moment both conditions hold, instead of being queried again later.
state=""
for _ in $(seq 1 600); do
    state=$($CLICKHOUSE_CLIENT -q "
        SELECT
            countIf(position(zookeeper_path, '${KEEPER_PATH}/definer') > 0 AND status = 'Processed') AS definer_processed,
            countIf(position(zookeeper_path, '${KEEPER_PATH}/invoker') > 0
                AND (status = 'Failed' OR exception LIKE '%on behalf of a user%')) AS invoker_refused
        FROM system.s3queue_metadata_cache
        WHERE zookeeper_path LIKE '%${KEEPER_PATH}/%'")
    [ "$state" = "$(printf '1\t1')" ] && break
    sleep 0.5
done

echo "-- the definer runs the schema query"
$CLICKHOUSE_CLIENT -q "SELECT id, name FROM dst_definer ORDER BY id"

echo "-- without a definer the consumer has no user"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM dst_invoker"
echo "$state"
