#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-llvm-coverage, no-random-detach
# Tag no-fasttest: Kafka is not available in fast tests
# Tag no-replicated-database: the test uses a single-partition topic, and multiple replicas compete for partition assignment
# Tag no-llvm-coverage: Kafka consumer is too slow under coverage instrumentation, consumer group rebalancing times out
# Tag no-random-detach: each query of the test reattaches the `Kafka` tables and so creates new consumers, and the
#   messages are not consumed while the test waits for them

# The background consumer of a Kafka table runs the schema query of `format_schema_source = 'query'`
# as the definer of the table, and a query run by a user runs it as that user. The definer has no grants besides
# the schema table: parsing `ProtobufSingle` needs none, and the materialized views and INSERTs run as without it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

KAFKA_TOPIC=$(echo "${CLICKHOUSE_TEST_UNIQUE_NAME}" | tr '_' '-')
KAFKA_BROKER="127.0.0.1:9092"
db="${CLICKHOUSE_DATABASE}"
u="u_${CLICKHOUSE_DATABASE}"
nc="nc_${CLICKHOUSE_DATABASE}"
group="${CLICKHOUSE_TEST_UNIQUE_NAME}_group"

# The schema is cached on disk by the hash of the schema query, so the query has to be unique per run.
message="M_${CLICKHOUSE_DATABASE}"
schema="syntax = \"proto3\"; message ${message} { int64 id = 1; string name = 2; }"
schema_query="SELECT schema FROM ${db}.pb_schemas WHERE name = ''${message}''"
consumer_settings="format_schema_source = 'query', format_schema = '${schema_query}', format_schema_message_name = '${message}', kafka_max_block_size = 100"

cleanup()
{
    local exit_code=$?

    trap - EXIT INT TERM
    set +e

    for t in mv mv2 k k2 k_direct k_prod dst dst2 producer pb_schemas; do
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS $t SYNC" 2>/dev/null
    done
    $CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION IF EXISTS ${nc}" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP SETTINGS PROFILE IF EXISTS ${u}_profile" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${u}_reader, ${u}_noreader, ${u}_low, ${u}_clamp" 2>/dev/null
    timeout 10 rpk topic delete $KAFKA_TOPIC --brokers $KAFKA_BROKER > /dev/null 2>&1
    timeout 10 rpk topic delete ${KAFKA_TOPIC}-p --brokers $KAFKA_BROKER > /dev/null 2>&1

    exit $exit_code
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Waits until a consumer of the table has an exception containing all the given texts.
wait_for_exception()
{
    local table=$1
    shift
    local condition="1"
    for text in "$@"; do
        condition="$condition AND position(x, '$text') > 0"
    done
    for _ in $(seq 1 120); do
        found=$($CLICKHOUSE_CLIENT -q "
            SELECT count() > 0 FROM system.kafka_consumers
            WHERE database = currentDatabase() AND table = '$table' AND arrayExists(x -> $condition, exceptions.text)")
        [ "$found" = "1" ] && break
        sleep 1
    done
    echo "$found"
}

wait_for_rows()
{
    for _ in $(seq 1 120); do
        [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM $1")" -ge "$2" ] && break
        sleep 1
    done
    $CLICKHOUSE_CLIENT -q "SELECT id, name FROM $1 ORDER BY id"
}

rpk topic create $KAFKA_TOPIC -p 1 --brokers $KAFKA_BROKER > /dev/null 2>&1 && echo "Created topic."

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE pb_schemas (name String, schema String) ENGINE = MergeTree ORDER BY name;
    INSERT INTO pb_schemas VALUES ('${message}', '${schema}');
    CREATE USER ${u}_reader, ${u}_noreader, ${u}_low;
    GRANT SELECT ON ${db}.pb_schemas TO ${u}_reader;

    CREATE TABLE producer (id Int64, name String) ENGINE = Kafka
    SETTINGS kafka_broker_list = '$KAFKA_BROKER', kafka_topic_list = '$KAFKA_TOPIC', kafka_group_name = '${group}_producer',
             kafka_format = 'ProtobufSingle', format_schema_source = 'string', format_schema = '${schema}',
             format_schema_message_name = '${message}';
"

# --send_logs_level=error: suppress librdkafka's "sasl.kerberos.kinit.cmd configuration parameter is ignored" warning
$CLICKHOUSE_CLIENT --send_logs_level=error -q "INSERT INTO producer VALUES (1, 'a'), (2, 'b'), (3, 'c')"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE dst (id Int64, name String) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE dst2 (id Int64, name String) ENGINE = MergeTree ORDER BY id;
"

# Offsets in Keeper, created with the definer.
$CLICKHOUSE_CLIENT --allow_kafka_offsets_storage_in_keeper 1 -q "
    CREATE TABLE k2 (id Int64, name String) ENGINE = Kafka
    SETTINGS kafka_broker_list = '$KAFKA_BROKER', kafka_topic_list = '$KAFKA_TOPIC', kafka_group_name = '${group}_k2',
             kafka_format = 'ProtobufSingle', ${consumer_settings},
             kafka_keeper_path = '/clickhouse/${db}/${CLICKHOUSE_TEST_UNIQUE_NAME}', kafka_replica_name = 'r1'
    DEFINER = ${u}_reader SQL SECURITY DEFINER;
    CREATE MATERIALIZED VIEW mv2 TO dst2 AS SELECT id, name FROM k2;
"

# An existing table without a definer, whose named collection holds the consumer group only: a table with a definer
# can't take its source or format from the collection. Its schema is a `kafka_schema`, so a `format_schema` the
# collection sets later wins over it.
$CLICKHOUSE_CLIENT -q "
    CREATE NAMED COLLECTION ${nc} AS kafka_group_name = '${group}_k';
    CREATE TABLE k (id Int64, name String) ENGINE = Kafka(${nc})
    SETTINGS kafka_broker_list = '$KAFKA_BROKER', kafka_topic_list = '$KAFKA_TOPIC', kafka_format = 'ProtobufSingle',
             format_schema_source = 'query', kafka_schema = '${schema_query}', format_schema_message_name = '${message}',
             kafka_max_block_size = 100;
    CREATE MATERIALIZED VIEW mv TO dst AS SELECT id, name FROM k;
"

echo "-- no definer: the consumer has no user"
wait_for_exception k "can only be executed on behalf of a user"

echo "-- the definer is access-checked"
$CLICKHOUSE_CLIENT -q "ALTER TABLE k MODIFY SQL SECURITY DEFINER DEFINER = ${u}_noreader"
wait_for_exception k "${u}_noreader: Not enough privileges" "pb_schemas"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM dst"

echo "-- the definer can read the schema"
$CLICKHOUSE_CLIENT -q "ALTER TABLE k MODIFY SQL SECURITY DEFINER DEFINER = ${u}_reader"
wait_for_rows dst 3

echo "-- offsets in Keeper"
wait_for_rows dst2 3

echo "-- a query run by a user runs the schema query as that user"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE k_direct (id Int64, name String) ENGINE = Kafka
    SETTINGS kafka_broker_list = '$KAFKA_BROKER', kafka_topic_list = '$KAFKA_TOPIC', kafka_group_name = '${group}_direct',
             kafka_format = 'ProtobufSingle', ${consumer_settings}
    DEFINER = ${u}_reader SQL SECURITY DEFINER;
    GRANT SELECT ON ${db}.k_direct TO ${u}_low;
"
denied=0
for _ in $(seq 1 30); do
    out=$($CLICKHOUSE_CLIENT --user "${u}_low" -q "SELECT * FROM k_direct SETTINGS stream_like_engine_allow_direct_select = 1" 2>&1)
    if [[ "$out" == *"${u}_low: Not enough privileges"* && "$out" == *"pb_schemas"* ]]; then denied=1; break; fi
    sleep 1
done
echo "$denied"

echo "-- the named collection sets the schema: the definer is not used"
$CLICKHOUSE_CLIENT -q "ALTER NAMED COLLECTION ${nc} SET format_schema = '${schema_query}'"
$CLICKHOUSE_CLIENT -q "DETACH TABLE k PERMANENTLY"
$CLICKHOUSE_CLIENT -q "ATTACH TABLE k"
$CLICKHOUSE_CLIENT --send_logs_level=error -q "INSERT INTO producer VALUES (4, 'd')"
wait_for_exception k "can only be executed on behalf of a user"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM dst"

echo "-- an INSERT into the table runs as the inserting user, not as the definer"
rpk topic create ${KAFKA_TOPIC}-p -p 1 --brokers $KAFKA_BROKER > /dev/null 2>&1 && echo "Created topic."
$CLICKHOUSE_CLIENT -q "
    CREATE USER ${u}_clamp;
    CREATE SETTINGS PROFILE ${u}_profile SETTINGS output_format_json_quote_64bit_integers = 0 CONST TO ${u}_clamp;
    CREATE TABLE k_prod (x UInt64) ENGINE = Kafka
    SETTINGS kafka_broker_list = '$KAFKA_BROKER', kafka_topic_list = '${KAFKA_TOPIC}-p', kafka_group_name = '${group}_p',
             kafka_format = 'JSONEachRow'
    DEFINER = ${u}_clamp SQL SECURITY DEFINER;
"
$CLICKHOUSE_CLIENT --send_logs_level=error -q "INSERT INTO k_prod SETTINGS output_format_json_quote_64bit_integers = 1 VALUES (1)"
timeout 60 rpk topic consume ${KAFKA_TOPIC}-p --brokers $KAFKA_BROKER -n 1 -o start -f '%v'
