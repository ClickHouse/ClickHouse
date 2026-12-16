#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-llvm-coverage, no-random-detach
# Tag no-fasttest: Kafka is not available in fast tests
# Tag no-replicated-database: the test uses a single-partition topic, and multiple replicas compete for partition assignment
# Tag no-llvm-coverage: Kafka consumer is too slow under coverage instrumentation, consumer group rebalancing times out
# Tag no-random-detach: each polling query can reattach the `Kafka` tables, and every new consumer rejoins its group,
#   so the consumption may not finish before the polling ends

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

KAFKA_BROKER="127.0.0.1:9092"
KAFKA_BASE=$(echo "${CLICKHOUSE_TEST_UNIQUE_NAME}" | tr '_' '-')
KAFKA_TOPIC_JSON="${KAFKA_BASE}-json"
KAFKA_TOPIC_CSV="${KAFKA_BASE}-csv"
KAFKA_TOPIC_TSV="${KAFKA_BASE}-tsv"

cleanup()
{
    local exit_code=$?

    trap - EXIT INT TERM
    set +e

    for fmt in json csv tsv; do
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${CLICKHOUSE_TEST_UNIQUE_NAME}_${fmt}_mv" 2>/dev/null
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${CLICKHOUSE_TEST_UNIQUE_NAME}_${fmt}_dst" 2>/dev/null
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${CLICKHOUSE_TEST_UNIQUE_NAME}_${fmt}_kafka" 2>/dev/null
    done
    timeout 10 rpk topic delete $KAFKA_TOPIC_JSON --brokers $KAFKA_BROKER > /dev/null 2>&1
    timeout 10 rpk topic delete $KAFKA_TOPIC_CSV --brokers $KAFKA_BROKER > /dev/null 2>&1
    timeout 10 rpk topic delete $KAFKA_TOPIC_TSV --brokers $KAFKA_BROKER > /dev/null 2>&1

    exit $exit_code
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Test JSONEachRow format
rpk topic create $KAFKA_TOPIC_JSON -p 1 --brokers $KAFKA_BROKER > /dev/null 2>&1 && echo "Created topic."

for i in $(seq 1 3); do
    echo "{\"a\": $i, \"b\": \"json_$i\"}"
done | timeout 30 rpk topic produce $KAFKA_TOPIC_JSON --brokers $KAFKA_BROKER > /dev/null 2>&1

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE ${CLICKHOUSE_TEST_UNIQUE_NAME}_json_kafka (a UInt64, b String)
    ENGINE = Kafka
    SETTINGS kafka_broker_list = '$KAFKA_BROKER',
             kafka_topic_list = '$KAFKA_TOPIC_JSON',
             kafka_group_name = '${CLICKHOUSE_TEST_UNIQUE_NAME}_json_group',
             kafka_format = 'JSONEachRow',
             kafka_max_block_size = 100;
"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE ${CLICKHOUSE_TEST_UNIQUE_NAME}_json_dst (a UInt64, b String)
    ENGINE = MergeTree ORDER BY a;
"
$CLICKHOUSE_CLIENT -q "
    CREATE MATERIALIZED VIEW ${CLICKHOUSE_TEST_UNIQUE_NAME}_json_mv TO ${CLICKHOUSE_TEST_UNIQUE_NAME}_json_dst AS
    SELECT * FROM ${CLICKHOUSE_TEST_UNIQUE_NAME}_json_kafka;
"

# Test CSV format
rpk topic create $KAFKA_TOPIC_CSV -p 1 --brokers $KAFKA_BROKER > /dev/null 2>&1 && echo "Created topic."

for i in $(seq 1 3); do
    echo "$i,\"csv_$i\""
done | timeout 30 rpk topic produce $KAFKA_TOPIC_CSV --brokers $KAFKA_BROKER > /dev/null 2>&1

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE ${CLICKHOUSE_TEST_UNIQUE_NAME}_csv_kafka (a UInt64, b String)
    ENGINE = Kafka
    SETTINGS kafka_broker_list = '$KAFKA_BROKER',
             kafka_topic_list = '$KAFKA_TOPIC_CSV',
             kafka_group_name = '${CLICKHOUSE_TEST_UNIQUE_NAME}_csv_group',
             kafka_format = 'CSV',
             kafka_max_block_size = 100;
"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE ${CLICKHOUSE_TEST_UNIQUE_NAME}_csv_dst (a UInt64, b String)
    ENGINE = MergeTree ORDER BY a;
"
$CLICKHOUSE_CLIENT -q "
    CREATE MATERIALIZED VIEW ${CLICKHOUSE_TEST_UNIQUE_NAME}_csv_mv TO ${CLICKHOUSE_TEST_UNIQUE_NAME}_csv_dst AS
    SELECT * FROM ${CLICKHOUSE_TEST_UNIQUE_NAME}_csv_kafka;
"

# Test TSV format
rpk topic create $KAFKA_TOPIC_TSV -p 1 --brokers $KAFKA_BROKER > /dev/null 2>&1 && echo "Created topic."

for i in $(seq 1 3); do
    printf '%d\ttsv_%d\n' "$i" "$i"
done | timeout 30 rpk topic produce $KAFKA_TOPIC_TSV --brokers $KAFKA_BROKER > /dev/null 2>&1

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE ${CLICKHOUSE_TEST_UNIQUE_NAME}_tsv_kafka (a UInt64, b String)
    ENGINE = Kafka
    SETTINGS kafka_broker_list = '$KAFKA_BROKER',
             kafka_topic_list = '$KAFKA_TOPIC_TSV',
             kafka_group_name = '${CLICKHOUSE_TEST_UNIQUE_NAME}_tsv_group',
             kafka_format = 'TSV',
             kafka_max_block_size = 100;
"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE ${CLICKHOUSE_TEST_UNIQUE_NAME}_tsv_dst (a UInt64, b String)
    ENGINE = MergeTree ORDER BY a;
"
$CLICKHOUSE_CLIENT -q "
    CREATE MATERIALIZED VIEW ${CLICKHOUSE_TEST_UNIQUE_NAME}_tsv_mv TO ${CLICKHOUSE_TEST_UNIQUE_NAME}_tsv_dst AS
    SELECT * FROM ${CLICKHOUSE_TEST_UNIQUE_NAME}_tsv_kafka;
"

# Wait for all messages to be consumed (120s to allow for slow consumer group assignment).
# Guard each count query: under transient load a failed/empty result must fall back to 0,
# otherwise the shell arithmetic below throws "integer expression expected".
for i in $(seq 1 120); do
    json_count=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM ${CLICKHOUSE_TEST_UNIQUE_NAME}_json_dst SETTINGS max_execution_time=5" 2>/dev/null || echo 0)
    csv_count=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM ${CLICKHOUSE_TEST_UNIQUE_NAME}_csv_dst SETTINGS max_execution_time=5" 2>/dev/null || echo 0)
    tsv_count=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM ${CLICKHOUSE_TEST_UNIQUE_NAME}_tsv_dst SETTINGS max_execution_time=5" 2>/dev/null || echo 0)
    if [ "$json_count" -ge 3 ] && [ "$csv_count" -ge 3 ] && [ "$tsv_count" -ge 3 ]; then
        break
    fi
    sleep 1
done

# SELECT DISTINCT: Kafka is at-least-once, so a batch whose offset commit does not land
# before the next poll gets re-delivered and the MV re-inserts the same rows. DISTINCT
# collapses such exact duplicates while still catching dropped rows (fewer) or mis-parsed
# formats (an extra distinct row) - i.e. it preserves what this test verifies.
echo "--- JSONEachRow ---"
$CLICKHOUSE_CLIENT -q "SELECT DISTINCT a, b FROM ${CLICKHOUSE_TEST_UNIQUE_NAME}_json_dst ORDER BY a"

echo "--- CSV ---"
$CLICKHOUSE_CLIENT -q "SELECT DISTINCT a, b FROM ${CLICKHOUSE_TEST_UNIQUE_NAME}_csv_dst ORDER BY a"

echo "--- TSV ---"
$CLICKHOUSE_CLIENT -q "SELECT DISTINCT a, b FROM ${CLICKHOUSE_TEST_UNIQUE_NAME}_tsv_dst ORDER BY a"
