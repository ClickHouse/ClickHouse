#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: Kafka is not available in fast tests
# Tag no-replicated-database: named collections created by SQL are not replicated, and the test uses
# a single-partition topic, for which the replicas would compete

# A physical column of a `Kafka` table overrides the virtual column with the same name, also when their types
# differ: a direct `SELECT` and a materialized view read the physical `_offset String` instead of failing with
# `AMBIGUOUS_COLUMN_NAME`, for the table that keeps its offsets in the brokers and the one that keeps them in Keeper.

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
KAFKA_TOPIC=$(echo "${name}" | tr '_' '-')
KAFKA_BROKER="127.0.0.1:9092"
MESSAGES=2

cleanup()
{
    local exit_code=$?

    trap - EXIT INT TERM
    set +e

    for table in brokers keeper; do
        $CLICKHOUSE_CLIENT -q "
            DROP TABLE IF EXISTS ${name}_${table}_mv;
            DROP TABLE IF EXISTS ${name}_${table}_direct;
            DROP TABLE IF EXISTS ${name}_${table}_streaming;
            DROP NAMED COLLECTION IF EXISTS ${name}_${table}_direct;
            DROP NAMED COLLECTION IF EXISTS ${name}_${table}_streaming;" 2>/dev/null
    done
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${name}_dst" 2>/dev/null
    timeout 10 rpk topic delete "$KAFKA_TOPIC" --brokers "$KAFKA_BROKER" > /dev/null 2>&1

    exit $exit_code
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# On a loaded runner the broker can be briefly unavailable, so the broker operations are retried
# within a budget that stays below the timeout of the test.
create_topic()
{
    local deadline=$((SECONDS + 60))
    local out
    while [ "$SECONDS" -lt "$deadline" ]; do
        if out=$(timeout 10 rpk topic create "$KAFKA_TOPIC" -p 1 --brokers "$KAFKA_BROKER" 2>&1) \
            || echo "$out" | grep -q "TOPIC_ALREADY_EXISTS"; then
            return 0
        fi
        sleep 1
    done
    echo "Failed to create the topic. The last output of rpk: $out" >&2
    exit 1
}

create_topic

for i in $(seq 1 $MESSAGES); do
    echo "{\"k\": $i, \"_offset\": \"physical_$i\"}"
done | timeout 30 rpk topic produce "$KAFKA_TOPIC" --brokers "$KAFKA_BROKER" > /dev/null 2>&1

# Creates a table that reads the whole topic with its own consumer group.
create_table()
{
    local table=$1 settings=$2
    # The tables that keep the offsets in the brokers are `Kafka1`: `Kafka` is `Kafka2` by default.
    local engine=Kafka
    [[ $table == brokers_* ]] && engine=Kafka1

    $CLICKHOUSE_CLIENT -q "
        CREATE NAMED COLLECTION ${name}_${table} AS
            kafka_broker_list = '$KAFKA_BROKER',
            kafka_topic_list = '$KAFKA_TOPIC',
            kafka_group_name = '${name}_${table}',
            kafka_format = 'JSONEachRow',
            \`kafka.auto_offset_reset\` = 'earliest';

        CREATE TABLE ${name}_${table} (k UInt64, _offset String)
        ENGINE = ${engine}(${name}_${table})
        SETTINGS $settings;
    "
}

BROKERS_SETTINGS="kafka_commit_on_select = 1"
keeper_settings()
{
    echo "kafka_commit_on_select = 1, kafka_keeper_path = '/clickhouse/test/${name}_$1', kafka_replica_name = '{replica}'"
}

create_table brokers_direct "$BROKERS_SETTINGS"
create_table keeper_direct "$(keeper_settings keeper_direct)"
create_table brokers_streaming "$BROKERS_SETTINGS"
create_table keeper_streaming "$(keeper_settings keeper_streaming)"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE ${name}_dst (source String, k UInt64, _offset String) ENGINE = MergeTree ORDER BY (source, k);
    CREATE MATERIALIZED VIEW ${name}_brokers_mv TO ${name}_dst
        AS SELECT 'brokers' AS source, k, _offset FROM ${name}_brokers_streaming;
    CREATE MATERIALIZED VIEW ${name}_keeper_mv TO ${name}_dst
        AS SELECT 'keeper' AS source, k, _offset FROM ${name}_keeper_streaming;
"

# Reads the whole topic with direct queries: a query returns what one poll took, and one that finds
# the brokers unavailable returns nothing, so the queries are repeated until all messages are read.
read_topic()
{
    local table=$1
    local deadline=$((SECONDS + 120))
    local total=0 rows="" out

    while [ "$total" -lt "$MESSAGES" ] && [ "$SECONDS" -lt "$deadline" ]; do
        out=$($CLICKHOUSE_CLIENT -q "
            SELECT k, _offset, toTypeName(_offset) FROM ${name}_${table}
            SETTINGS stream_like_engine_allow_direct_select = 1, max_execution_time = 60" 2>/dev/null)
        if [ -z "$out" ]; then
            sleep 1
            continue
        fi
        total=$((total + $(echo "$out" | wc -l)))
        rows+="$out"$'\n'
    done

    echo "--- direct, $table ---"
    echo -n "$rows" | sort -n
}

read_topic brokers_direct
read_topic keeper_direct

deadline=$((SECONDS + 120))
while [ "$SECONDS" -lt "$deadline" ]; do
    rows=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM ${name}_dst")
    [ "$rows" -ge $((2 * MESSAGES)) ] && break
    sleep 1
done

echo "--- materialized views ---"
$CLICKHOUSE_CLIENT -q "SELECT source, k, _offset FROM ${name}_dst ORDER BY source, k"
