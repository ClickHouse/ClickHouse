#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-random-detach
# Tag no-fasttest: Kafka is not available in fast tests
# Tag no-replicated-database: named collections created by SQL are not replicated, and the test uses
# a single-partition topic, for which the replicas would compete
# Tag no-random-detach: a re-attach of the `Kafka` table re-creates the consumers and resets `num_messages_skipped` in
# `system.kafka_consumers`

# `system.kafka_consumers.num_messages_skipped` counts the broken messages that a consumer skipped because of
# `kafka_skip_broken_messages`, for the table that keeps its offsets in the brokers and the one that keeps them
# in Keeper. With `aggregate_function_input_format = 'value'` the format is wrapped by
# `AggregateFunctionStatesFromValuesInputFormat`, which has to pass the counter through: that case is read by a direct
# `SELECT`, because the setting is a query setting.

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
KAFKA_TOPIC=$(echo "${name}" | tr '_' '-')
KAFKA_BROKER="127.0.0.1:9092"

cleanup()
{
    local exit_code=$?

    trap - EXIT INT TERM
    set +e

    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS ${name}_brokers_mv;
        DROP TABLE IF EXISTS ${name}_keeper_mv;
        DROP TABLE IF EXISTS ${name}_brokers;
        DROP TABLE IF EXISTS ${name}_keeper;
        DROP TABLE IF EXISTS ${name}_agg;
        DROP TABLE IF EXISTS ${name}_dst;
        DROP NAMED COLLECTION IF EXISTS ${name}_brokers;
        DROP NAMED COLLECTION IF EXISTS ${name}_keeper;
        DROP NAMED COLLECTION IF EXISTS ${name}_agg;" 2>/dev/null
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

# Ten good messages and three broken ones in the middle.
{
    for i in $(seq 1 5); do echo "{\"key\": $i}"; done
    echo '}{very_broken_message,'
    echo '}another{very_broken_message,'
    echo 'not a json at all'
    for i in $(seq 6 10); do echo "{\"key\": $i}"; done
} | timeout 30 rpk topic produce "$KAFKA_TOPIC" --brokers "$KAFKA_BROKER" > /dev/null 2>&1

$CLICKHOUSE_CLIENT --allow_kafka_offsets_storage_in_keeper 1 -q "
    CREATE TABLE ${name}_dst (source String, key UInt64) ENGINE = MergeTree ORDER BY (source, key);

    CREATE NAMED COLLECTION ${name}_brokers AS
        kafka_broker_list = '$KAFKA_BROKER',
        kafka_topic_list = '$KAFKA_TOPIC',
        kafka_group_name = '${name}_brokers',
        kafka_format = 'JSONEachRow',
        \`kafka.auto_offset_reset\` = 'earliest';

    CREATE TABLE ${name}_brokers (key UInt64)
    ENGINE = Kafka(${name}_brokers)
    SETTINGS kafka_skip_broken_messages = 10;

    CREATE NAMED COLLECTION ${name}_keeper AS
        kafka_broker_list = '$KAFKA_BROKER',
        kafka_topic_list = '$KAFKA_TOPIC',
        kafka_group_name = '${name}_keeper',
        kafka_format = 'JSONEachRow',
        \`kafka.auto_offset_reset\` = 'earliest';

    CREATE TABLE ${name}_keeper (key UInt64)
    ENGINE = Kafka(${name}_keeper)
    SETTINGS kafka_skip_broken_messages = 10,
             kafka_keeper_path = '/clickhouse/test/${name}_keeper',
             kafka_replica_name = '{replica}';

    CREATE NAMED COLLECTION ${name}_agg AS
        kafka_broker_list = '$KAFKA_BROKER',
        kafka_topic_list = '$KAFKA_TOPIC',
        kafka_group_name = '${name}_agg',
        kafka_format = 'JSONEachRow',
        \`kafka.auto_offset_reset\` = 'earliest';

    CREATE TABLE ${name}_agg (key AggregateFunction(sum, UInt64))
    ENGINE = Kafka(${name}_agg)
    SETTINGS kafka_skip_broken_messages = 10;

    CREATE MATERIALIZED VIEW ${name}_brokers_mv TO ${name}_dst AS SELECT 'brokers' AS source, key FROM ${name}_brokers;
    CREATE MATERIALIZED VIEW ${name}_keeper_mv TO ${name}_dst AS SELECT 'keeper' AS source, key FROM ${name}_keeper;
"

# The counter is added before the rows of a block are pushed to the views, so once all good messages are in the
# destination, the counter includes the broken messages before them.
deadline=$((SECONDS + 120))
while [ "$SECONDS" -lt "$deadline" ]; do
    rows=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM ${name}_dst")
    [ "$rows" -ge 20 ] && break
    sleep 1
done

# A direct `SELECT` returns what the consumer polled in time, so it is repeated until all good messages are read.
agg_rows=0
deadline=$((SECONDS + 120))
while [ "$SECONDS" -lt "$deadline" ] && [ "$agg_rows" -lt 10 ]; do
    n=$($CLICKHOUSE_CLIENT --stream_like_engine_allow_direct_select 1 --aggregate_function_input_format value \
        -q "SELECT finalizeAggregation(key) FROM ${name}_agg" | wc -l | tr -d " ")
    agg_rows=$((agg_rows + n))
    [ "$n" -eq 0 ] && sleep 1
done

$CLICKHOUSE_CLIENT -q "SELECT source, count() FROM ${name}_dst GROUP BY source ORDER BY source"
echo "agg	$agg_rows"
$CLICKHOUSE_CLIENT -q "
    SELECT multiIf(table = '${name}_brokers', 'brokers', table = '${name}_keeper', 'keeper', 'agg') AS t,
           sum(num_messages_skipped)
    FROM system.kafka_consumers
    WHERE database = currentDatabase()
    GROUP BY t
    ORDER BY t"
