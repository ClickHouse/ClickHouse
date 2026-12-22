#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-llvm-coverage
# Tag no-fasttest: Kafka is not available in fast tests
# Tag no-replicated-database: the test uses a single-partition topic, and multiple replicas compete for partition assignment
# Tag no-llvm-coverage: Kafka consumer is too slow under coverage instrumentation, consumer group rebalancing times out

# The key of a message is in the column `_key`. With `kafka_handle_error_mode = 'stream'`, a message that is
# not parsed is in the column `_raw_message` as it was sent, and the reason is in the column `_error`.
# Both engines put the bytes of the record into these columns, with or without the offsets in Keeper.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

KAFKA_TOPIC=$(echo "${CLICKHOUSE_TEST_UNIQUE_NAME}" | tr '_' '-')
KAFKA_GROUP="${CLICKHOUSE_TEST_UNIQUE_NAME}_group"
KAFKA_BROKER="127.0.0.1:9092"
KEEPER_PATH="/clickhouse/test/${CLICKHOUSE_TEST_UNIQUE_NAME}"

# A message with a key, a message that is not of the format, and a message with an empty key.
MESSAGES=(
    'key_1:{"id": 1, "data": "row_1"}'
    'key_2:this is not JSON'
    ':{"id": 3, "data": "row_3"}'
)

cleanup()
{
    local exit_code=$?

    trap - EXIT INT TERM
    set +e

    for name in kafka kafka2; do
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${CLICKHOUSE_TEST_UNIQUE_NAME}_${name}_mv" 2>/dev/null
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${CLICKHOUSE_TEST_UNIQUE_NAME}_${name}_dst" 2>/dev/null
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${CLICKHOUSE_TEST_UNIQUE_NAME}_${name}" 2>/dev/null
    done
    timeout 10 rpk topic delete "$KAFKA_TOPIC" --brokers "$KAFKA_BROKER" > /dev/null 2>&1

    exit $exit_code
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# On a loaded runner the broker can be briefly unavailable, so every operation with it is repeated until it
# succeeds or its time is over. The time is well below the timeout of the test, so the test fails with a
# message instead of the timeout.

# The end offset of partition 0, which is the number of the messages in the topic.
topic_end_offset()
{
    local out v
    out=$(timeout 10 rpk topic describe "$KAFKA_TOPIC" -p --brokers "$KAFKA_BROKER" 2>&1)
    v=$(echo "$out" | awk '$1=="0" {print $NF}')
    if [[ "$v" =~ ^[0-9]+$ ]]; then
        echo "$v"
        return 0
    fi
    echo "$out"
    return 1
}

# Only the messages that are not in the topic yet are sent, so a repeated attempt does not send a message twice.
produce_messages()
{
    local deadline=$((SECONDS + 60))
    local out end_offset last_error=""
    while [ "$SECONDS" -lt "$deadline" ]; do
        if ! end_offset=$(topic_end_offset); then
            last_error=$end_offset
            sleep 1
            continue
        fi
        if [ "$end_offset" -ge "${#MESSAGES[@]}" ]; then
            return 0
        fi
        out=$(printf '%s\n' "${MESSAGES[@]:$end_offset}" \
            | timeout 30 rpk topic produce "$KAFKA_TOPIC" --brokers "$KAFKA_BROKER" -f '%k:%v\n' 2>&1)
        sleep 1
    done
    echo "Failed to produce the messages in time. The last output of rpk: ${out:-$last_error}" >&2
    exit 1
}

created=0
deadline=$((SECONDS + 60))
while [ "$SECONDS" -lt "$deadline" ]; do
    if create_out=$(timeout 10 rpk topic create "$KAFKA_TOPIC" -p 1 --brokers "$KAFKA_BROKER" 2>&1) \
        || echo "$create_out" | grep -q "TOPIC_ALREADY_EXISTS"; then
        created=1
        break
    fi
    sleep 1
done
if [ "$created" -ne 1 ]; then
    echo "Failed to create the topic in time. The last output of rpk: $create_out" >&2
    exit 1
fi

produce_messages

# Reads the topic with a table of its own and shows what the table gives.
read_topic()
{
    local name=$1 more_settings=$2 engine=Kafka1
    if [[ "$name" == kafka2 ]]; then
        engine=Kafka2
    fi
    local table="${CLICKHOUSE_TEST_UNIQUE_NAME}_${name}"

    $CLICKHOUSE_CLIENT -q "
        CREATE TABLE ${table} (id UInt64, data String)
        ENGINE = $engine
        SETTINGS kafka_broker_list = '$KAFKA_BROKER',
                 kafka_topic_list = '$KAFKA_TOPIC',
                 kafka_group_name = '${KAFKA_GROUP}_${name}',
                 kafka_format = 'JSONEachRow',
                 kafka_max_block_size = 100,
                 kafka_handle_error_mode = 'stream'${more_settings};
    "

    $CLICKHOUSE_CLIENT -q "
        CREATE TABLE ${table}_dst (id UInt64, data String, key String, offset UInt64, raw_message String, has_error UInt8)
        ENGINE = MergeTree ORDER BY offset;
    "

    $CLICKHOUSE_CLIENT -q "
        CREATE MATERIALIZED VIEW ${table}_mv TO ${table}_dst AS
        SELECT id, data, _key AS key, _offset AS offset, _raw_message AS raw_message, _error != '' AS has_error
        FROM ${table};
    "

    # The assignment of the partition to the consumer can take long.
    for _ in $(seq 1 120); do
        count=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM ${table}_dst SETTINGS max_execution_time = 5" 2>/dev/null || echo 0)
        if [ "$count" -ge "${#MESSAGES[@]}" ]; then
            break
        fi
        sleep 1
    done

    echo "--- $name ---"
    $CLICKHOUSE_CLIENT -q "SELECT id, data, key, offset, raw_message, has_error FROM ${table}_dst ORDER BY offset"
}

read_topic kafka ""
read_topic kafka2 ", kafka_keeper_path = '$KEEPER_PATH', kafka_replica_name = '{replica}'"
