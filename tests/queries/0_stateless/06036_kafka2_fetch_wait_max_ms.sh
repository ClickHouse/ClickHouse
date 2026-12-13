#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: Kafka is not available in fast tests
# Tag no-replicated-database: named collections created by SQL are not replicated, and the test uses
# a single-partition topic, for which the replicas would compete

# A table that keeps its offsets in Keeper honors `fetch.wait.max.ms`. A broker holds a fetch until it has
# `fetch.min.bytes` for it, but not for longer than `fetch.wait.max.ms`: then it answers with what it has.
# The topic of the test has one small message, `fetch.min.bytes` is a megabyte, and the poll of the table
# is two minutes. With the time of the poll as the wait of the fetch, the message would be read only at
# the end of the poll.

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

    # The table first: a table that is dropped ends its poll at once, while the `DROP` of a view waits
    # for the block that its table is reading, which lasts as long as the poll of the test: two minutes.
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${name}_kafka" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${name}_mv" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${name}_dst" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION IF EXISTS ${name}_collection" 2>/dev/null
    timeout 10 rpk topic delete "$KAFKA_TOPIC" --brokers "$KAFKA_BROKER" > /dev/null 2>&1

    exit $exit_code
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# On a loaded runner the broker can be briefly unavailable, so every broker operation is retried
# until its result is visible or a budget is exhausted, and the budgets stay below the timeout of the test.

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

# Writes one message, unless the topic already has it: a retry after a produce whose answer was lost
# does not write it twice.
produce_one()
{
    local deadline=$((SECONDS + 60))
    local out end
    while [ "$SECONDS" -lt "$deadline" ]; do
        out=$(timeout 10 rpk topic describe "$KAFKA_TOPIC" -p --brokers "$KAFKA_BROKER" 2>&1)
        end=$(echo "$out" | awk 'NR == 1 { for (i = 1; i <= NF; ++i) if ($i == "HIGH-WATERMARK") n = i } $1 == "0" && n { print $n }')
        if [[ "$end" =~ ^[0-9]+$ ]]; then
            [ "$end" -ge 1 ] && return 0
            out=$(echo '{"id": 1}' | timeout 30 rpk topic produce "$KAFKA_TOPIC" --brokers "$KAFKA_BROKER" 2>&1)
        fi
        sleep 1
    done
    echo "Failed to produce a message. The last output of rpk: $out" >&2
    exit 1
}

wait_for_rows()
{
    local count
    for _ in $(seq 1 150); do
        count=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM ${name}_dst SETTINGS max_execution_time = 5" 2>/dev/null || echo 0)
        [ "$count" -ge 1 ] && return 0
        sleep 1
    done
}

create_topic
produce_one

started=$SECONDS

# Every message is a block, so the message gets to the destination as soon as it is fetched.
$CLICKHOUSE_CLIENT --allow_kafka_offsets_storage_in_keeper 1 -q "
    CREATE NAMED COLLECTION ${name}_collection AS
        kafka_broker_list = '$KAFKA_BROKER',
        kafka_topic_list = '$KAFKA_TOPIC',
        kafka_group_name = '${name}_group',
        kafka_format = 'JSONEachRow',
        \`kafka.fetch_wait_max_ms\` = '100',
        \`kafka.fetch_min_bytes\` = '1000000';

    CREATE TABLE ${name}_kafka (id UInt64)
    ENGINE = Kafka(${name}_collection)
    SETTINGS kafka_max_block_size = 1,
             kafka_poll_max_batch_size = 1,
             kafka_poll_timeout_ms = 120000,
             kafka_keeper_path = '/clickhouse/test/${name}',
             kafka_replica_name = '{replica}';

    CREATE TABLE ${name}_dst (id UInt64) ENGINE = MergeTree ORDER BY id;

    CREATE MATERIALIZED VIEW ${name}_mv TO ${name}_dst AS SELECT * FROM ${name}_kafka;
"

wait_for_rows
$CLICKHOUSE_CLIENT -q "SELECT id FROM ${name}_dst ORDER BY id"

elapsed=$((SECONDS - started))
if [ "$elapsed" -lt 60 ]; then
    echo "--- the message is read without waiting for the end of the poll ---"
else
    echo "--- the message was read in ${elapsed} seconds ---"
fi
