#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: Kafka is not available in fast tests
# Tag no-replicated-database: named collections created by SQL are not replicated

# The batches of an `INSERT` fit into `batch.size` with the timestamps that their messages have. The topic of
# the test takes batches of 1000 bytes at most, and so does the producer of the table. The timestamp of every
# other message is a minute earlier: a timestamp is written as its difference from the first message of the
# batch, three bytes for a minute and one byte for nothing, and a batch that is filled by the sizes without
# the differences is larger than the limit when they are written.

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

    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${name}_kafka" 2>/dev/null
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
        if out=$(timeout 10 rpk topic create "$KAFKA_TOPIC" -p 1 -c max.message.bytes=1000 --brokers "$KAFKA_BROKER" 2>&1) \
            || echo "$out" | grep -q "TOPIC_ALREADY_EXISTS"; then
            return 0
        fi
        sleep 1
    done
    echo "Failed to create the topic. The last output of rpk: $out" >&2
    exit 1
}

# The count of the messages of the topic: the end of its only partition.
topic_end()
{
    local deadline=$((SECONDS + 60))
    local out end
    while [ "$SECONDS" -lt "$deadline" ]; do
        out=$(timeout 10 rpk topic describe "$KAFKA_TOPIC" -p --brokers "$KAFKA_BROKER" 2>&1)
        end=$(echo "$out" | awk 'NR == 1 { for (i = 1; i <= NF; ++i) if ($i == "HIGH-WATERMARK") n = i } $1 == "0" && n { print $n }')
        if [[ "$end" =~ ^[0-9]+$ ]]; then
            echo "$end"
            return 0
        fi
        sleep 1
    done
    echo "Failed to describe the topic. The last output of rpk: $out" >&2
    exit 1
}

create_topic

# The messages of a block are given to the producer together (`linger.ms`, `batch.num.messages`), and it is
# the producer that divides them into batches.
$CLICKHOUSE_CLIENT -q "
    CREATE NAMED COLLECTION ${name}_collection AS
        kafka_broker_list = '$KAFKA_BROKER',
        kafka_topic_list = '$KAFKA_TOPIC',
        kafka_group_name = '${name}_group',
        kafka_format = 'LineAsString',
        \`kafka.message_max_bytes\` = '1000',
        \`kafka.batch_size\` = '1000',
        \`kafka.linger_ms\` = '1000',
        \`kafka.batch_num_messages\` = '10000';

    CREATE TABLE ${name}_kafka (v String, \`_timestamp\` DateTime)
    ENGINE = Kafka(${name}_collection)
    SETTINGS kafka_map_virtual_columns_on_write = 1;
"

$CLICKHOUSE_CLIENT -q "
    INSERT INTO ${name}_kafka (v, _timestamp)
    SELECT 'x', toDateTime('2026-01-01 00:00:00', 'UTC') - toIntervalSecond((number % 2) * 60) FROM numbers(120)
" 2>&1 | grep -o -m1 "MESSAGE_TOO_LARGE"

topic_end
