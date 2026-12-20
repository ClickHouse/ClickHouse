#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: Kafka is not available in fast tests
# Tag no-replicated-database: named collections created by SQL are not replicated

# The Kafka property `receive.message.max.bytes` is the largest response that a consumer takes from a broker:
# - a consumer does not read a message that needs a larger response, and its error names the property;
# - a consumer with a limit that has room for the message reads it;
# - a limit that is not set has room for a fetch of the configuration (`fetch.max.bytes`);
# - a limit that is set and has no room for a fetch of the configuration is refused,
#   and the size for one partition (`fetch.message.max.bytes`) does not count;
# - a fetch that is not set is at least a message of the maximum size (`message.max.bytes`)
#   and at most the queue of a consumer (`queued.max.messages.kbytes`);
# - a fetch that is set and is below a message of the maximum size is refused;
# - the least size of a response to a fetch (`fetch.min.bytes`) is not zero: a broker would not wait for the data.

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
        DROP TABLE IF EXISTS ${name}_low_mv;
        DROP TABLE IF EXISTS ${name}_high_mv;
        DROP TABLE IF EXISTS ${name}_low_kafka;
        DROP TABLE IF EXISTS ${name}_high_kafka;
        DROP TABLE IF EXISTS ${name}_room_kafka;
        DROP TABLE IF EXISTS ${name}_large_fetch_kafka;
        DROP TABLE IF EXISTS ${name}_large_message_kafka;
        DROP TABLE IF EXISTS ${name}_small_queue_kafka;
        DROP TABLE IF EXISTS ${name}_small_fetch_kafka;
        DROP TABLE IF EXISTS ${name}_no_wait_kafka;
        DROP TABLE IF EXISTS ${name}_low_dst;
        DROP TABLE IF EXISTS ${name}_high_dst;
        DROP NAMED COLLECTION IF EXISTS ${name}_low;
        DROP NAMED COLLECTION IF EXISTS ${name}_high;
        DROP NAMED COLLECTION IF EXISTS ${name}_room;
        DROP NAMED COLLECTION IF EXISTS ${name}_large_fetch;
        DROP NAMED COLLECTION IF EXISTS ${name}_large_message;
        DROP NAMED COLLECTION IF EXISTS ${name}_small_queue;
        DROP NAMED COLLECTION IF EXISTS ${name}_small_fetch;
        DROP NAMED COLLECTION IF EXISTS ${name}_no_wait;
    " 2>/dev/null
    timeout 10 rpk topic delete "$KAFKA_TOPIC" --brokers "$KAFKA_BROKER" > /dev/null 2>&1

    exit $exit_code
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# On a loaded runner the broker can be briefly unavailable, so every broker operation is retried
# until its result is visible or a budget is exhausted, and the budgets stay below the timeout of the test.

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
    echo "Failed to create the topic. The last output of rpk: $create_out" >&2
    exit 1
fi

# Prints the end offset of partition 0 of the topic, or fails with the output of rpk.
end_offset()
{
    local out v
    out=$(timeout 10 rpk topic describe "$KAFKA_TOPIC" -p --brokers "$KAFKA_BROKER" 2>&1)
    v=$(echo "$out" | awk 'NR == 1 { for (i = 1; i <= NF; ++i) if ($i == "HIGH-WATERMARK") n = i } $1 == "0" && n { print $n }')
    if [[ "$v" =~ ^[0-9]+$ ]]; then
        echo "$v"
        return 0
    fi
    echo "$out"
    return 1
}

# One message of about 200 KB, written without compression, so that it takes as many bytes in a response.
# The end offset tells whether it is written, so a retry does not write it twice.
produced=0
deadline=$((SECONDS + 60))
while [ "$SECONDS" -lt "$deadline" ]; do
    if end=$(end_offset) && [ "$end" -ge 1 ]; then
        produced=1
        break
    fi
    produce_out=$(echo "{\"id\": 1, \"payload\": \"$(head -c 200000 /dev/zero | tr '\0' 'x')\"}" \
        | timeout 30 rpk topic produce "$KAFKA_TOPIC" --compression none --brokers "$KAFKA_BROKER" 2>&1)
    sleep 1
done
if [ "$produced" -ne 1 ]; then
    echo "Failed to produce the message. The last output of rpk: $produce_out" >&2
    exit 1
fi

# The first consumer asks for a kilobyte, and a broker answers a fetch with the whole first message anyway.
# Its response has no room in 16 kilobytes, where the other responses have.
# The second consumer has a limit equal to its size for one partition, which is below the size plus 512 bytes:
# the size for one partition is not what the limit is compared with.
$CLICKHOUSE_CLIENT -q "
    CREATE NAMED COLLECTION ${name}_low AS
        kafka_broker_list = '$KAFKA_BROKER',
        kafka_topic_list = '$KAFKA_TOPIC',
        kafka_group_name = '${name}_low',
        kafka_format = 'JSONEachRow',
        kafka_flush_interval_ms = 500,
        \`kafka.message_max_bytes\` = '1000',
        \`kafka.fetch_max_bytes\` = '1024',
        \`kafka.receive_message_max_bytes\` = '16384';

    CREATE NAMED COLLECTION ${name}_high AS
        kafka_broker_list = '$KAFKA_BROKER',
        kafka_topic_list = '$KAFKA_TOPIC',
        kafka_group_name = '${name}_high',
        kafka_format = 'JSONEachRow',
        kafka_flush_interval_ms = 500,
        \`kafka.fetch_message_max_bytes\` = '1000000000',
        \`kafka.receive_message_max_bytes\` = '1000000000';

    CREATE TABLE ${name}_low_kafka (id UInt64, payload String) ENGINE = Kafka(${name}_low);
    CREATE TABLE ${name}_high_kafka (id UInt64, payload String) ENGINE = Kafka(${name}_high);

    CREATE TABLE ${name}_low_dst (id UInt64, size UInt64) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE ${name}_high_dst (id UInt64, size UInt64) ENGINE = MergeTree ORDER BY id;
    CREATE MATERIALIZED VIEW ${name}_low_mv TO ${name}_low_dst AS SELECT id, length(payload) AS size FROM ${name}_low_kafka;
    CREATE MATERIALIZED VIEW ${name}_high_mv TO ${name}_high_dst AS SELECT id, length(payload) AS size FROM ${name}_high_kafka;
"

echo "--- A limit with room for the message ---"
for _ in $(seq 1 120); do
    count=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM ${name}_high_dst SETTINGS max_execution_time = 5" 2>/dev/null || echo 0)
    [ "$count" -ge 1 ] && break
    sleep 1
done
$CLICKHOUSE_CLIENT -q "SELECT id, size FROM ${name}_high_dst ORDER BY id"

echo "--- A limit without room for the message ---"
for _ in $(seq 1 120); do
    error=$($CLICKHOUSE_CLIENT -q "
        SELECT count() FROM system.kafka_consumers
        WHERE database = currentDatabase() AND table = '${name}_low_kafka'
            AND arrayExists(text -> text LIKE '%Invalid frame size%receive.message.max.bytes%', exceptions.text)
        SETTINGS max_execution_time = 5" 2>/dev/null || echo 0)
    [ "$error" -ge 1 ] && break
    sleep 1
done
echo "consumers with the error about the limit: $error"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM ${name}_low_dst"

# Creates a consumer with the given properties and prints the given part of what it says: of its error,
# or of the line of the log about the sizes that it works with.
consumer_says()
{
    local suffix=$1 properties=$2 text=$3

    $CLICKHOUSE_CLIENT -q "
        CREATE NAMED COLLECTION ${name}_${suffix} AS
            kafka_broker_list = '$KAFKA_BROKER',
            kafka_topic_list = '$KAFKA_TOPIC',
            kafka_group_name = '${name}_${suffix}',
            kafka_format = 'JSONEachRow',
            ${properties};

        CREATE TABLE ${name}_${suffix}_kafka (id UInt64, payload String) ENGINE = Kafka(${name}_${suffix});
    "
    $CLICKHOUSE_CLIENT --send_logs_level=debug \
        -q "SELECT count() FROM ${name}_${suffix}_kafka SETTINGS stream_like_engine_allow_direct_select = 1" 2>&1 \
        | grep -o -F "$text" | sort -u
}

echo "--- A limit that is not set has room for a fetch ---"
consumer_says room "\`kafka.fetch_max_bytes\` = '600000000'" \
    "fetches up to 600000000 bytes at once, up to 1048576 bytes of a partition, and takes a response of up to 600000512 bytes"

echo "--- A limit without room for a fetch ---"
consumer_says large_fetch "\`kafka.fetch_max_bytes\` = '600000000', \`kafka.receive_message_max_bytes\` = '600000000'" \
    "\`receive.message.max.bytes\` (600000000) must be at least 600000512: \`fetch.max.bytes\` (600000000)"

echo "--- A fetch is at least a message of the maximum size ---"
consumer_says large_message "\`kafka.message_max_bytes\` = '200000000', \`kafka.receive_message_max_bytes\` = '150000000'" \
    "\`receive.message.max.bytes\` (150000000) must be at least 200000512: \`fetch.max.bytes\` (200000000)"

echo "--- A fetch is at most the queue of a consumer ---"
consumer_says small_queue "\`kafka.queued_max_messages_kbytes\` = '2048', \`kafka.receive_message_max_bytes\` = '1000000'" \
    "\`receive.message.max.bytes\` (1000000) must be at least 2097664: \`fetch.max.bytes\` (2097152)"

echo "--- A fetch below a message of the maximum size ---"
consumer_says small_fetch "\`kafka.fetch_max_bytes\` = '1024'" \
    "\`fetch.max.bytes\` (1024) must not be less than \`message.max.bytes\` (1000000)"

echo "--- A fetch that does not wait for the data ---"
consumer_says no_wait "\`kafka.fetch_min_bytes\` = '0'" \
    "\`fetch.min.bytes\` of a consumer must be between 1 and 100000000, got 0"
