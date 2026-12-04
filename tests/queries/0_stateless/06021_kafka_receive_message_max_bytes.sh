#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: Kafka is not available in fast tests
# Tag no-replicated-database: named collections created by SQL are not replicated

# The Kafka property `receive.message.max.bytes` is the largest response that a consumer takes from a broker:
# - a consumer does not read a message that needs a larger response, and its error names the property;
# - a consumer with a limit that has room for the message reads it;
# - a limit that is set and has no room for the largest fetch of the configuration is refused.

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
        DROP TABLE IF EXISTS ${name}_refused_kafka;
        DROP TABLE IF EXISTS ${name}_low_dst;
        DROP TABLE IF EXISTS ${name}_high_dst;
        DROP NAMED COLLECTION IF EXISTS ${name}_low;
        DROP NAMED COLLECTION IF EXISTS ${name}_high;
        DROP NAMED COLLECTION IF EXISTS ${name}_refused;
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

# Both consumers ask for a kilobyte, and a broker answers a fetch with the whole first message anyway.
# The response has room in a megabyte and has no room in 16 kilobytes, where the other responses have.
$CLICKHOUSE_CLIENT -q "
    CREATE NAMED COLLECTION ${name}_low AS
        kafka_broker_list = '$KAFKA_BROKER',
        kafka_topic_list = '$KAFKA_TOPIC',
        kafka_group_name = '${name}_low',
        kafka_format = 'JSONEachRow',
        kafka_flush_interval_ms = 500,
        \`kafka.fetch_max_bytes\` = '1024',
        \`kafka.fetch_message_max_bytes\` = '1024',
        \`kafka.receive_message_max_bytes\` = '16384';

    CREATE NAMED COLLECTION ${name}_high AS
        kafka_broker_list = '$KAFKA_BROKER',
        kafka_topic_list = '$KAFKA_TOPIC',
        kafka_group_name = '${name}_high',
        kafka_format = 'JSONEachRow',
        kafka_flush_interval_ms = 500,
        \`kafka.fetch_max_bytes\` = '1024',
        \`kafka.fetch_message_max_bytes\` = '1024',
        \`kafka.receive_message_max_bytes\` = '1048576';

    CREATE NAMED COLLECTION ${name}_refused AS
        kafka_broker_list = '$KAFKA_BROKER',
        kafka_topic_list = '$KAFKA_TOPIC',
        kafka_group_name = '${name}_refused',
        kafka_format = 'JSONEachRow',
        \`kafka.fetch_max_bytes\` = '600000000',
        \`kafka.receive_message_max_bytes\` = '600000000';

    CREATE TABLE ${name}_low_kafka (id UInt64, payload String) ENGINE = Kafka(${name}_low);
    CREATE TABLE ${name}_high_kafka (id UInt64, payload String) ENGINE = Kafka(${name}_high);
    CREATE TABLE ${name}_refused_kafka (id UInt64, payload String) ENGINE = Kafka(${name}_refused);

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

echo "--- A limit without room for the largest fetch ---"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM ${name}_refused_kafka SETTINGS stream_like_engine_allow_direct_select = 1" 2>&1 \
    | grep -o -m1 "Kafka property \`receive.message.max.bytes\` (600000000) must be at least 600000512"
