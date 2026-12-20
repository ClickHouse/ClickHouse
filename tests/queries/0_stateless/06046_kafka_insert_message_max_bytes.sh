#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: Kafka is not available in fast tests
# Tag no-replicated-database: named collections created by SQL are not replicated

# An `INSERT` refuses a message above `message.max.bytes` before anything of it is sent, whatever the brokers
# allow: the topic of the test takes messages of a megabyte, and the limit of the first table is 1000 bytes.
# A message is counted as its key, its value and its headers (the name and the value of a header, and a byte
# for the length of each of them here) plus 36 bytes, the most that the rest of a record can take. It is how
# librdkafka counted it, so the same messages are refused as before.
# The limit applies when it is not set as well: it is a million bytes then.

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
        DROP TABLE IF EXISTS ${name}_limited;
        DROP TABLE IF EXISTS ${name}_default;
        DROP NAMED COLLECTION IF EXISTS ${name}_limited;
        DROP NAMED COLLECTION IF EXISTS ${name}_default;" 2>/dev/null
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

# Writes one message and tells what came of it, and how many messages the topic has after it.
write()
{
    local what=$1 query=$2
    local out

    if out=$($CLICKHOUSE_CLIENT -q "$query" 2>&1); then
        echo "$what: written, the topic has $(topic_end)"
    else
        echo "$what: $(echo "$out" | grep -o -m1 "LIMIT_EXCEEDED"), $(echo "$out" | grep -o -m1 "Message size too large"), the topic has $(topic_end)"
    fi
}

create_topic

# The format writes the value as it is, so the size of a message is the size of the string.
$CLICKHOUSE_CLIENT -q "
    CREATE NAMED COLLECTION ${name}_limited AS
        kafka_broker_list = '$KAFKA_BROKER',
        kafka_topic_list = '$KAFKA_TOPIC',
        kafka_group_name = '${name}_group',
        kafka_format = 'RawBLOB',
        \`kafka.message_max_bytes\` = '1000';

    CREATE TABLE ${name}_limited (v String, \`_key\` String, \`_headers.name\` Array(String), \`_headers.value\` Array(String))
    ENGINE = Kafka(${name}_limited)
    SETTINGS kafka_map_virtual_columns_on_write = 1;

    CREATE NAMED COLLECTION ${name}_default AS
        kafka_broker_list = '$KAFKA_BROKER',
        kafka_topic_list = '$KAFKA_TOPIC',
        kafka_group_name = '${name}_group',
        kafka_format = 'RawBLOB';

    CREATE TABLE ${name}_default (v String) ENGINE = Kafka(${name}_default);
"

echo "--- the limit of 1000 bytes ---"
write "a value of 964 bytes" "INSERT INTO ${name}_limited (v) SELECT repeat('x', 964)"
write "a value of 965 bytes" "INSERT INTO ${name}_limited (v) SELECT repeat('x', 965)"
write "a value of 2000 bytes" "INSERT INTO ${name}_limited (v) SELECT repeat('x', 2000)"
write "a value of 954 bytes with a key of 10" "INSERT INTO ${name}_limited (v, _key) SELECT repeat('x', 954), repeat('k', 10)"
write "a value of 955 bytes with a key of 10" "INSERT INTO ${name}_limited (v, _key) SELECT repeat('x', 955), repeat('k', 10)"
write "a value of 959 bytes with a header of 1 and 2" \
    "INSERT INTO ${name}_limited (v, \`_headers.name\`, \`_headers.value\`) SELECT repeat('x', 959), ['h'], ['vv']"
write "a value of 960 bytes with a header of 1 and 2" \
    "INSERT INTO ${name}_limited (v, \`_headers.name\`, \`_headers.value\`) SELECT repeat('x', 960), ['h'], ['vv']"

echo "--- the limit that is not set ---"
write "a value of 999964 bytes" "INSERT INTO ${name}_default (v) SELECT repeat('x', 999964)"
write "a value of 999965 bytes" "INSERT INTO ${name}_default (v) SELECT repeat('x', 999965)"
