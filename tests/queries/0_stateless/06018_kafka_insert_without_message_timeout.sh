#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: Kafka is not available in fast tests
# Tag no-replicated-database: named collections created by SQL are not replicated

# The value 0 of the Kafka property `message.timeout.ms` means that there is no limit for the delivery
# of a message. An `INSERT` into such a table delivers its rows, it does not fail at once.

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

    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${name}_kafka; DROP NAMED COLLECTION IF EXISTS ${name};" 2>/dev/null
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

$CLICKHOUSE_CLIENT -q "
    CREATE NAMED COLLECTION ${name} AS
        kafka_broker_list = '$KAFKA_BROKER',
        kafka_topic_list = '$KAFKA_TOPIC',
        kafka_group_name = '${name}_group',
        kafka_format = 'JSONEachRow',
        \`kafka.message_timeout_ms\` = '0';

    CREATE TABLE ${name}_kafka (id UInt64) ENGINE = Kafka(${name});
"

$CLICKHOUSE_CLIENT -q "INSERT INTO ${name}_kafka VALUES (1), (2), (3)"

echo "--- The end offset of the topic ---"
end_offset=""
deadline=$((SECONDS + 60))
while [ "$SECONDS" -lt "$deadline" ]; do
    describe_out=$(timeout 10 rpk topic describe "$KAFKA_TOPIC" -p --brokers "$KAFKA_BROKER" 2>&1)
    end_offset=$(echo "$describe_out" | awk 'NR == 1 { for (i = 1; i <= NF; ++i) if ($i == "HIGH-WATERMARK") n = i } $1 == "0" && n { print $n }')
    [[ "$end_offset" =~ ^[0-9]+$ ]] && break
    sleep 1
done
if ! [[ "$end_offset" =~ ^[0-9]+$ ]]; then
    echo "Failed to describe the topic. The last output of rpk: $describe_out" >&2
    exit 1
fi
echo "$end_offset"
