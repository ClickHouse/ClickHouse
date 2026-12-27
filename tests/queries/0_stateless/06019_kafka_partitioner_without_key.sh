#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: Kafka is not available in fast tests
# Tag no-replicated-database: named collections created by SQL are not replicated

# The partitioners `consistent`, `murmur2` and `fnv1a` hash the key of every message, and a message
# without a key (a table without the `_key` column) is hashed as a message with an empty key. So all
# messages of such a table go to one partition, the same one for every `INSERT`: the partition 0 for
# `consistent`, and for a topic of 12 partitions the partition 9 for `murmur2` and 3 for `fnv1a`.
# It is not a random partition, as it is for the partitioners with the `_random` suffix.

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
KAFKA_TOPIC=$(echo "${name}" | tr '_' '-')
KAFKA_BROKER="127.0.0.1:9092"
PARTITIONERS="consistent murmur2 fnv1a"

cleanup()
{
    local exit_code=$?

    trap - EXIT INT TERM
    set +e

    for partitioner in $PARTITIONERS; do
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${name}_${partitioner}; DROP NAMED COLLECTION IF EXISTS ${name}_${partitioner};" 2>/dev/null
    done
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
    if create_out=$(timeout 10 rpk topic create "$KAFKA_TOPIC" -p 12 --brokers "$KAFKA_BROKER" 2>&1) \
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

for partitioner in $PARTITIONERS; do
    $CLICKHOUSE_CLIENT -q "
        CREATE NAMED COLLECTION ${name}_${partitioner} AS
            kafka_broker_list = '$KAFKA_BROKER',
            kafka_topic_list = '$KAFKA_TOPIC',
            kafka_group_name = '${name}_group',
            kafka_format = 'JSONEachRow',
            \`kafka.partitioner\` = '${partitioner}';

        CREATE TABLE ${name}_${partitioner} (id UInt64) ENGINE = Kafka(${name}_${partitioner});
    "
    # Every `INSERT` has its own producer.
    $CLICKHOUSE_CLIENT -q "INSERT INTO ${name}_${partitioner} VALUES (1), (2)"
    $CLICKHOUSE_CLIENT -q "INSERT INTO ${name}_${partitioner} VALUES (3), (4)"
done

echo "--- The partitions that have messages, and their end offsets ---"
end_offsets=""
deadline=$((SECONDS + 60))
while [ "$SECONDS" -lt "$deadline" ]; do
    describe_out=$(timeout 10 rpk topic describe "$KAFKA_TOPIC" -p --brokers "$KAFKA_BROKER" 2>&1)
    end_offsets=$(echo "$describe_out" | awk '
        NR == 1 { for (i = 1; i <= NF; ++i) if ($i == "HIGH-WATERMARK") n = i }
        NR > 1 && n && $1 ~ /^[0-9]+$/ { ++partitions; if ($n > 0) print $1, $n }
        END { if (partitions != 12) print "incomplete" }' | sort -n)
    if [ -n "$end_offsets" ] && ! echo "$end_offsets" | grep -q "incomplete"; then
        break
    fi
    sleep 1
done
if [ -z "$end_offsets" ] || echo "$end_offsets" | grep -q "incomplete"; then
    echo "Failed to describe the topic. The last output of rpk: $describe_out" >&2
    exit 1
fi
echo "$end_offsets"
