#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: Kafka is not available in fast tests
# Tag no-replicated-database: named collections created by SQL are not replicated, and the test uses
# single-partition topics, for which multiple replicas compete

# A topic whose name matches a regular expression of the Kafka property `topic.blacklist` does not
# exist for a table: the table does not read it together with its other topics and does not write to it.

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
TOPIC_PREFIX=$(echo "${name}" | tr '_' '-')
OPEN_TOPIC="${TOPIC_PREFIX}-open"
SECRET_TOPIC="${TOPIC_PREFIX}-secret"
KAFKA_BROKER="127.0.0.1:9092"

cleanup()
{
    local exit_code=$?

    trap - EXIT INT TERM
    set +e

    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS ${name}_mv;
        DROP TABLE IF EXISTS ${name}_dst;
        DROP TABLE IF EXISTS ${name}_kafka;
        DROP TABLE IF EXISTS ${name}_out;
        DROP NAMED COLLECTION IF EXISTS ${name};
        DROP NAMED COLLECTION IF EXISTS ${name}_out;" 2>/dev/null
    timeout 10 rpk topic delete "$OPEN_TOPIC" "$SECRET_TOPIC" --brokers "$KAFKA_BROKER" > /dev/null 2>&1

    exit $exit_code
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# On a loaded runner the broker can be briefly unavailable, so every broker operation is retried
# until its result is visible or a budget is exhausted, and the budgets stay below the timeout of the test.

create_topic()
{
    local topic=$1
    local deadline=$((SECONDS + 60))
    local out
    while [ "$SECONDS" -lt "$deadline" ]; do
        if out=$(timeout 10 rpk topic create "$topic" -p 1 --brokers "$KAFKA_BROKER" 2>&1) \
            || echo "$out" | grep -q "TOPIC_ALREADY_EXISTS"; then
            return 0
        fi
        sleep 1
    done
    echo "Failed to create the topic $topic. The last output of rpk: $out" >&2
    exit 1
}

# Prints the end offset of partition 0 of the topic, or fails with the output of rpk.
end_offset()
{
    local topic=$1 out v
    out=$(timeout 10 rpk topic describe "$topic" -p --brokers "$KAFKA_BROKER" 2>&1)
    v=$(echo "$out" | awk 'NR == 1 { for (i = 1; i <= NF; ++i) if ($i == "HIGH-WATERMARK") n = i } $1 == "0" && n { print $n }')
    if [[ "$v" =~ ^[0-9]+$ ]]; then
        echo "$v"
        return 0
    fi
    echo "$out"
    return 1
}

# Produces the ids [base + 1 .. base + count] to the topic: the id base + N gets the offset N - 1, so
# the end offset tells what is already written, and a retry after a partial produce does not write an id twice.
produce_ids()
{
    local topic=$1 base=$2 count=$3
    local deadline=$((SECONDS + 60))
    local out end
    while [ "$SECONDS" -lt "$deadline" ]; do
        if ! end=$(end_offset "$topic"); then
            out=$end
            sleep 1
            continue
        fi
        [ "$end" -ge "$count" ] && return 0
        out=$(seq $((base + end + 1)) $((base + count)) | while read -r i; do echo "{\"id\": $i}"; done \
            | timeout 30 rpk topic produce "$topic" --brokers "$KAFKA_BROKER" 2>&1)
        sleep 1
    done
    echo "Failed to produce $count ids to the topic $topic. The last output of rpk: $out" >&2
    exit 1
}

wait_for_rows()
{
    local expected=$1
    local count
    for _ in $(seq 1 120); do
        count=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM ${name}_dst SETTINGS max_execution_time = 5" 2>/dev/null || echo 0)
        [ "$count" -ge "$expected" ] && return 0
        sleep 1
    done
}

create_topic "$OPEN_TOPIC"
create_topic "$SECRET_TOPIC"
produce_ids "$SECRET_TOPIC" 100 3
produce_ids "$OPEN_TOPIC" 0 3

# The expression is not anchored at the start: it excludes every topic whose name ends with `-secret`.
$CLICKHOUSE_CLIENT -q "
    CREATE NAMED COLLECTION ${name} AS
        kafka_broker_list = '$KAFKA_BROKER',
        kafka_topic_list = '$SECRET_TOPIC,$OPEN_TOPIC',
        kafka_group_name = '${name}_group',
        kafka_format = 'JSONEachRow',
        \`kafka.topic_blacklist\` = '-secret\$';

    CREATE NAMED COLLECTION ${name}_out AS
        kafka_broker_list = '$KAFKA_BROKER',
        kafka_topic_list = '$SECRET_TOPIC',
        kafka_group_name = '${name}_out_group',
        kafka_format = 'JSONEachRow',
        \`kafka.topic_blacklist\` = '-secret\$';

    CREATE TABLE ${name}_kafka (id UInt64) ENGINE = Kafka1(${name})
    SETTINGS kafka_max_block_size = 100, kafka_flush_interval_ms = 500;

    CREATE TABLE ${name}_dst (id UInt64) ENGINE = MergeTree ORDER BY id;

    CREATE MATERIALIZED VIEW ${name}_mv TO ${name}_dst AS SELECT * FROM ${name}_kafka;

    CREATE TABLE ${name}_out (id UInt64) ENGINE = Kafka1(${name}_out);
"

# The ids of the excluded topic were there before the table, so they would be read together with
# the first ids of the other topic. One more id shows that the table read the topics once more after that.
wait_for_rows 3
produce_ids "$OPEN_TOPIC" 0 4
wait_for_rows 4

echo "--- Only the topic that is not excluded is read ---"
$CLICKHOUSE_CLIENT -q "SELECT id FROM ${name}_dst ORDER BY id"

# The consumer can be between two assignments at the moment of a query.
assigned_topics="[]"
for _ in $(seq 1 60); do
    assigned_topics=$($CLICKHOUSE_CLIENT -q "
        SELECT arraySort(arrayDistinct(arrayMap(topic -> replaceOne(topic, '$TOPIC_PREFIX', 'TOPIC'), arrayFlatten(groupArray(assignments.topic)))))
        FROM system.kafka_consumers WHERE database = currentDatabase() AND table = '${name}_kafka'")
    [ "$assigned_topics" != "[]" ] && break
    sleep 1
done
echo "--- The topics of the assignment ---"
echo "$assigned_topics"

echo "--- Nothing is written to an excluded topic ---"
$CLICKHOUSE_CLIENT -q "INSERT INTO ${name}_out VALUES (1)" 2>&1 | grep -o -m1 "is in the list of excluded topics"
end_offset "$SECRET_TOPIC"
