#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: Kafka is not available in fast tests
# Tag no-replicated-database: named collections created by SQL are not replicated, and the test uses
# a single-partition topic, for which multiple replicas compete

# The Kafka property `group.id` replaces `kafka_group_name` as the consumer group of a table. A table with
# the offsets in Keeper is not a member of the group, but it uses the offsets of the group: a partition
# without an offset in Keeper starts where the group is, and every committed offset is copied to the group.
# Both have to be the group of the property, not the one of the table setting.

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
KAFKA_TOPIC=$(echo "${name}" | tr '_' '-')
DECLARED_GROUP="${name}_declared"
EFFECTIVE_GROUP="${name}_effective"
KAFKA_BROKER="127.0.0.1:9092"
KEEPER_PATH="/clickhouse/test/${name}"

cleanup()
{
    local exit_code=$?

    trap - EXIT INT TERM
    set +e

    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS ${name}_mv;
        DROP TABLE IF EXISTS ${name}_dst;
        DROP TABLE IF EXISTS ${name}_kafka;
        DROP NAMED COLLECTION IF EXISTS ${name};" 2>/dev/null
    timeout 10 rpk topic delete "$KAFKA_TOPIC" --brokers "$KAFKA_BROKER" > /dev/null 2>&1
    timeout 10 rpk group delete "$EFFECTIVE_GROUP" "$DECLARED_GROUP" --brokers "$KAFKA_BROKER" > /dev/null 2>&1

    exit $exit_code
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# On a loaded runner the broker can be briefly unavailable, so every broker operation is retried
# until its result is visible or a budget is exhausted, and the budgets stay below the timeout of the test.

# Prints the end offset of partition 0, or fails with the output of rpk.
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

# Produces the ids [first..last]: the id N gets the offset N - 1, so the end offset tells what is
# already written, and a retry after a partial produce does not write an id twice.
produce_ids()
{
    local first=$1 last=$2
    local deadline=$((SECONDS + 60))
    local out end start
    while [ "$SECONDS" -lt "$deadline" ]; do
        if ! end=$(end_offset); then
            out=$end
            sleep 1
            continue
        fi
        [ "$end" -ge "$last" ] && return 0
        start=$((end + 1))
        [ "$start" -lt "$first" ] && start=$first
        out=$(seq "$start" "$last" | while read -r i; do echo "{\"id\": $i}"; done \
            | timeout 30 rpk topic produce "$KAFKA_TOPIC" --brokers "$KAFKA_BROKER" 2>&1)
        sleep 1
    done
    echo "Failed to produce the ids [$first..$last]. The last output of rpk: $out" >&2
    exit 1
}

# Prints the offset that the group has for partition 0 of the topic, `none` when it has no offset for it,
# or fails with the output of rpk.
group_offset()
{
    local group=$1 out v
    if ! out=$(timeout 10 rpk group describe "$group" --brokers "$KAFKA_BROKER" 2>&1) || ! echo "$out" | grep -q "^GROUP"; then
        echo "$out"
        return 1
    fi
    v=$(echo "$out" | awk -v topic="$KAFKA_TOPIC" \
        '$1 == "TOPIC" { for (i = 1; i <= NF; ++i) if ($i == "CURRENT-OFFSET") n = i } $1 == topic && $2 == "0" && n { print $n }')
    if [[ "$v" =~ ^[0-9]+$ ]]; then
        echo "$v"
    else
        echo "none"
    fi
}

# Waits until the group has the offset for partition 0 of the topic.
wait_for_group_offset()
{
    local group=$1 expected=$2
    local deadline=$((SECONDS + 60))
    local out
    while [ "$SECONDS" -lt "$deadline" ]; do
        if out=$(group_offset "$group") && [ "$out" = "$expected" ]; then
            return 0
        fi
        sleep 1
    done
    echo "The group $group does not have the offset $expected. The last state: $out" >&2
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

# The group of the property has read the ids 1..3. The group of the table setting has no offsets.
produce_ids 1 3
deadline=$((SECONDS + 60))
while [ "$SECONDS" -lt "$deadline" ]; do
    if seek_out=$(group_offset "$EFFECTIVE_GROUP") && [ "$seek_out" = "3" ]; then
        break
    fi
    seek_out=$(timeout 10 rpk group seek "$EFFECTIVE_GROUP" --to end --topics "$KAFKA_TOPIC" --allow-new-topics --brokers "$KAFKA_BROKER" 2>&1)
    sleep 1
done
wait_for_group_offset "$EFFECTIVE_GROUP" 3

$CLICKHOUSE_CLIENT --allow_kafka_offsets_storage_in_keeper 1 -q "
    CREATE NAMED COLLECTION ${name} AS
        kafka_broker_list = '$KAFKA_BROKER',
        kafka_topic_list = '$KAFKA_TOPIC',
        kafka_group_name = '$DECLARED_GROUP',
        kafka_format = 'JSONEachRow',
        \`kafka.group_id\` = '$EFFECTIVE_GROUP';

    CREATE TABLE ${name}_kafka (id UInt64)
    ENGINE = Kafka(${name})
    SETTINGS kafka_max_block_size = 100,
             kafka_flush_interval_ms = 500,
             kafka_keeper_path = '$KEEPER_PATH',
             kafka_replica_name = '{replica}';

    CREATE TABLE ${name}_dst (id UInt64) ENGINE = MergeTree ORDER BY id;

    CREATE MATERIALIZED VIEW ${name}_mv TO ${name}_dst AS
    SELECT * FROM ${name}_kafka;
"

produce_ids 4 5
wait_for_rows 2
echo "--- The table reads after the offset of the group of the property ---"
$CLICKHOUSE_CLIENT -q "SELECT id FROM ${name}_dst ORDER BY id"

wait_for_group_offset "$EFFECTIVE_GROUP" 5
echo "--- The offset of the group of the property ---"
group_offset "$EFFECTIVE_GROUP"
echo "--- The offset of the group of the table setting ---"
group_offset "$DECLARED_GROUP"
