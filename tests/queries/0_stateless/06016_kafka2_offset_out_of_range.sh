#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: Kafka is not available in fast tests
# Tag no-replicated-database: the test uses a single-partition topic, and multiple replicas compete for partition assignment

# The offset that a table with the offsets in Keeper committed can stop being valid: the retention
# of the topic deletes the records while the table does not read it. The table continues from
# the earliest offset that still exists (`auto.offset.reset`), it does not stay at the old one forever.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

KAFKA_TOPIC=$(echo "${CLICKHOUSE_TEST_UNIQUE_NAME}" | tr '_' '-')
KAFKA_GROUP="${CLICKHOUSE_TEST_UNIQUE_NAME}_group"
KAFKA_BROKER="127.0.0.1:9092"
KEEPER_PATH="/clickhouse/test/${CLICKHOUSE_TEST_UNIQUE_NAME}"

cleanup()
{
    local exit_code=$?

    trap - EXIT INT TERM
    set +e

    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${CLICKHOUSE_TEST_UNIQUE_NAME}_mv" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${CLICKHOUSE_TEST_UNIQUE_NAME}_dst" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${CLICKHOUSE_TEST_UNIQUE_NAME}_kafka" 2>/dev/null
    timeout 10 rpk topic delete "$KAFKA_TOPIC" --brokers "$KAFKA_BROKER" > /dev/null 2>&1

    exit $exit_code
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# On a loaded runner the broker can be briefly unavailable, so every broker operation is retried
# until its result is visible or a budget is exhausted, and the budgets stay below the timeout of the test.

# Prints the given column of the description of partition 0, or fails with the output of rpk.
partition_offset()
{
    local column=$1 out v
    out=$(timeout 10 rpk topic describe "$KAFKA_TOPIC" -p --brokers "$KAFKA_BROKER" 2>&1)
    v=$(echo "$out" | awk -v column="$column" 'NR == 1 { for (i = 1; i <= NF; ++i) if ($i == column) n = i } $1 == "0" && n { print $n }')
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
        if ! end=$(partition_offset HIGH-WATERMARK); then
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

# Deletes the records before the offset.
trim_prefix()
{
    local offset=$1
    local deadline=$((SECONDS + 60))
    local out start
    while [ "$SECONDS" -lt "$deadline" ]; do
        if start=$(partition_offset LOG-START-OFFSET) && [ "$start" -ge "$offset" ]; then
            return 0
        fi
        out=$(timeout 10 rpk topic trim-prefix "$KAFKA_TOPIC" --offset "$offset" --no-confirm --brokers "$KAFKA_BROKER" 2>&1)
        sleep 1
    done
    echo "Failed to delete the records before the offset $offset. The last output of rpk: $out" >&2
    exit 1
}

wait_for_rows()
{
    local expected=$1
    local count
    for _ in $(seq 1 120); do
        count=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM ${CLICKHOUSE_TEST_UNIQUE_NAME}_dst SETTINGS max_execution_time = 5" 2>/dev/null || echo 0)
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

produce_ids 1 3

$CLICKHOUSE_CLIENT --allow_kafka_offsets_storage_in_keeper 1 -q "
    CREATE TABLE ${CLICKHOUSE_TEST_UNIQUE_NAME}_kafka (id UInt64)
    ENGINE = Kafka
    SETTINGS kafka_broker_list = '$KAFKA_BROKER',
             kafka_topic_list = '$KAFKA_TOPIC',
             kafka_group_name = '$KAFKA_GROUP',
             kafka_format = 'JSONEachRow',
             kafka_max_block_size = 100,
             kafka_flush_interval_ms = 500,
             kafka_keeper_path = '$KEEPER_PATH',
             kafka_replica_name = '{replica}';

    CREATE TABLE ${CLICKHOUSE_TEST_UNIQUE_NAME}_dst (id UInt64) ENGINE = MergeTree ORDER BY id;

    CREATE MATERIALIZED VIEW ${CLICKHOUSE_TEST_UNIQUE_NAME}_mv TO ${CLICKHOUSE_TEST_UNIQUE_NAME}_dst AS
    SELECT * FROM ${CLICKHOUSE_TEST_UNIQUE_NAME}_kafka;
"

wait_for_rows 3
echo "--- The offset 3 is committed ---"
$CLICKHOUSE_CLIENT -q "SELECT id FROM ${CLICKHOUSE_TEST_UNIQUE_NAME}_dst ORDER BY id"

# The table does not read the topic while the ids 4..9 are written and the ids up to 6 are deleted:
# the committed offset, 3, is now before the first offset of the partition, 6.
$CLICKHOUSE_CLIENT -q "DETACH TABLE ${CLICKHOUSE_TEST_UNIQUE_NAME}_kafka"
produce_ids 4 9
trim_prefix 6
$CLICKHOUSE_CLIENT -q "ATTACH TABLE ${CLICKHOUSE_TEST_UNIQUE_NAME}_kafka"

wait_for_rows 6
echo "--- The ids that were not deleted are read ---"
$CLICKHOUSE_CLIENT -q "SELECT id FROM ${CLICKHOUSE_TEST_UNIQUE_NAME}_dst ORDER BY id"
