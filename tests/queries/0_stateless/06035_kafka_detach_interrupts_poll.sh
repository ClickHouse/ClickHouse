#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: Kafka is not available in fast tests
# Tag no-replicated-database: the test uses a single-partition topic, and multiple replicas compete for partition assignment

# A table that is detached (or dropped, or stopped with the server) does not wait for its consumers
# that wait for a broker. The consumers of the test wait for the messages of an empty topic, with a poll
# of two minutes: `DETACH TABLE` waits for the streaming task, and the task ends its poll at once.
# It is the same wait as the one for a broker that takes connections and does not answer, which lasts
# as long as the timeouts of the client, whatever the timeout of the poll is.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
KAFKA_TOPIC=$(echo "${name}" | tr '_' '-')
KAFKA_BROKER="127.0.0.1:9092"
ENGINES="kafka kafka2"

cleanup()
{
    local exit_code=$?

    trap - EXIT INT TERM
    set +e

    # The order matters. A table that is dropped ends its polls at once, while the `DROP` of a view waits
    # for the block that its table is reading, which lasts as long as the polls of the test: two minutes
    # each. So a table that is still attached is dropped before its view, and a table that the test has
    # detached is attached again only when its view is not there: without a view it does not read.
    for engine in $ENGINES; do
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${name}_${engine}" 2>/dev/null
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${name}_${engine}_mv" 2>/dev/null
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${name}_${engine}_dst" 2>/dev/null
        $CLICKHOUSE_CLIENT -q "ATTACH TABLE ${name}_${engine}" 2>/dev/null
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${name}_${engine}" 2>/dev/null
        timeout 10 rpk topic delete "${KAFKA_TOPIC}-${engine}" --brokers "$KAFKA_BROKER" > /dev/null 2>&1
    done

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
    echo "Failed to create the topic. The last output of rpk: $out" >&2
    exit 1
}

# Writes one message, unless the topic already has it: a retry after a produce whose answer was lost
# does not write it twice.
produce_one()
{
    local topic=$1
    local deadline=$((SECONDS + 60))
    local out end
    while [ "$SECONDS" -lt "$deadline" ]; do
        out=$(timeout 10 rpk topic describe "$topic" -p --brokers "$KAFKA_BROKER" 2>&1)
        end=$(echo "$out" | awk 'NR == 1 { for (i = 1; i <= NF; ++i) if ($i == "HIGH-WATERMARK") n = i } $1 == "0" && n { print $n }')
        if [[ "$end" =~ ^[0-9]+$ ]]; then
            [ "$end" -ge 1 ] && return 0
            out=$(echo '{"id": 1}' | timeout 30 rpk topic produce "$topic" --brokers "$KAFKA_BROKER" 2>&1)
        fi
        sleep 1
    done
    echo "Failed to produce a message. The last output of rpk: $out" >&2
    exit 1
}

wait_for_rows()
{
    local table=$1
    local count
    for _ in $(seq 1 120); do
        count=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM ${table} SETTINGS max_execution_time = 5" 2>/dev/null || echo 0)
        [ "$count" -ge 1 ] && return 0
        sleep 1
    done
}

# The block of the message is complete when its offset is committed.
wait_for_commit()
{
    local table=$1
    local commits
    for _ in $(seq 1 300); do
        commits=$($CLICKHOUSE_CLIENT -q "
            SELECT sum(num_commits) FROM system.kafka_consumers
            WHERE database = currentDatabase() AND table = '${table}' SETTINGS max_execution_time = 5" 2>/dev/null)
        [ "${commits:-0}" -ge 1 ] && return 0
        sleep 0.2
    done
}

for engine in $ENGINES; do
    topic="${KAFKA_TOPIC}-${engine}"
    table="${name}_${engine}"
    create_topic "$topic"
    produce_one "$topic"

    table_engine=Kafka1
    keeper_settings=""
    if [ "$engine" = "kafka2" ]; then
        table_engine=Kafka2
        keeper_settings=", kafka_keeper_path = '/clickhouse/test/${name}', kafka_replica_name = '{replica}'"
    fi

    # Every message is a block, so the only message of the topic gets to the destination without
    # waiting for the end of the next poll, which does not come.
    $CLICKHOUSE_CLIENT -q "
        CREATE TABLE ${table} (id UInt64)
        ENGINE = $table_engine
        SETTINGS kafka_broker_list = '$KAFKA_BROKER',
                 kafka_topic_list = '$topic',
                 kafka_group_name = '${table}_group',
                 kafka_format = 'JSONEachRow',
                 kafka_max_block_size = 1,
                 kafka_poll_max_batch_size = 1,
                 kafka_poll_timeout_ms = 120000
                 ${keeper_settings};

        CREATE TABLE ${table}_dst (id UInt64) ENGINE = MergeTree ORDER BY id;

        CREATE MATERIALIZED VIEW ${table}_mv TO ${table}_dst AS SELECT * FROM ${table};
    "

    echo "--- ${engine}: the message is read ---"
    wait_for_rows "${table}_dst"
    $CLICKHOUSE_CLIENT -q "SELECT id FROM ${table}_dst ORDER BY id"

    # After the commit the streaming task goes on to the next block: it is inside the poll for the rest of
    # the two minutes. The pause is for the way from the commit to the poll: a task that has not got there
    # is stopped before it polls, so a pause that is too short does not fail the test.
    wait_for_commit "$table"
    sleep 2

    started=$SECONDS
    $CLICKHOUSE_CLIENT -q "DETACH TABLE ${table}"
    elapsed=$((SECONDS - started))
    if [ "$elapsed" -lt 60 ]; then
        echo "--- ${engine}: the table is detached without waiting for the poll ---"
    else
        echo "--- ${engine}: DETACH TABLE took ${elapsed} seconds ---"
    fi
done
