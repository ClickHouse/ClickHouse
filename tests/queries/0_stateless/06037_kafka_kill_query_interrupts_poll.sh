#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-random-detach
# Tag no-fasttest: Kafka is not available in fast tests
# Tag no-replicated-database: the test uses a single-partition topic, and multiple replicas compete for partition assignment
# Tag no-random-detach: a DETACH/ATTACH of the Kafka table restarts its consumers, and the query may end before `KILL QUERY`

# A query that reads from a Kafka table and is cancelled does not wait for the brokers. The queries of the
# test read an empty topic with a poll of two minutes: `KILL QUERY` waits for the query, and the query ends
# its poll at once. It is the same wait as the one for a broker that takes connections and does not answer,
# which lasts as long as the timeouts of the client, whatever the timeout of the poll is.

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

    for engine in $ENGINES; do
        $CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id = '${name}_${engine}' SYNC" > /dev/null 2>&1
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${name}_${engine}" 2>/dev/null
        timeout 10 rpk topic delete "${KAFKA_TOPIC}-${engine}" --brokers "$KAFKA_BROKER" > /dev/null 2>&1
    done
    wait

    exit $exit_code
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# On a loaded runner the broker can be briefly unavailable, so the creation of a topic is retried
# until it succeeds or a budget is exhausted, and the budget stays below the timeout of the test.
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

# Starts the query that reads the table and waits until it runs. A query that ends at once, because the broker
# was briefly unavailable and there was nothing to wait for, is started again.
start_query()
{
    local table=$1
    local query_id=$2
    local deadline=$((SECONDS + 60))
    local pid count
    while [ "$SECONDS" -lt "$deadline" ]; do
        $CLICKHOUSE_CLIENT --query_id "$query_id" -q "
            SELECT * FROM ${table} SETTINGS stream_like_engine_allow_direct_select = 1" > /dev/null 2>&1 &
        pid=$!
        while kill -0 "$pid" 2>/dev/null && [ "$SECONDS" -lt "$deadline" ]; do
            count=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE query_id = '${query_id}' SETTINGS max_execution_time = 5" 2>/dev/null)
            [ "${count:-0}" -ge 1 ] && return 0
            sleep 0.2
        done
        sleep 1
    done
    echo "The query ${query_id} did not start" >&2
    exit 1
}

# The consumer of the query has the partition of the topic: what is left on its way to the wait is to ask
# for the offset and to send a fetch. A query that is cancelled before it gets to the wait is cancelled as
# well, so the test does not fail when the wait of this function is over too early.
wait_for_assignment()
{
    local table=$1
    local assigned
    for _ in $(seq 1 300); do
        assigned=$($CLICKHOUSE_CLIENT -q "
            SELECT sum(length(assignments.topic)) FROM system.kafka_consumers
            WHERE database = currentDatabase() AND table = '${table}' SETTINGS max_execution_time = 5" 2>/dev/null)
        [ "${assigned:-0}" -ge 1 ] && return 0
        sleep 0.2
    done
}

for engine in $ENGINES; do
    topic="${KAFKA_TOPIC}-${engine}"
    table="${name}_${engine}"
    query_id="${name}_${engine}"
    create_topic "$topic"

    keeper_settings=""
    if [ "$engine" = "kafka2" ]; then
        keeper_settings=", kafka_keeper_path = '/clickhouse/test/${name}', kafka_replica_name = '{replica}'"
    fi

    $CLICKHOUSE_CLIENT --allow_kafka_offsets_storage_in_keeper 1 -q "
        CREATE TABLE ${table} (id UInt64)
        ENGINE = Kafka
        SETTINGS kafka_broker_list = '$KAFKA_BROKER',
                 kafka_topic_list = '$topic',
                 kafka_group_name = '${table}_group',
                 kafka_format = 'JSONEachRow',
                 kafka_poll_timeout_ms = 120000
                 ${keeper_settings};
    "

    # There is nothing to read: the query waits inside the poll for the two minutes.
    start_query "$table" "$query_id"
    wait_for_assignment "$table"

    started=$SECONDS
    $CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id = '${query_id}' SYNC" > /dev/null
    wait
    elapsed=$((SECONDS - started))
    if [ "$elapsed" -lt 60 ]; then
        echo "--- ${engine}: the query is cancelled without waiting for the poll ---"
    else
        echo "--- ${engine}: KILL QUERY took ${elapsed} seconds ---"
    fi
done
