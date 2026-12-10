#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-replicated-database, no-random-detach
# Tag no-fasttest: Kafka is not available in fast tests
# Tag no-parallel: the test enables a failpoint, and it acts on every Kafka table of the server
# Tag no-replicated-database: named collections created by SQL are not replicated
# Tag no-random-detach: `SYSTEM WAIT FAILPOINT ... PAUSE` first detaches the `Kafka` table, and its shutdown waits for
#   the heartbeat task of the first consumer, already parked at the fail point, until `timeout 120` kills the client

# The consumers of a Kafka table keep their sessions in the consumer group with heartbeats, and a
# heartbeat waits for the answer of the group coordinator. When the heartbeat of one consumer of
# a table gets no answer, the other consumers of the table must go on with theirs: otherwise the
# coordinator removes them from the group as well, and the group rebalances.

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
topic=$(echo "${name}" | tr '_' '-')
broker="127.0.0.1:9092"
failpoint="storage_kafka_pause_heartbeat_of_first_consumer"

cleanup()
{
    local exit_code=$?

    trap - EXIT INT TERM
    set +e

    # First of all: a table cannot be dropped while its heartbeat is paused.
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS ${name}_mv;
        DROP TABLE IF EXISTS ${name}_kafka;
        DROP TABLE IF EXISTS ${name}_dst;
        DROP NAMED COLLECTION IF EXISTS ${name}_collection;" 2>/dev/null
    timeout 10 rpk topic delete "$topic" --brokers "$broker" > /dev/null 2>&1

    exit $exit_code
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# On a loaded runner the broker can be briefly unavailable, so the creation of the topic is retried.
created=0
deadline=$((SECONDS + 60))
while [ "$SECONDS" -lt "$deadline" ]; do
    if create_out=$(timeout 10 rpk topic create "$topic" -p 3 --brokers "$broker" 2>&1) \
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

# The session is long, so that the consumer whose heartbeats are paused stays in the group during
# the test, and the group does not rebalance.
$CLICKHOUSE_CLIENT -q "
    CREATE NAMED COLLECTION ${name}_collection AS
        kafka_broker_list = '${broker}',
        kafka_topic_list = '${topic}',
        kafka_group_name = '${name}_group',
        kafka_format = 'JSONEachRow',
        \`kafka.session.timeout.ms\` = '120000',
        \`kafka.heartbeat.interval.ms\` = '100',
        \`kafka.statistics.interval.ms\` = '100';

    CREATE TABLE ${name}_dst (id UInt64) ENGINE = Null;
    CREATE TABLE ${name}_kafka (id UInt64) ENGINE = Kafka(${name}_collection)
        SETTINGS kafka_num_consumers = 3, kafka_thread_per_consumer = 1, kafka_flush_interval_ms = 500;
    CREATE MATERIALIZED VIEW ${name}_mv TO ${name}_dst AS SELECT id FROM ${name}_kafka;"

# The numbers of heartbeats that the consumers of the table have sent, in the order of the consumers.
heartbeats()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT arrayStringConcat(groupArray(toString(JSONExtractUInt(rdkafka_stat, 'cgrp', 'heartbeats'))), ' ')
        FROM (SELECT rdkafka_stat FROM system.kafka_consumers WHERE database = currentDatabase() AND table = '${name}_kafka' ORDER BY consumer_id)" 2>/dev/null
}

# How many consumers have sent at least this many heartbeats more than they had sent before.
count_advanced()
{
    local threshold=$1
    local -a before=($2)
    local -a now=($3)
    local advanced=0
    for i in 0 1 2; do
        [ -n "${before[$i]}" ] && [ -n "${now[$i]}" ] && [ $((now[i] - before[i])) -ge "$threshold" ] && advanced=$((advanced + 1))
    done
    echo "$advanced"
}

# Wait until all the three consumers are members of the group and send heartbeats.
joined=0
deadline=$((SECONDS + 120))
while [ "$SECONDS" -lt "$deadline" ]; do
    if [ "$(count_advanced 3 "0 0 0" "$(heartbeats)")" = 3 ]; then
        joined=1
        break
    fi
    sleep 0.2
done
if [ "$joined" -ne 1 ]; then
    echo "The consumers have not joined the group. Heartbeats: $(heartbeats)" >&2
    exit 1
fi

# From now on the heartbeat of the first consumer of every Kafka table waits, as if for an answer that does not come.
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT ${failpoint}"
if ! timeout 120 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT ${failpoint} PAUSE"; then
    echo "The heartbeat of the first consumer has not reached the failpoint" >&2
    exit 1
fi

# The other two consumers send heartbeats every 100 ms. Fifty of them is far more than what the
# statistics of a consumer can be behind by, so a consumer that has that many more does send them.
before=$(heartbeats)
advanced=0
deadline=$((SECONDS + 120))
while [ "$SECONDS" -lt "$deadline" ]; do
    advanced=$(count_advanced 50 "$before" "$(heartbeats)")
    [ "$advanced" -ge 2 ] && break
    sleep 0.2
done

if [ "$advanced" -ge 2 ]; then
    echo "The other consumers send heartbeats while the heartbeat of the first one waits"
else
    echo "Only ${advanced} consumers send heartbeats while the heartbeat of the first one waits. Before: ${before}, now: $(heartbeats)"
fi
