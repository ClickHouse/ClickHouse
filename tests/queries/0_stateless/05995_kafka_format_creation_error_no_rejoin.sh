#!/usr/bin/env bash
# Tags: no-fasttest, no-random-detach
# Tag no-fasttest: Kafka is not available in fast tests
# Tag no-random-detach: each poll of `system.kafka_consumers` reattaches the `Kafka` table and so creates a new
#   consumer with an empty list of exceptions, which never collects the three failed streaming cycles the test waits
#   for

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An input format that cannot be created made the consumer join its group and fetch a batch on every retry.

name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
topic=$(echo "${name}" | tr '_' '-')
broker="127.0.0.1:9092"

cleanup()
{
    local exit_code=$?

    trap - EXIT INT TERM
    set +e

    for table in mv kafka dst; do
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${name}_${table}" 2>/dev/null
    done
    timeout 10 rpk topic delete "$topic" --brokers "$broker" > /dev/null 2>&1

    exit $exit_code
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

rpk topic create "$topic" -p 1 --brokers "$broker" > /dev/null 2>&1
seq 1 10 | timeout 30 rpk topic produce "$topic" --brokers "$broker" > /dev/null 2>&1

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE ${name}_dst (id UInt64) ENGINE = Null;
    CREATE TABLE ${name}_kafka (id UInt64) ENGINE = Kafka
        SETTINGS kafka_broker_list = '${broker}', kafka_topic_list = '${topic}', kafka_group_name = '${name}',
                 kafka_format = 'Protobuf', kafka_schema = '${name}_missing.proto:M';
    CREATE MATERIALIZED VIEW ${name}_mv TO ${name}_dst AS SELECT id FROM ${name}_kafka;"

# Wait for three failed streaming cycles.
consumers="FROM system.kafka_consumers WHERE database = currentDatabase() AND table = '${name}_kafka'"
for _ in {1..600}; do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT length(exceptions.text) >= 3 ${consumers}" 2>/dev/null)" = 1 ] && break
    sleep 0.1
done

$CLICKHOUSE_CLIENT -q "SELECT num_messages_read, num_rebalance_assignments, length(exceptions.text) >= 3, exceptions.text[-1] LIKE '%CANNOT_PARSE_PROTOBUF_SCHEMA%' ${consumers}"
