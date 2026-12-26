#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: Kafka is not available in fast tests.
# Tag no-replicated-database: SQL named collections are local to the server.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e -o pipefail
name=$CLICKHOUSE_TEST_UNIQUE_NAME
topic=${name//_/-}
broker=127.0.0.1:9092

cleanup()
{
    for mode in enabled disabled; do
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${name}_${mode}; DROP NAMED COLLECTION IF EXISTS ${name}_${mode}" >/dev/null
    done
    timeout 10 rpk topic delete "$topic" --brokers "$broker" >/dev/null
}
trap cleanup EXIT

timeout 30 rpk topic create "$topic" -p 1 --brokers "$broker" >/dev/null
printf '1\n2\n3\n' | timeout 30 rpk topic produce "$topic" --brokers "$broker" >/dev/null

for mode in enabled disabled; do
    table=${name}_${mode}
    interval=""
    if [[ $mode == disabled ]]; then
        interval=", \`kafka.statistics.interval.ms\` = '0'"
    fi
    $CLICKHOUSE_CLIENT --allow_kafka_offsets_storage_in_keeper 1 -q "
        CREATE NAMED COLLECTION ${table} AS kafka_broker_list = '${broker}', kafka_topic_list = '${topic}',
            kafka_group_name = '${table}', kafka_format = 'TSV', \`kafka.auto.offset.reset\` = 'earliest' ${interval};
        CREATE TABLE ${table} (x UInt8) ENGINE = Kafka(${table})
            SETTINGS kafka_keeper_path = '/clickhouse/test/${table}', kafka_replica_name = '{replica}',
                     kafka_poll_max_batch_size = 1, kafka_commit_on_select = 1;"

    # Read one message so the last fetch sees an end offset of three and a reader position of one.
    rows=""
    deadline=$((SECONDS + 60))
    while [[ -z $rows && $SECONDS -lt $deadline ]]; do
        rows=$($CLICKHOUSE_CLIENT -q "SELECT x FROM ${table} SETTINGS stream_like_engine_allow_direct_select = 1")
    done
    [[ $rows == 1 ]]
    if [[ $mode == enabled ]]; then
        $CLICKHOUSE_CLIENT -q "SELECT JSONExtractString(rdkafka_stat, 'type'),
            JSONExtractInt(part, 'hi_offset'), JSONExtractInt(part, 'app_offset'), JSONExtractInt(part, 'consumer_lag'),
            JSONExtractInt(part, 'committed_offset'), JSONExtractUInt(part, 'rxmsgs'), JSONExtractUInt(part, 'rxbytes'),
            JSONExtractUInt(rdkafka_stat, 'rxmsg_bytes'), JSONExtractUInt(rdkafka_stat, 'fetch_requests') > 0,
            JSONExtractInt(part, 'next_offset') - JSONExtractInt(part, 'app_offset') = JSONExtractUInt(part, 'fetchq_cnt'),
            JSONHas(rdkafka_stat, 'cgrp')
            FROM (SELECT rdkafka_stat, JSONExtractRaw(rdkafka_stat, 'topics', '${topic}', 'partitions', '0') AS part
                  FROM system.kafka_consumers WHERE database = currentDatabase() AND table = '${table}')"

        # The first snapshot predates the first commit. After consuming the topic, an empty poll
        # must report the final offset committed to Keeper, even though it returned no records.
        committed=""
        deadline=$((SECONDS + 60))
        while [[ $committed != 3 && $SECONDS -lt $deadline ]]; do
            $CLICKHOUSE_CLIENT -q "SELECT x FROM ${table} SETTINGS stream_like_engine_allow_direct_select = 1 FORMAT Null"
            committed=$($CLICKHOUSE_CLIENT -q "SELECT JSONExtractInt(rdkafka_stat, 'topics', '${topic}', 'partitions', '0', 'committed_offset')
                FROM system.kafka_consumers WHERE database = currentDatabase() AND table = '${table}'")
        done
        echo "$committed"
    else
        $CLICKHOUSE_CLIENT -q "SELECT empty(rdkafka_stat) FROM system.kafka_consumers WHERE database = currentDatabase() AND table = '${table}'"
    fi
done
