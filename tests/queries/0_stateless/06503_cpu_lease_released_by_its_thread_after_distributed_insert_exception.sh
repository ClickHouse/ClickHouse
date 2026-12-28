#!/usr/bin/env bash
# Tags: no-parallel, shard
# Tag no-parallel: the server allows only one MASTER THREAD / WORKER THREAD resource at a time

# A distributed INSERT writes to a shard in a pool thread, which runs on a CPU slot of its own. When the shard answers
# with an exception, the same thread must give the slot back, not the thread that destroys the failed pipeline later:
# the CPU time spent on a slot is measured by the CPU clock of the thread that runs on it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -nm -q "
    DROP TABLE IF EXISTS t_shard;
    DROP WORKLOAD IF EXISTS 06503_wl;
    DROP RESOURCE IF EXISTS 06503_cpu;
    CREATE RESOURCE 06503_cpu (MASTER THREAD, WORKER THREAD);
    CREATE WORKLOAD 06503_wl;
    CREATE TABLE t_shard (a UInt32, CONSTRAINT c CHECK a < 10) ENGINE = MergeTree ORDER BY a;
"

# Own trace, so that only the spans of the query below are counted
trace_id=$($CLICKHOUSE_CLIENT -q "SELECT lower(hex(reverse(reinterpretAsString(generateUUIDv4()))))")

# 127.0.0.2 is not a local address of the server, so a pool thread sends the data over the network
$CLICKHOUSE_CLIENT --opentelemetry-traceparent "00-$trace_id-0000000000000073-01" \
    --workload=06503_wl --use_concurrency_control=1 --max_threads=1 --max_insert_threads=1 --async_insert=0 \
    --opentelemetry_trace_cpu_scheduling=1 \
    -q "INSERT INTO FUNCTION remote('127.0.0.2', $CLICKHOUSE_DATABASE.t_shard) VALUES (1), (100)" 2>&1 | grep -o -m1 "VIOLATED_CONSTRAINT"

# CPU_LEASE_START is written by the thread that runs on the slot. The thread that releases it writes CPU_LEASE_STOP, or
# CPU_LEASE_DOWNSCALED if it tries to renew the slot after the query has failed (a slow thread does).
# Every slot is released before the client gets the exception.
$CLICKHOUSE_CLIENT -nm -q "
    SYSTEM FLUSH LOGS opentelemetry_span_log;

    SELECT
        countIf(notEmpty(stop_threads)) >= 2 AS several_slots_released,
        countIf(NOT hasAll(start_threads, stop_threads)) AS slots_released_by_another_thread
    FROM
    (
        SELECT
            attribute['lease_id'] AS lease_id,
            groupUniqArrayIf(attribute['clickhouse.thread_id'], operation_name = 'CPU_LEASE_START') AS start_threads,
            groupUniqArrayIf(attribute['clickhouse.thread_id'], operation_name IN ('CPU_LEASE_STOP', 'CPU_LEASE_DOWNSCALED')) AS stop_threads
        FROM system.opentelemetry_span_log
        WHERE finish_date >= yesterday() AND trace_id = UUIDNumToString(toFixedString(unhex('$trace_id'), 16))
        GROUP BY lease_id
    )
    FORMAT TSVWithNames;

    DROP TABLE t_shard;
    DROP WORKLOAD 06503_wl;
    DROP RESOURCE 06503_cpu;
"
