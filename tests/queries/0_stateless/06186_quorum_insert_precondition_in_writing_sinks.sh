#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database, no-shared-merge-tree
# Tag no-replicated-database: the replicas are created with explicit replica names
# Tag no-shared-merge-tree: no quorum

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Pin the number of parallel insert streams (as 04652 does) and keep the insert-time Keeper fault
# injection, whose retries repeat the requests, out of the counts.
SETTINGS="--max_threads=8 --max_insert_threads=8 --max_threads_min_free_memory_per_thread=0 --max_insert_threads_min_free_memory_per_thread=0 --insert_quorum=2 --insert_quorum_parallel=1 --insert_keeper_fault_injection_probability=0"

for r in 1 2 3; do
    $CLICKHOUSE_CLIENT -q "CREATE TABLE quorum_precondition_r$r (k UInt64, v String) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/test_quorum_precondition', 'r$r') ORDER BY k"
done
replicas_path="/clickhouse/tables/$CLICKHOUSE_DATABASE/test_quorum_precondition/replicas"

# The INSERT writes through eight sinks.
$CLICKHOUSE_CLIENT $SETTINGS --async_insert=0 -q "EXPLAIN PIPELINE INSERT INTO quorum_precondition_r1 SELECT 1, 'a'" | grep -c "ReplicatedMergeTreeSink"

# One row reaches one of them, and only that sink checks the quorum.
sync_query_id="${CLICKHOUSE_DATABASE}_sync_${RANDOM}${RANDOM}"
$CLICKHOUSE_CLIENT $SETTINGS --async_insert=0 --query_id="$sync_query_id" -q "INSERT INTO quorum_precondition_r1 SELECT 1, 'a'"

# An asynchronous insert is flushed through one sink, which still checks.
async_query_id="${CLICKHOUSE_DATABASE}_async_${RANDOM}${RANDOM}"
$CLICKHOUSE_CLIENT $SETTINGS --async_insert=1 --wait_for_async_insert=1 --query_id="$async_query_id" -q "INSERT INTO quorum_precondition_r1 VALUES (2, 'b')"

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS zookeeper_log, asynchronous_insert_log"

$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper_log WHERE event_date >= yesterday() AND query_id = '$sync_query_id' AND type = 'Request' AND op_num = 'List' AND path = '$replicas_path'"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper_log WHERE event_date >= yesterday() AND type = 'Request' AND op_num = 'List' AND path = '$replicas_path' AND query_id IN (SELECT flush_query_id FROM system.asynchronous_insert_log WHERE event_date >= yesterday() AND query_id = '$async_query_id')"

$CLICKHOUSE_CLIENT -q "SELECT count() FROM quorum_precondition_r1"

for r in 1 2 3; do
    $CLICKHOUSE_CLIENT -q "DROP TABLE quorum_precondition_r$r SYNC"
done
