#!/usr/bin/env bash
# A part the coordinator of a distributed read selected can be merged away before a task takes its own
# snapshot. The task reads the merged-away part (Outdated, still on disk) instead of failing the query.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS old_parts_lifetime = 600, index_granularity = 100;
    CREATE TABLE t_final (k UInt64) ENGINE = ReplacingMergeTree ORDER BY k SETTINGS old_parts_lifetime = 600, index_granularity = 100;
    INSERT INTO t SELECT number FROM numbers(1000);
    INSERT INTO t_final SELECT number FROM numbers(1000);
"

stop_file="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_06321_stop"
rm -f "$stop_file"

# Each iteration replaces the only part of the table, so the previous one becomes Outdated.
# The inserted rows do not match the filter of the reads below.
function merge_loop()
{
    local table=$1
    while [ ! -f "$stop_file" ]; do
        $CLICKHOUSE_CLIENT -q "INSERT INTO $table VALUES (1000000); OPTIMIZE TABLE $table FINAL"
    done
}

merge_loop t &
merge_loop t_final &

# The read is split into tasks, which get the parts the coordinator selected. Every snapshot sleeps first,
# so a task takes its own snapshot about 2 seconds after the coordinator.
SETTINGS="make_distributed_plan = 1, distributed_plan_execute_locally = 1, enable_parallel_replicas = 0, max_rows_to_group_by = 0,
    distributed_plan_fallback_to_local_execution = 0, distributed_plan_max_rows_to_broadcast = 0,
    distributed_plan_default_reader_bucket_count = 2, merge_tree_storage_snapshot_sleep_ms = 2000"

$CLICKHOUSE_CLIENT -q "SELECT sum(k) FROM t WHERE k < 1000 SETTINGS $SETTINGS"
$CLICKHOUSE_CLIENT -q "SELECT sum(k) FROM t_final FINAL WHERE k < 1000 SETTINGS $SETTINGS"
# A filter on a virtual column makes the task select the parts of its snapshot by name.
$CLICKHOUSE_CLIENT -q "SELECT sum(k) FROM t WHERE k < 1000 AND _partition_id = 'all' SETTINGS $SETTINGS"

touch "$stop_file"
wait
rm -f "$stop_file"
