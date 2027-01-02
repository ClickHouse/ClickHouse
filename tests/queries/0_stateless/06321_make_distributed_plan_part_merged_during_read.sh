#!/usr/bin/env bash
# A part the coordinator of a distributed read selected can be merged away before a task takes its own
# snapshot. The task reads the merged-away part (Outdated, still on disk) instead of failing the query.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS old_parts_lifetime = 600, index_granularity = 100;
    CREATE TABLE t_final (k UInt64) ENGINE = ReplacingMergeTree ORDER BY k SETTINGS old_parts_lifetime = 600, index_granularity = 100;
    CREATE TABLE t_defaults (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS old_parts_lifetime = 600, index_granularity = 100;
    SYSTEM STOP MERGES t_defaults;
    INSERT INTO t SELECT number FROM numbers(1000);
    INSERT INTO t_final SELECT number FROM numbers(1000);
    INSERT INTO t_defaults SELECT number FROM numbers(1000);
    ALTER TABLE t_defaults ADD COLUMN x String DEFAULT toString(rand64());
    ALTER TABLE t_defaults ADD COLUMN y String DEFAULT x;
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
# so a task takes its own snapshot about 2 seconds after the coordinator. The cases run concurrently.
SETTINGS="make_distributed_plan = 1, distributed_plan_execute_locally = 1, enable_parallel_replicas = 0, max_rows_to_group_by = 0,
    distributed_plan_fallback_to_local_execution = 0, distributed_plan_max_rows_to_broadcast = 0,
    distributed_plan_default_reader_bucket_count = 2"

out_prefix="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_06321_out"
$CLICKHOUSE_CLIENT -q "SELECT sum(k) FROM t WHERE k < 1000 SETTINGS $SETTINGS, merge_tree_storage_snapshot_sleep_ms = 2000" > "${out_prefix}_1" 2>&1 &
read_pids="$!"
$CLICKHOUSE_CLIENT -q "SELECT sum(k) FROM t_final FINAL WHERE k < 1000 SETTINGS $SETTINGS, merge_tree_storage_snapshot_sleep_ms = 2000" > "${out_prefix}_2" 2>&1 &
read_pids="$read_pids $!"
# A filter on a virtual column makes the task select the parts of its snapshot by name.
$CLICKHOUSE_CLIENT -q "SELECT sum(k) FROM t WHERE k < 1000 AND _partition_id = 'all' SETTINGS $SETTINGS, merge_tree_storage_snapshot_sleep_ms = 2000" > "${out_prefix}_3" 2>&1 &
read_pids="$read_pids $!"

# The Outdated part of `t_defaults` lacks `x` and `y`, which its successor stores. A lazy read of `y` would fill them
# again with other random values than the ones the filter saw, so the task does not read that part: no odd `y` is
# returned. The merge runs after the coordinator's snapshot and before the tasks' ones.
(sleep 4.5; $CLICKHOUSE_CLIENT -q "SYSTEM START MERGES t_defaults; INSERT INTO t_defaults (k) VALUES (1000000); OPTIMIZE TABLE t_defaults FINAL") &
out=$($CLICKHOUSE_CLIENT -q "SELECT y FROM t_defaults WHERE k < 1000 AND toUInt64(x) % 2 = 0 ORDER BY k DESC LIMIT 10
    SETTINGS $SETTINGS, merge_tree_storage_snapshot_sleep_ms = 3000,
    query_plan_optimize_lazy_materialization = 1, query_plan_max_limit_for_lazy_materialization = 10" 2>&1)

# shellcheck disable=SC2086
wait $read_pids
touch "$stop_file"
wait
rm -f "$stop_file"

cat "${out_prefix}_1" "${out_prefix}_2" "${out_prefix}_3"
if grep -q "a lazy read would compute other values" <<< "$out" || { [ "$(grep -cE '^[0-9]+$' <<< "$out")" = 10 ] && ! grep -qE '[13579]$' <<< "$out"; }; then
    echo ok
else
    echo "$out"
fi

$CLICKHOUSE_CLIENT -q "DROP TABLE t; DROP TABLE t_final; DROP TABLE t_defaults"
