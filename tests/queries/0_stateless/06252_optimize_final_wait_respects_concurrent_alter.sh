#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest, no-replicated-database, no-shared-merge-tree, no-random-detach
# Tag no-parallel: pauses and waits on server-wide fail points (the one in merges pauses the merges of every table with a projection)
# Tag no-random-detach: the reattachment waits for the query paused on a fail point

# An `ALTER` that commits while `OPTIMIZE ... FINAL` waits for an already running merge must be respected by
# the merge `OPTIMIZE` runs after the wait: a column renamed during the wait keeps its values, and so does a
# column added during the wait. `OPTIMIZE ... DEDUPLICATE` resolved its columns and checked the projections
# when it started, so it does not merge after the columns or projections changed: before the table read its
# structure (also through an `Alias` table), during its wait or while it merged another partition. It still
# merges when nothing changed.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function on_exit()
{
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT merge_task_projection_stage_pause"
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT optimize_query_pause_before_storage_call"
}
trap on_exit EXIT

# The first `OPTIMIZE` pauses in its merge, the second one waits for it. The optional second and third
# arguments replace `FINAL` in the second and in the first `OPTIMIZE`.
function start_optimize_waiting_for_a_merge()
{
    local table=$1
    local victim_arguments=${2:-FINAL}
    local holder_arguments=${3:-FINAL}
    waiting_query_id="${CLICKHOUSE_DATABASE}_${table}_waiting_$(random_str 10)"

    $CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT merge_task_projection_stage_pause"
    $CLICKHOUSE_CLIENT --query "SYSTEM START MERGES $table"
    $CLICKHOUSE_CLIENT --query "OPTIMIZE TABLE $table $holder_arguments" &
    $CLICKHOUSE_CLIENT --query "SYSTEM WAIT FAILPOINT merge_task_projection_stage_pause PAUSE"

    $CLICKHOUSE_CLIENT --query_id "$waiting_query_id" --query "OPTIMIZE TABLE $table $victim_arguments" &

    local waiting=0
    for _ in {1..600}; do
        waiting=$($CLICKHOUSE_CLIENT --query "
            SYSTEM FLUSH LOGS text_log;
            SELECT count() > 0 FROM system.text_log
            WHERE event_date >= yesterday() AND event_time >= now() - 600 AND query_id = '$waiting_query_id'
                AND message LIKE 'Waiting for currently running merges%'")
        [ "$waiting" = "1" ] && break
        sleep 0.1
    done
    echo "optimize waits: $waiting"
}

# Whether the waiting `OPTIMIZE` merged after the wait.
function check_waiting_optimize_merged()
{
    local merged
    merged=$($CLICKHOUSE_CLIENT --query "
        SYSTEM FLUSH LOGS query_log;
        SELECT count() > 0 FROM system.query_log
        WHERE event_date >= yesterday() AND query_id = '$waiting_query_id'
            AND current_database = currentDatabase()
            AND type = 'QueryFinish' AND ProfileEvents['MergedRows'] > 0")
    echo "optimize merges after the wait: $merged"
}

# A column renamed during the wait.
$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t_rename (id UInt64, d String DEFAULT '', PROJECTION p (SELECT id, count() GROUP BY id))
    ENGINE = MergeTree ORDER BY id"
$CLICKHOUSE_CLIENT --query "SYSTEM STOP MERGES t_rename"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_rename SETTINGS async_insert = 0 VALUES (1, 'a'), (2, 'b')"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_rename SETTINGS async_insert = 0 VALUES (3, 'c'), (4, 'd')"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_rename SETTINGS async_insert = 0 VALUES (5, 'e'), (6, 'f')"

start_optimize_waiting_for_a_merge t_rename
$CLICKHOUSE_CLIENT --query "ALTER TABLE t_rename RENAME COLUMN d TO d1 SETTINGS alter_sync = 0"
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT merge_task_projection_stage_pause"
wait
check_waiting_optimize_merged

for _ in {1..600}; do
    [ "$($CLICKHOUSE_CLIENT --query "
        SELECT count() FROM system.mutations
        WHERE database = currentDatabase() AND table = 't_rename' AND NOT is_done")" = "0" ] && break
    sleep 0.1
done
$CLICKHOUSE_CLIENT --query "SELECT id, d1 FROM t_rename ORDER BY id"

# A column added during the wait, and a part inserted with it.
$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t_add (id UInt64, d String, PROJECTION p (SELECT id, count() GROUP BY id))
    ENGINE = MergeTree ORDER BY id"
$CLICKHOUSE_CLIENT --query "SYSTEM STOP MERGES t_add"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_add SETTINGS async_insert = 0 VALUES (1, 'a')"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_add SETTINGS async_insert = 0 VALUES (2, 'b')"

start_optimize_waiting_for_a_merge t_add
$CLICKHOUSE_CLIENT --query "ALTER TABLE t_add ADD COLUMN x UInt64"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_add SETTINGS async_insert = 0 VALUES (3, 'c', 42)"
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT merge_task_projection_stage_pause"
wait
check_waiting_optimize_merged

$CLICKHOUSE_CLIENT --query "SELECT id, d, x FROM t_add ORDER BY id"

# `DEDUPLICATE BY *` does not merge after a wait during which a column was added.
$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t_dedup_add_column (id UInt64, d String, PROJECTION p (SELECT id, count() GROUP BY id))
    ENGINE = MergeTree ORDER BY id SETTINGS deduplicate_merge_projection_mode = 'rebuild'"
$CLICKHOUSE_CLIENT --query "SYSTEM STOP MERGES t_dedup_add_column"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_dedup_add_column SETTINGS async_insert = 0 VALUES (1, 'a')"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_dedup_add_column SETTINGS async_insert = 0 VALUES (2, 'b')"

start_optimize_waiting_for_a_merge t_dedup_add_column "FINAL DEDUPLICATE BY *"
$CLICKHOUSE_CLIENT --query "ALTER TABLE t_dedup_add_column ADD COLUMN x UInt64"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_dedup_add_column SETTINGS async_insert = 0 VALUES (1, 'a', 42)"
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT merge_task_projection_stage_pause"
wait
check_waiting_optimize_merged

$CLICKHOUSE_CLIENT --query "SELECT id, d, x FROM t_dedup_add_column ORDER BY id, x"

# Without an `ALTER` during the wait, `DEDUPLICATE BY *` merges and deduplicates after it.
$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t_dedup_no_alter (id UInt64, d String, PROJECTION p (SELECT id, count() GROUP BY id))
    ENGINE = MergeTree ORDER BY id SETTINGS deduplicate_merge_projection_mode = 'rebuild'"
$CLICKHOUSE_CLIENT --query "SYSTEM STOP MERGES t_dedup_no_alter"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_dedup_no_alter SETTINGS async_insert = 0 VALUES (1, 'a')"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_dedup_no_alter SETTINGS async_insert = 0 VALUES (2, 'b')"

start_optimize_waiting_for_a_merge t_dedup_no_alter "FINAL DEDUPLICATE BY *"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_dedup_no_alter SETTINGS async_insert = 0 VALUES (1, 'a')"
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT merge_task_projection_stage_pause"
wait
check_waiting_optimize_merged

$CLICKHOUSE_CLIENT --query "SELECT id, d FROM t_dedup_no_alter ORDER BY id"

# `DEDUPLICATE` does not merge after a wait during which a projection was added.
$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t_dedup_add_projection (p UInt8, id UInt64, PROJECTION by_id (SELECT id, count() GROUP BY id))
    ENGINE = MergeTree PARTITION BY p ORDER BY id SETTINGS deduplicate_merge_projection_mode = 'rebuild'"
$CLICKHOUSE_CLIENT --query "SYSTEM STOP MERGES t_dedup_add_projection"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_dedup_add_projection SETTINGS async_insert = 0 VALUES (0, 1)"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_dedup_add_projection SETTINGS async_insert = 0 VALUES (0, 2)"

start_optimize_waiting_for_a_merge t_dedup_add_projection "PARTITION 1 FINAL DEDUPLICATE" "PARTITION 0 FINAL"
$CLICKHOUSE_CLIENT --query "ALTER TABLE t_dedup_add_projection ADD PROJECTION by_p_id (SELECT p, id, count() GROUP BY p, id)"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_dedup_add_projection SETTINGS async_insert = 0 VALUES (1, 1)"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_dedup_add_projection SETTINGS async_insert = 0 VALUES (1, 1)"
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT merge_task_projection_stage_pause"
wait
check_waiting_optimize_merged

$CLICKHOUSE_CLIENT --query "SELECT id, count() FROM t_dedup_add_projection WHERE p = 1 GROUP BY id"

# `DEDUPLICATE BY *` does not merge a partition that waits for a free merge thread while a column is added.
partitions=$(( $($CLICKHOUSE_CLIENT --query "SELECT value FROM system.server_settings WHERE name = 'background_pool_size'") + 1 ))
$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t_dedup_partitions (p UInt8, id UInt64, d String, PROJECTION by_id (SELECT id, count() GROUP BY id))
    ENGINE = MergeTree PARTITION BY p ORDER BY id
    SETTINGS deduplicate_merge_projection_mode = 'rebuild', max_bytes_to_merge_at_max_space_in_pool = 1"
$CLICKHOUSE_CLIENT --query "SYSTEM STOP MERGES t_dedup_partitions"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_dedup_partitions SETTINGS async_insert = 0 SELECT number, 1, 'a' FROM numbers($partitions)"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_dedup_partitions SETTINGS async_insert = 0 SELECT number, 2, 'b' FROM numbers($partitions)"

$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT merge_task_projection_stage_pause"
$CLICKHOUSE_CLIENT --query "SYSTEM START MERGES t_dedup_partitions"
$CLICKHOUSE_CLIENT --query "OPTIMIZE TABLE t_dedup_partitions FINAL DEDUPLICATE BY *" &
$CLICKHOUSE_CLIENT --query "SYSTEM WAIT FAILPOINT merge_task_projection_stage_pause PAUSE"
$CLICKHOUSE_CLIENT --query "ALTER TABLE t_dedup_partitions ADD COLUMN x UInt64"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_dedup_partitions SETTINGS async_insert = 0 SELECT number, 1, 'a', 42 FROM numbers($partitions)"
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT merge_task_projection_stage_pause"
wait

$CLICKHOUSE_CLIENT --query "SELECT count() = 3 * $partitions FROM t_dedup_partitions"

# `DEDUPLICATE BY *` does not merge after a column was added between the resolution of its columns and the
# table's own read of its structure, which are separate reads without `enable_shared_storage_snapshot_in_query`.
$CLICKHOUSE_CLIENT --query "CREATE TABLE t_dedup_before_read (id UInt64, d String) ENGINE = MergeTree ORDER BY id"
$CLICKHOUSE_CLIENT --query "SYSTEM STOP MERGES t_dedup_before_read"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_dedup_before_read SETTINGS async_insert = 0 VALUES (1, 'a')"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_dedup_before_read SETTINGS async_insert = 0 VALUES (2, 'b')"

waiting_query_id="${CLICKHOUSE_DATABASE}_t_dedup_before_read_waiting_$(random_str 10)"
$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT optimize_query_pause_before_storage_call"
$CLICKHOUSE_CLIENT --query "SYSTEM START MERGES t_dedup_before_read"
$CLICKHOUSE_CLIENT --query_id "$waiting_query_id" --query "
    OPTIMIZE TABLE t_dedup_before_read FINAL DEDUPLICATE BY * SETTINGS enable_shared_storage_snapshot_in_query = 0" &
$CLICKHOUSE_CLIENT --query "SYSTEM WAIT FAILPOINT optimize_query_pause_before_storage_call PAUSE"
$CLICKHOUSE_CLIENT --query "ALTER TABLE t_dedup_before_read ADD COLUMN x UInt64"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_dedup_before_read SETTINGS async_insert = 0 VALUES (1, 'a', 42)"
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT optimize_query_pause_before_storage_call"
wait
check_waiting_optimize_merged

$CLICKHOUSE_CLIENT --query "SELECT id, d, x FROM t_dedup_before_read ORDER BY id, x"

# The same through an `Alias` table.
$CLICKHOUSE_CLIENT --query "CREATE TABLE t_dedup_alias_target (id UInt64, d String) ENGINE = MergeTree ORDER BY id"
$CLICKHOUSE_CLIENT --query "CREATE TABLE t_dedup_alias ENGINE = Alias('t_dedup_alias_target')"
$CLICKHOUSE_CLIENT --query "SYSTEM STOP MERGES t_dedup_alias_target"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_dedup_alias_target SETTINGS async_insert = 0 VALUES (1, 'a')"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_dedup_alias_target SETTINGS async_insert = 0 VALUES (2, 'b')"

waiting_query_id="${CLICKHOUSE_DATABASE}_t_dedup_alias_waiting_$(random_str 10)"
$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT optimize_query_pause_before_storage_call"
$CLICKHOUSE_CLIENT --query "SYSTEM START MERGES t_dedup_alias_target"
$CLICKHOUSE_CLIENT --query_id "$waiting_query_id" --query "
    OPTIMIZE TABLE t_dedup_alias FINAL DEDUPLICATE BY * SETTINGS enable_shared_storage_snapshot_in_query = 0" &
$CLICKHOUSE_CLIENT --query "SYSTEM WAIT FAILPOINT optimize_query_pause_before_storage_call PAUSE"
$CLICKHOUSE_CLIENT --query "ALTER TABLE t_dedup_alias_target ADD COLUMN x UInt64"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_dedup_alias_target SETTINGS async_insert = 0 VALUES (1, 'a', 42)"
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT optimize_query_pause_before_storage_call"
wait
check_waiting_optimize_merged

$CLICKHOUSE_CLIENT --query "SELECT id, d, x FROM t_dedup_alias_target ORDER BY id, x"

$CLICKHOUSE_CLIENT --query "
    DROP TABLE t_rename, t_add, t_dedup_add_column, t_dedup_no_alter, t_dedup_add_projection, t_dedup_partitions,
        t_dedup_before_read, t_dedup_alias, t_dedup_alias_target"
