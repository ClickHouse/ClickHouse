#!/usr/bin/env bash
# Tags: no-parallel, no-replicated-database, no-shared-merge-tree
# Tag no-parallel: pauses and waits on a server-wide fail point that pauses the merges of every table with a projection

# An `ALTER` that commits while `OPTIMIZE ... FINAL` waits for an already running merge must be respected by
# the merge `OPTIMIZE` runs after the wait: a column renamed during the wait keeps its values, and so does a
# column added during the wait.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function on_exit()
{
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT merge_task_projection_stage_pause"
}
trap on_exit EXIT

# The first `OPTIMIZE` pauses in its merge with all parts of the table merging, the second one waits for it.
function start_optimize_waiting_for_a_merge()
{
    local table=$1
    waiting_query_id="${CLICKHOUSE_DATABASE}_${table}_waiting_$(random_str 10)"

    $CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT merge_task_projection_stage_pause"
    $CLICKHOUSE_CLIENT --query "SYSTEM START MERGES $table"
    $CLICKHOUSE_CLIENT --query "OPTIMIZE TABLE $table FINAL" &
    $CLICKHOUSE_CLIENT --query "SYSTEM WAIT FAILPOINT merge_task_projection_stage_pause PAUSE"

    $CLICKHOUSE_CLIENT --query_id "$waiting_query_id" --query "OPTIMIZE TABLE $table FINAL" &

    local waiting=0
    for _ in {1..600}; do
        waiting=$($CLICKHOUSE_CLIENT --query "
            SYSTEM FLUSH LOGS text_log;
            SELECT count() > 0 FROM system.text_log
            WHERE event_date >= yesterday() AND query_id = '$waiting_query_id'
                AND message LIKE 'Waiting for currently running merges%'")
        [ "$waiting" = "1" ] && break
        sleep 0.1
    done
    echo "optimize waits: $waiting"
}

# The waiting `OPTIMIZE` merged after the wait, so the values checked below went through that merge.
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
