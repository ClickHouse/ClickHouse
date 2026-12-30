#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest, no-replicated-database, no-shared-merge-tree
# no-parallel: the failpoint is server-global and one-shot, so a concurrent test could consume or clear the pause the update waits in.
# no-fasttest: needs failpoints.
# no-replicated-database: an UPDATE of a non-replicated table goes through the DDL queue there, so the update would not run on this client.
# no-shared-merge-tree: the update pauses at a failpoint of the plain MergeTree.

# In update_parallel_mode = 'auto' a lightweight UPDATE locks the columns it affects with the metadata taken before the lock,
# and executes with the metadata taken after it. If an ALTER adds a MATERIALIZED column depending on the updated column
# in between, the update would also write that column and read its other inputs, which it has not locked. Then two such
# concurrent updates of different inputs could store an inconsistent value of the new column, so the update is aborted.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FP=mt_lightweight_update_pause_after_block_allocation
SETTINGS="SET enable_lightweight_update = 1; SET update_parallel_mode = 'auto';"

function cleanup()
{
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $FP" 2>/dev/null || true
    wait || true
    $CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS t_lwu_alter_after_lock SYNC" 2>/dev/null || true
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT --query "
    DROP TABLE IF EXISTS t_lwu_alter_after_lock SYNC;
    CREATE TABLE t_lwu_alter_after_lock (k UInt64, a Int64, b Int64)
    ENGINE = MergeTree ORDER BY k
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    INSERT INTO t_lwu_alter_after_lock VALUES (1, 1, 1);
"

function run_paused_update()
{
    local query=$1
    local alter=$2
    local output

    $CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT $FP"
    $CLICKHOUSE_CLIENT --query "$SETTINGS $query" > "$CLICKHOUSE_TMP/update_output" 2>&1 &
    local pid=$!
    # Paused after taking the lock, before reading the metadata to execute with.
    $CLICKHOUSE_CLIENT --query "SYSTEM WAIT FAILPOINT $FP PAUSE"
    $CLICKHOUSE_CLIENT --query "$alter"
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $FP"
    wait $pid
    output=$(cat "$CLICKHOUSE_TMP/update_output")

    if [[ -z "$output" ]]
    then
        echo "OK"
    elif [[ "$output" == *ABORTED* ]]
    then
        echo "ABORTED"
    else
        echo "$output"
    fi
}

# An ALTER that does not change the columns affected by the update.
run_paused_update "UPDATE t_lwu_alter_after_lock SET a = 2 WHERE k = 1" "ALTER TABLE t_lwu_alter_after_lock ADD COLUMN d Int64 MATERIALIZED b * 2"

# The new column is derived from `a`, so the update would write it and read `b`, which are not locked.
run_paused_update "UPDATE t_lwu_alter_after_lock SET a = 10 WHERE k = 1" "ALTER TABLE t_lwu_alter_after_lock ADD COLUMN c Int64 MATERIALIZED a + b"

# A retry locks the new columns.
$CLICKHOUSE_CLIENT --query "$SETTINGS UPDATE t_lwu_alter_after_lock SET a = 10 WHERE k = 1"
$CLICKHOUSE_CLIENT --query "SELECT a, b, c, d FROM t_lwu_alter_after_lock ORDER BY k SETTINGS apply_patch_parts = 1"
