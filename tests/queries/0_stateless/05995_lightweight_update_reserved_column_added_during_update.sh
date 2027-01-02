#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest, no-replicated-database, no-shared-merge-tree, no-random-detach
# no-parallel, no-fasttest: uses a server-wide failpoint that pauses the next lightweight update, whichever table it is on.
# no-replicated-database, no-shared-merge-tree: the failpoint is in `StorageMergeTree::updateLightweight`.
# no-random-detach: the reattachment waits for the query paused on the failpoint.

# A lightweight `UPDATE` checked the table for a column named like a virtual column of patch parts before it waited for
# committing blocks, and built its patch from the metadata of the end of that wait. A column added in between was taken
# into the patch instead of the virtual column.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FAILPOINT="mt_lightweight_update_pause_after_block_allocation"
TABLE="t_lwu_reserved_added_during_update"

function cleanup()
{
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $FAILPOINT" 2>/dev/null || true
    wait || true
    $CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS $TABLE SYNC" 2>/dev/null || true
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT --query "
    DROP TABLE IF EXISTS $TABLE SYNC;
    CREATE TABLE $TABLE (k UInt32, x UInt32) ENGINE = MergeTree ORDER BY k
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v1';
    INSERT INTO $TABLE VALUES (1, 100), (2, 200);
    SYSTEM ENABLE FAILPOINT $FAILPOINT;
"

# The update passes the check of the interpreter, reserves its block number and pauses.
$CLICKHOUSE_CLIENT --enable_lightweight_update 1 --query "UPDATE $TABLE SET x = 999 WHERE k = 2" 2>&1 | grep -o -m1 'NOT_IMPLEMENTED' &

$CLICKHOUSE_CLIENT --query "SYSTEM WAIT FAILPOINT $FAILPOINT PAUSE"
$CLICKHOUSE_CLIENT --allow_reserved_column_names 1 --query "ALTER TABLE $TABLE ADD COLUMN _part_offset UInt64 ALIAS 0"
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $FAILPOINT"
wait

$CLICKHOUSE_CLIENT --query "
    SELECT k, x FROM $TABLE ORDER BY k;
    SELECT 'patch parts', count() FROM system.parts WHERE database = currentDatabase() AND table = '$TABLE' AND active AND startsWith(name, 'patch');
"
