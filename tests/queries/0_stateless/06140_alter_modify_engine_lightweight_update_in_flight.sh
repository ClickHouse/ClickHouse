#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest, no-replicated-database, no-shared-merge-tree
# no-parallel, no-fasttest: uses a server-wide failpoint that pauses the next lightweight update, whichever table it is on.
# no-replicated-database: a query that is paused on a failpoint blocks the later DDL queries of a Replicated database.
# no-shared-merge-tree: MODIFY ENGINE is not supported for Replicated/Shared MergeTree yet.

# While an engine change from `ALTER TABLE ... MODIFY ENGINE` is pending, lightweight updates are refused:
# the guards of the new engine on its special columns apply only after the table is loaded again.
# A lightweight update that had passed this check before the `ALTER` could still commit its patch part
# after it: the update of the sign column of the future `CollapsingMergeTree`, or a patch part in a table
# whose new engine does not support patch parts. Now `MODIFY ENGINE` is refused while a lightweight
# update holds its block number, the same way as it is refused while a mutation is not finished.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FAILPOINT="mt_lightweight_update_pause_after_block_allocation"
TABLE="t_modify_engine_lwu_in_flight"

function cleanup()
{
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $FAILPOINT" 2>/dev/null || true
    wait || true
    $CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS $TABLE SYNC" 2>/dev/null || true
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT --query "
    DROP TABLE IF EXISTS $TABLE SYNC;

    CREATE TABLE $TABLE (id UInt64, v UInt64, sign Int8) ENGINE = MergeTree ORDER BY id
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

    INSERT INTO $TABLE SELECT number, number, 1 FROM numbers(1000);

    SYSTEM ENABLE FAILPOINT $FAILPOINT;
"

# The update reserves its block number and pauses right there, before its patch part is written.
$CLICKHOUSE_CLIENT --enable_lightweight_update 1 --query "UPDATE $TABLE SET sign = -1 WHERE id < 10" &

# The failpoint is reached only after `allocateBlockNumber(CommittingBlock::Op::Update)`.
$CLICKHOUSE_CLIENT --query "SYSTEM WAIT FAILPOINT $FAILPOINT PAUSE"

echo "the engine change while the update is running:"
$CLICKHOUSE_CLIENT --allow_experimental_alter_modify_engine 1 --query "ALTER TABLE $TABLE MODIFY ENGINE = CollapsingMergeTree(sign)" 2>&1 | grep -o -m1 "UNFINISHED"
$CLICKHOUSE_CLIENT --allow_experimental_alter_modify_engine 1 --query "ALTER TABLE $TABLE MODIFY ENGINE = SummingMergeTree" 2>&1 | grep -o -m1 "UNFINISHED"

$CLICKHOUSE_CLIENT --query "
    SELECT 'the definition is not changed', engine, countSubstrings(create_table_query, 'engine_was_modified')
    FROM system.tables WHERE database = currentDatabase() AND name = '$TABLE';
"

# Let the update commit its patch part.
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $FAILPOINT"
wait

$CLICKHOUSE_CLIENT --query "SELECT 'the update is applied', count() FROM $TABLE WHERE sign = -1"

# The update is finished, so the engine can be changed, and the next update is refused.
$CLICKHOUSE_CLIENT --allow_experimental_alter_modify_engine 1 --query "ALTER TABLE $TABLE MODIFY ENGINE = CollapsingMergeTree(sign)"

echo "the update after the engine change:"
$CLICKHOUSE_CLIENT --enable_lightweight_update 1 --query "UPDATE $TABLE SET sign = 1 WHERE id < 10" 2>&1 | grep -o -m1 "SUPPORT_IS_DISABLED"

$CLICKHOUSE_CLIENT --query "
    SELECT 'the definition is changed', countSubstrings(create_table_query, 'CollapsingMergeTree'), countSubstrings(create_table_query, 'engine_was_modified = 1')
    FROM system.tables WHERE database = currentDatabase() AND name = '$TABLE';
    SELECT 'rows', count(), countIf(sign = -1) FROM $TABLE;
    DROP TABLE $TABLE SYNC;
"
