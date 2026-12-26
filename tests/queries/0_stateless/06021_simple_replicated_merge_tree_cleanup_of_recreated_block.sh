#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test reads the nodes of the table in Keeper by its path.
# no-parallel, no-fasttest: the test enables a fail point.

# The cleanup of old blocks for deduplication has chosen a block and checked its time. Before the block is removed,
# its partition is dropped, so the node of the block is removed, and the same data is inserted again, so the node is created again.
# The cleanup must not remove the new node: the block is the newest one, and the next INSERT of the same data is a duplicate.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BLOCKS_PATH="/clickhouse/tables/${CLICKHOUSE_DATABASE}/t/blocks"

FAILPOINT=simple_replicated_merge_tree_pause_before_removing_old_blocks
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"' EXIT

# The caller prints the state after that, so a timeout shows up as a difference with the reference.
function wait_for_blocks()
{
    local expected=$1
    local deadline=$((SECONDS + 60))
    while (( SECONDS < deadline )); do
        [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '$BLOCKS_PATH'")" == "$expected" ] && return
        sleep 0.1
    done
}

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS t SYNC;

    CREATE TABLE t (p UInt8, key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1')
    PARTITION BY p ORDER BY key
    SETTINGS replicated_deduplication_window = 1, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0;

    SYSTEM ENABLE FAILPOINT $FAILPOINT;

    INSERT INTO t VALUES (0, 0);
    INSERT INTO t VALUES (1, 1);
"

$CLICKHOUSE_CLIENT -q "
    -- The cleanup has chosen the block of the first INSERT, and it is about to remove it.
    SYSTEM WAIT FAILPOINT $FAILPOINT PAUSE;
    SELECT 'blocks', value FROM system.zookeeper WHERE path = '$BLOCKS_PATH' ORDER BY value;

    ALTER TABLE t DROP PARTITION 0;
    INSERT INTO t VALUES (0, 0);
    SELECT 'blocks after the data is inserted again', value FROM system.zookeeper WHERE path = '$BLOCKS_PATH' ORDER BY value;

    SYSTEM DISABLE FAILPOINT $FAILPOINT;
"

# The block of the second INSERT is the old one now.
wait_for_blocks 1

$CLICKHOUSE_CLIENT -q "
    SELECT 'blocks after the cleanup', value FROM system.zookeeper WHERE path = '$BLOCKS_PATH' ORDER BY value;

    -- It is a duplicate.
    INSERT INTO t VALUES (0, 0);
    SELECT 'rows', count() FROM t WHERE p = 0;

    DROP TABLE t SYNC;
"
