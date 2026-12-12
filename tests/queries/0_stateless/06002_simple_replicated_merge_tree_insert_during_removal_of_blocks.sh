#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test uses the path of the table in Keeper.
# no-parallel, no-fasttest: the test enables fail points.

# A query that removes data removes the parts from the common set of parts, and then it removes the identifiers of their blocks.
# The data is inserted again in between: the query has found the blocks of the removed parts, but it has not removed them yet,
# and the replica has not processed the removal yet, so it still has the removed parts.
# - The INSERT is not a duplicate, although its block exists and the replica has the part of the block: the part is removed.
# - The INSERT replaces the block, and the new block is not removed by the query, so the next INSERT of the same data is a duplicate.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BLOCKS_PATH="/clickhouse/tables/${CLICKHOUSE_DATABASE}/t/blocks"

FAILPOINT_BLOCKS=simple_replicated_merge_tree_pause_before_removing_blocks
FAILPOINT_RANGES=simple_replicated_merge_tree_pause_before_processing_removed_ranges
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT_RANGES; SYSTEM DISABLE FAILPOINT $FAILPOINT_BLOCKS"' EXIT

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS t SYNC;
    CREATE TABLE t (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;

    INSERT INTO t VALUES (1);
    SELECT 'block', value FROM system.zookeeper WHERE path = '$BLOCKS_PATH';

    SYSTEM ENABLE FAILPOINT $FAILPOINT_BLOCKS;
    SYSTEM ENABLE FAILPOINT $FAILPOINT_RANGES;
"

$CLICKHOUSE_CLIENT -q "ALTER TABLE t DROP PARTITION tuple()" &

$CLICKHOUSE_CLIENT -q "
    -- The query has removed the part from the common set, and it is about to remove the block.
    SYSTEM WAIT FAILPOINT $FAILPOINT_BLOCKS PAUSE;
    -- The replica has found out that the range of the part is removed, and it is about to remove the part.
    SYSTEM WAIT FAILPOINT $FAILPOINT_RANGES PAUSE;

    SELECT 'block of the removed part', value FROM system.zookeeper WHERE path = '$BLOCKS_PATH';
    SELECT 'the replica has the removed part', count() FROM t;

    INSERT INTO t VALUES (1);
    SELECT 'block of the new part', value FROM system.zookeeper WHERE path = '$BLOCKS_PATH';

    SYSTEM DISABLE FAILPOINT $FAILPOINT_RANGES;
    SYSTEM DISABLE FAILPOINT $FAILPOINT_BLOCKS;
" || exit 1 # The trap releases the paused query, otherwise the wait below would never finish.

wait

$CLICKHOUSE_CLIENT -q "
    SYSTEM SYNC REPLICA t;
    SELECT 'block after the partition is removed', value FROM system.zookeeper WHERE path = '$BLOCKS_PATH';
    SELECT 'rows', count() FROM t;

    -- It is a duplicate.
    INSERT INTO t VALUES (1);
    SELECT 'rows after the data is inserted once more', count() FROM t;

    DROP TABLE t SYNC;
"
