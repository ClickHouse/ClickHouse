#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test reads the nodes of the table in Keeper by its path.

# The node of a block for deduplication can be removed with its partition and created again by an INSERT of the same data.
# The cleanup of old blocks must take the time of the new node: the block is the newest one, so it is not removed.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BLOCKS="SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/tables/$CLICKHOUSE_DATABASE/t/blocks'"

# The caller prints the state after that, so a timeout shows up as a difference with the reference.
function wait_for_blocks()
{
    local expected=$1
    local deadline=$((SECONDS + 60))
    while (( SECONDS < deadline )); do
        [ "$($CLICKHOUSE_CLIENT -q "$BLOCKS")" == "$expected" ] && return
        sleep 0.1
    done
}

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS t SYNC;

    CREATE TABLE t (p UInt8, key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1')
    PARTITION BY p ORDER BY key
    SETTINGS replicated_deduplication_window = 2, cleanup_delay_period = 4, cleanup_delay_period_random_add = 0;

    INSERT INTO t VALUES (0, 0);
    INSERT INTO t VALUES (1, 1);
    INSERT INTO t VALUES (2, 2);
"

# The cleanup has removed the oldest block, and it remembers the times of the other two.
wait_for_blocks 2

# The block of the second INSERT is removed with its partition and created again, then one more block is inserted.
$CLICKHOUSE_CLIENT -q "
    ALTER TABLE t DROP PARTITION 1;
    INSERT INTO t VALUES (1, 1);
    INSERT INTO t VALUES (3, 3);
"

wait_for_blocks 2

$CLICKHOUSE_CLIENT -q "
    SELECT value FROM system.zookeeper WHERE path = '/clickhouse/tables/$CLICKHOUSE_DATABASE/t/blocks' ORDER BY value;

    -- The data is in the table, and it is not inserted again.
    INSERT INTO t VALUES (1, 1);
    SELECT count() FROM t WHERE p = 1;

    DROP TABLE t SYNC;
"
