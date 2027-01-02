#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test uses the path of the table in Keeper.
# no-parallel, no-fasttest: the test enables a fail point.

# A query that removes a part replaces it with a marker of the removed range in the common set of parts,
# and then it removes the identifiers of the blocks of the part. Here the query is stopped in between.
# The parts around the removed part are merged when the marker is removed, and the merged part covers the block number
# of the removed part. If the block of the removed part remained, it would look like a block of the data that is inside
# the merged part, and an INSERT of the removed data would be skipped as a duplicate.
# So the cleanup removes the blocks of a removed range before it removes its marker.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PARTS_PATH="/clickhouse/tables/${CLICKHOUSE_DATABASE}/t/parts/all"

FAILPOINT=simple_replicated_merge_tree_pause_before_removing_blocks
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"' EXIT

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS t SYNC;

    -- The replica does not assign merges in background, and the cleanup runs every second.
    CREATE TABLE t (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key
        SETTINGS max_replicated_merges_in_queue = 0, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0;

    INSERT INTO t VALUES (1);
    INSERT INTO t VALUES (2);
    INSERT INTO t VALUES (3);

    SYSTEM ENABLE FAILPOINT $FAILPOINT;
"

$CLICKHOUSE_CLIENT -q "ALTER TABLE t DROP PART 'all_1_1_0'" &

# The query has removed the part from the common set, and it is about to remove the block.
$CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $FAILPOINT PAUSE"

# The replica removes the part, and then the cleanup removes the marker of the removed range.
for _ in {1..600}
do
    [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '$PARTS_PATH' AND name NOT IN ('all_0_0_0', 'all_2_2_0')") == 0 ]] && break
    sleep 0.1
done

$CLICKHOUSE_CLIENT -q "
    SELECT 'parts in the common set', name FROM system.zookeeper WHERE path = '$PARTS_PATH' ORDER BY name;

    OPTIMIZE TABLE t FINAL;
    SELECT 'parts after the merge', name FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active;
    SELECT 'rows after the merge', arraySort(groupArray(key)) FROM t;

    -- It is not a duplicate.
    INSERT INTO t VALUES (2);
    SELECT 'rows after the removed data is inserted again', arraySort(groupArray(key)) FROM t;

    SYSTEM DISABLE FAILPOINT $FAILPOINT;
"

wait

$CLICKHOUSE_CLIENT -q "
    -- The query that was stopped has not removed the block of the new part, so it is a duplicate.
    INSERT INTO t VALUES (2);
    SELECT 'rows after the data is inserted once more', arraySort(groupArray(key)) FROM t;

    DROP TABLE t SYNC;
"
