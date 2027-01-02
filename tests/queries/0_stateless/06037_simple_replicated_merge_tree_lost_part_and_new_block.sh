#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test reads the nodes of the table in Keeper by its path.
# no-parallel, no-fasttest: the test enables a fail point.

# A part that no replica has is removed from the common set of parts as lost, and its blocks for deduplication are removed too.
# Here the replica is stopped when it has already decided to remove the part. In the meantime the block of the lost part expires,
# and the same data is inserted again: it is a new part, and its block has the same identifier as the block of the lost part.
# The removal of the lost part must not remove the block of the new part: one more INSERT of this data is a duplicate.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BLOCKS_PATH="/clickhouse/tables/$CLICKHOUSE_DATABASE/t/blocks"

FAILPOINT=simple_replicated_merge_tree_pause_before_removing_lost_part
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"' EXIT

# The caller prints the state after that, so a timeout shows up as a difference with the reference.
function wait_for_parts_of_blocks()
{
    local expected=$1
    local deadline=$((SECONDS + 60))
    while (( SECONDS < deadline )); do
        [ "$($CLICKHOUSE_CLIENT -q "SELECT arrayStringConcat(arraySort(groupArray(value)), ',') FROM system.zookeeper WHERE path = '$BLOCKS_PATH'")" == "$expected" ] && return
        sleep 0.1
    done
}

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;

    CREATE TABLE r1 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;

    -- Only the newest block is kept, the cleanup runs every second, and the replica does not assign merges in background.
    CREATE TABLE r2 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY key
        SETTINGS replicated_deduplication_window = 1, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, max_replicated_merges_in_queue = 0;

    -- The part exists only on the first replica, and the replica is removed.
    SYSTEM STOP FETCHES r2;
    INSERT INTO r1 VALUES (1);
    SYSTEM SYNC REPLICA r2 PULL;

    SYSTEM ENABLE FAILPOINT $FAILPOINT;
    DROP TABLE r1 SYNC;
    SYSTEM START FETCHES r2;
"

# It returns when the lost part is removed from the common set of parts.
$CLICKHOUSE_CLIENT -q "SYSTEM SYNC REPLICA r2" &

$CLICKHOUSE_CLIENT -q "
    -- The second replica has found out that the part is lost, and it is about to remove it.
    SYSTEM WAIT FAILPOINT $FAILPOINT PAUSE;

    INSERT INTO r2 VALUES (2);
"

# The block of the lost part has become old, and the cleanup has removed it.
wait_for_parts_of_blocks 'all_1_1_0'

$CLICKHOUSE_CLIENT -q "
    SELECT 'parts of the blocks', value FROM system.zookeeper WHERE path = '$BLOCKS_PATH';

    -- The same data as in the lost part. It is not a duplicate: the block has expired.
    INSERT INTO r2 VALUES (1);
    SELECT 'rows', arraySort(groupArray(key)) FROM r2;

    SYSTEM DISABLE FAILPOINT $FAILPOINT;
"

wait

$CLICKHOUSE_CLIENT -q "
    SELECT 'lost parts', lost_part_count FROM system.replicas WHERE database = currentDatabase() AND table = 'r2';
    SELECT 'blocks of the new part', count() FROM system.zookeeper WHERE path = '$BLOCKS_PATH' AND value = 'all_2_2_0';

    -- It is a duplicate of the new part.
    INSERT INTO r2 VALUES (1);
    SELECT 'rows after the data is inserted once more', arraySort(groupArray(key)) FROM r2;

    DROP TABLE r2 SYNC;
"
