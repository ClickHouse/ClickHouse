#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test relies on the number of replicas of the table and reads the nodes of the table in Keeper by its path.
# no-parallel, no-fasttest: the test enables a fail point.

# A repeated INSERT with a quorum does not succeed until the data of the earlier INSERT is on the requested number of replicas.
# It waits for the parts that its blocks were checked against. The cleanup can remove the node of an old block
# while the query is running: the query still waits for the part of that block.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FAILPOINT=simple_replicated_merge_tree_pause_before_quorum_of_duplicates
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"' EXIT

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
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;

    CREATE TABLE r1 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key
    SETTINGS replicated_deduplication_window = 1, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0;
    CREATE TABLE r2 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY key
    SETTINGS replicated_deduplication_window = 1, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0;

    -- The names of the parts do not change, and the second replica does not get the data.
    SYSTEM STOP MERGES r1;
    SYSTEM STOP MERGES r2;
    SYSTEM STOP FETCHES r2;

    INSERT INTO r1 VALUES (1);

    SYSTEM ENABLE FAILPOINT $FAILPOINT;
"

# The repeated INSERT finds that its data is already inserted, and it is paused before it waits for the quorum of that data.
$CLICKHOUSE_CLIENT -q "INSERT INTO r1 SETTINGS insert_quorum = 2, insert_quorum_timeout = 1000 VALUES (1)" 2>&1 | grep -o -m1 'UNKNOWN_STATUS_OF_INSERT' &

# One more block is inserted: the block of the first INSERT is the oldest one now, and the cleanup removes it.
$CLICKHOUSE_CLIENT -q "
    SYSTEM WAIT FAILPOINT $FAILPOINT PAUSE;
    INSERT INTO r1 VALUES (2);
"

wait_for_blocks 1

$CLICKHOUSE_CLIENT -q "
    SELECT 'blocks', value FROM system.zookeeper WHERE path = '/clickhouse/tables/$CLICKHOUSE_DATABASE/t/blocks';
    SYSTEM DISABLE FAILPOINT $FAILPOINT;
"

# The data of the first INSERT is on one replica, so the repeated INSERT does not reach the quorum.
wait

$CLICKHOUSE_CLIENT -q "
    SELECT 'r1', count() FROM r1;
    SELECT 'r2', count() FROM r2;

    SYSTEM START FETCHES r2;
    SYSTEM SYNC REPLICA r2;
    SELECT 'r2', count() FROM r2;

    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;
"
