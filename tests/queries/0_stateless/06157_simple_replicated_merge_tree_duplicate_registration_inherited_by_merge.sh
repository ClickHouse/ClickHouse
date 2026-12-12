#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test relies on the number of replicas of the table and reads the nodes of the table in Keeper by its path.
# no-parallel, no-fasttest: the test enables fail points.

# If the data of an INSERT is a duplicate of a part that the replica does not have, the replica stores the data as that part:
# it registers itself for the part in Keeper, and then it makes the part visible.
# The part can be merged in between. The entry of the result of the merge inherits the registration:
# it tells that the replica has the rows of the part, and an INSERT with a quorum counts it.
# So if the query fails after the registration, the part is made visible nevertheless: the replica has the rows,
# and it has them after a restart as well.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PAUSE=simple_replicated_merge_tree_pause_after_registering_duplicate
FAULT=simple_replicated_merge_tree_fail_after_registering_duplicate

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $PAUSE; SYSTEM DISABLE FAILPOINT $FAULT"' EXIT

PARTS_PATH="/clickhouse/tables/$CLICKHOUSE_DATABASE/t/parts/all"
# The number of the parts in the common set.
PARTS="SELECT count() FROM system.zookeeper WHERE path = '$PARTS_PATH'"
# The number of the replicas that have only some rows of the parts, as the entries of the parts tell.
REPLICAS_WITH_SOME_ROWS="SELECT sum(toUInt64(extract(value, 'replicas with some sources: (\\d+)'))) FROM system.zookeeper WHERE path = '$PARTS_PATH'"

# The caller prints the state after that, so a timeout shows up as a difference with the reference.
function wait_for_result()
{
    local query=$1
    local expected=$2
    local deadline=$((SECONDS + 60))
    while (( SECONDS < deadline )); do
        [ "$($CLICKHOUSE_CLIENT -q "$query")" == "$expected" ] && return
        sleep 0.1
    done
}

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;

    CREATE TABLE r1 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;
    CREATE TABLE r2 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY key;

    -- The second replica does not obtain the parts of the first one, and the parts are not merged yet.
    SYSTEM STOP REPLICATION QUEUES r2;
    SYSTEM STOP MERGES r1;

    INSERT INTO r1 VALUES (1);
    INSERT INTO r1 VALUES (2);

    SYSTEM ENABLE FAILPOINT $PAUSE;
    SYSTEM ENABLE FAILPOINT $FAULT;
"

# The query is paused after the second replica has registered itself for the part, and it fails after that.
$CLICKHOUSE_CLIENT -q "INSERT INTO r2 VALUES (1)" 2>&1 | grep -o -m1 'FAULT_INJECTED' &

# The part is replaced with the result of a merge in the meantime.
$CLICKHOUSE_CLIENT -q "
    SYSTEM WAIT FAILPOINT $PAUSE PAUSE;
    SYSTEM START MERGES r1;
    OPTIMIZE TABLE r1 FINAL;
"
wait_for_result "$PARTS" 1

$CLICKHOUSE_CLIENT -q "
    SELECT 'parts', ($PARTS), 'replicas that have some rows of the result', ($REPLICAS_WITH_SOME_ROWS);
    SYSTEM DISABLE FAILPOINT $PAUSE;
"
wait

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    -- The second replica has the rows of the part, as the entry of the result tells.
    SELECT 'r2', count() FROM r2;
    SELECT 'parts', ($PARTS), 'replicas that have some rows of the result', ($REPLICAS_WITH_SOME_ROWS);

    -- The table is loaded again, as after a restart of the server. The second replica cannot fetch the parts.
    SYSTEM STOP REPLICATED SENDS r1;
    DETACH TABLE r2;
    ATTACH TABLE r2;
    SELECT 'r2 after it is loaded again', count() FROM r2;

    -- The data of the first INSERT is on two replicas, so the repeated INSERT reaches the quorum.
    INSERT INTO r1 SETTINGS insert_quorum = 2, insert_quorum_timeout = 20000 VALUES (1);
    SELECT 'the quorum is reached';

    SYSTEM START REPLICATED SENDS r1;
    -- The parts that were postponed are tried again at once.
    SYSTEM STOP FETCHES r2;
    SYSTEM START FETCHES r2;
    SYSTEM SYNC REPLICA r2;
    SELECT 'r2', count() FROM r2;
    SELECT 'r1', count() FROM r1;

    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;
"
