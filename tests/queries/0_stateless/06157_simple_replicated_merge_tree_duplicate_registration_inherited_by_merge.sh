#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test relies on the number of replicas of the table and reads the nodes of the table in Keeper by its path.
# no-parallel, no-fasttest: the test enables fail points.

# If the data of an INSERT is a duplicate of a part that the replica does not have, the replica stores the data as that part:
# it registers itself for the part in Keeper, and then it makes the part visible. If the query fails in between,
# the replica does not have the part, and the registration is removed.
# The part can be merged in the meantime. The entry of the result of the merge inherits the registration:
# it tells that the replica has the rows of the part. It is removed from that entry as well,
# so an INSERT with a quorum does not count a replica that does not have the rows.
# If the request that removes the registration fails, it is repeated.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PAUSE=simple_replicated_merge_tree_pause_after_registering_duplicate
FAULT=simple_replicated_merge_tree_fail_after_registering_duplicate
KEEPER_ERROR=simple_replicated_merge_tree_keeper_error_before_removing_registration

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $PAUSE; SYSTEM DISABLE FAILPOINT $FAULT; SYSTEM DISABLE FAILPOINT $KEEPER_ERROR"' EXIT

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

# The first argument is the name of the table, and the second one tells whether the request that removes the registration fails.
function run_case()
{
    local name=$1
    local with_keeper_error=$2

    local parts_path="/clickhouse/tables/$CLICKHOUSE_DATABASE/$name/parts/all"
    # The number of the parts in the common set.
    local parts="SELECT count() FROM system.zookeeper WHERE path = '$parts_path'"
    # The number of the replicas that have only some rows of the parts, as the entries of the parts tell.
    local replicas_with_some_rows="SELECT sum(toUInt64(extract(value, 'replicas with some sources: (\\d+)'))) FROM system.zookeeper WHERE path = '$parts_path'"

    $CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
        DROP TABLE IF EXISTS ${name}1 SYNC;
        DROP TABLE IF EXISTS ${name}2 SYNC;

        CREATE TABLE ${name}1 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/$name', 'r1') ORDER BY key;
        CREATE TABLE ${name}2 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/$name', 'r2') ORDER BY key;

        -- The second replica does not obtain the parts of the first one, and the parts are not merged yet.
        SYSTEM STOP REPLICATION QUEUES ${name}2;
        SYSTEM STOP MERGES ${name}1;

        INSERT INTO ${name}1 VALUES (1);
        INSERT INTO ${name}1 VALUES (2);

        SYSTEM ENABLE FAILPOINT $PAUSE;
        SYSTEM ENABLE FAILPOINT $FAULT;
    "

    # The query is paused after the second replica has registered itself for the part, and it fails after that.
    $CLICKHOUSE_CLIENT -q "INSERT INTO ${name}2 VALUES (1)" 2>&1 | grep -o -m1 'FAULT_INJECTED' &

    # The part is replaced with the result of a merge in the meantime.
    $CLICKHOUSE_CLIENT -q "
        SYSTEM WAIT FAILPOINT $PAUSE PAUSE;
        SYSTEM START MERGES ${name}1;
        OPTIMIZE TABLE ${name}1 FINAL;
    "
    wait_for_result "$parts" 1

    $CLICKHOUSE_CLIENT -q "SELECT 'parts', ($parts), 'the registration is inherited', ($replicas_with_some_rows)"

    if [ "$with_keeper_error" == 1 ]; then
        $CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT $KEEPER_ERROR"
    fi

    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $PAUSE"
    wait

    if [ "$with_keeper_error" == 1 ]; then
        # The fail point works once.
        $CLICKHOUSE_CLIENT -q "SELECT 'the request has failed', NOT enabled FROM system.fail_points WHERE name = '$KEEPER_ERROR'"
        wait_for_result "$replicas_with_some_rows" 0
    fi

    $CLICKHOUSE_CLIENT -q "
        SELECT '${name}2', count() FROM ${name}2;
        SELECT 'the registration is removed', ($replicas_with_some_rows) = 0;
    "

    # The data is on one replica, so the repeated INSERT does not reach the quorum.
    $CLICKHOUSE_CLIENT -q "INSERT INTO ${name}1 SETTINGS insert_quorum = 2, insert_quorum_timeout = 1000 VALUES (1)" 2>&1 | grep -o -m1 'UNKNOWN_STATUS_OF_INSERT'

    $CLICKHOUSE_CLIENT -q "
        SYSTEM START REPLICATION QUEUES ${name}2;
        SYSTEM SYNC REPLICA ${name}2;
        SELECT '${name}2', count() FROM ${name}2;

        INSERT INTO ${name}1 SETTINGS insert_quorum = 2 VALUES (1);
        SELECT '${name}1', count() FROM ${name}1;

        DROP TABLE ${name}1 SYNC;
        DROP TABLE ${name}2 SYNC;
    "
}

echo 'The registration is removed by the query'
run_case a 0

echo 'The request of the query fails, and it is repeated'
run_case b 1
