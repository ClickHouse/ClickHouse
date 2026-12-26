#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test relies on the number of replicas of the table and reads the nodes of the table in Keeper by its path.
# no-parallel, no-fasttest: the test enables fail points.

# If the data of an INSERT is a duplicate of a part that the replica does not have, the replica stores the data as that part:
# it moves the part to its place, registers itself for the part in Keeper, and makes the part visible.
# A replica that is registered for a part has the part: an INSERT with a quorum counts the registered replicas.
# So when the request that registers the replica is sent, the part is made visible, also if the query fails after that
# or if the result of the request is unknown: the replica has the part, and it has the part after a restart as well.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FAULT=simple_replicated_merge_tree_fail_after_registering_duplicate
KEEPER_ERROR=simple_replicated_merge_tree_keeper_error_on_registering_replica

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAULT; SYSTEM DISABLE FAILPOINT $KEEPER_ERROR"' EXIT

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

# The arguments: the name of the table, the fail point, and the error of the query.
function run_case()
{
    local name=$1
    local failpoint=$2
    local error=$3

    # The number of the replicas that are registered for the part.
    local replicas_of_part="SELECT extract(value, 'replicas: ([^\\n]*)') FROM system.zookeeper
        WHERE path = '/clickhouse/tables/$CLICKHOUSE_DATABASE/$name/parts/all' AND name = 'all_0_0_0'"

    $CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
        DROP TABLE IF EXISTS ${name}1 SYNC;
        DROP TABLE IF EXISTS ${name}2 SYNC;

        CREATE TABLE ${name}1 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/$name', 'r1') ORDER BY key;
        CREATE TABLE ${name}2 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/$name', 'r2') ORDER BY key;

        -- The second replica does not obtain the parts of the first one, and it does not look for the parts that it does not have.
        SYSTEM STOP REPLICATION QUEUES ${name}2;
        INSERT INTO ${name}1 VALUES (1);

        SYSTEM ENABLE FAILPOINT $failpoint;
    "

    $CLICKHOUSE_CLIENT -q "INSERT INTO ${name}2 VALUES (1)" 2>&1 | grep -o -m1 "$error"

    # If the result of the request is unknown, the request is repeated.
    wait_for_result "$replicas_of_part" 2

    $CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
        SELECT '${name}2', count() FROM ${name}2;
        SELECT 'replicas registered for the part', ($replicas_of_part);

        -- The table is loaded again, as after a restart of the server. The second replica cannot fetch the part.
        SYSTEM STOP REPLICATED SENDS ${name}1;
        DETACH TABLE ${name}2;
        ATTACH TABLE ${name}2;
        SELECT '${name}2 after it is loaded again', count() FROM ${name}2;

        -- The data is on two replicas, so the repeated INSERT reaches the quorum.
        INSERT INTO ${name}1 SETTINGS insert_quorum = 2, insert_quorum_timeout = 20000 VALUES (1);
        SELECT 'the quorum is reached';
        SELECT '${name}1', count() FROM ${name}1;

        DROP TABLE ${name}1 SYNC;
        DROP TABLE ${name}2 SYNC;
    "
}

echo 'The query fails after the replica has registered itself'
run_case a "$FAULT" 'FAULT_INJECTED'

echo 'The result of the request that registers the replica is unknown'
run_case b "$KEEPER_ERROR" 'KEEPER_EXCEPTION'
