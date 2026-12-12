#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test relies on the number of replicas of the table and reads the nodes of the table in Keeper by its path.
# no-parallel, no-fasttest: the test enables a fail point.

# If the data of an INSERT is a duplicate of a part that the replica does not have, the replica stores the data as that part:
# it moves the part to its place, registers itself for the part in Keeper, and makes the part visible.
# If the query fails after the registration, the replica does not have the part, so it must not remain registered for it:
# an INSERT with a quorum counts the registered replicas.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FAILPOINT=simple_replicated_merge_tree_fail_after_registering_duplicate
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"' EXIT

REPLICAS_OF_PART="SELECT 'replicas registered for the part', extract(value, 'replicas: ([^\\n]*)') FROM system.zookeeper
    WHERE path = '/clickhouse/tables/$CLICKHOUSE_DATABASE/t/parts/all' AND name = 'all_0_0_0'"

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;

    CREATE TABLE r1 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;
    CREATE TABLE r2 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY key;

    -- The second replica does not obtain the parts of the first one, and it does not look for the parts that it does not have.
    SYSTEM STOP REPLICATION QUEUES r2;
    INSERT INTO r1 VALUES (1);

    SYSTEM ENABLE FAILPOINT $FAILPOINT;
"

# The query fails after the second replica has registered itself for the part.
$CLICKHOUSE_CLIENT -q "INSERT INTO r2 VALUES (1)" 2>&1 | grep -o -m1 'FAULT_INJECTED'

$CLICKHOUSE_CLIENT -q "
    SELECT 'r2', count() FROM r2;
    $REPLICAS_OF_PART;
"

# The data is on one replica, so the repeated INSERT does not reach the quorum.
$CLICKHOUSE_CLIENT -q "INSERT INTO r1 SETTINGS insert_quorum = 2, insert_quorum_timeout = 1000 VALUES (1)" 2>&1 | grep -o -m1 'UNKNOWN_STATUS_OF_INSERT'

$CLICKHOUSE_CLIENT -q "
    -- Without the fault the second replica stores the data as the part of the first INSERT.
    INSERT INTO r2 VALUES (1);
    SELECT 'r2', count() FROM r2;
    $REPLICAS_OF_PART;

    INSERT INTO r1 SETTINGS insert_quorum = 2 VALUES (1);
    SELECT 'r1', count() FROM r1;

    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;
"
