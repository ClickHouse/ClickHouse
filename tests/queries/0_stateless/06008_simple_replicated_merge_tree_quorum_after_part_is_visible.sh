#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test relies on the number of replicas of the table.
# no-parallel, no-fasttest: the test enables a fail point.

# An INSERT with a quorum returns when the other replicas have the inserted part, so the queries on these replicas see the data.
# A replica that has fetched the part, but has not added it to its working set yet, is not counted for the quorum.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FAILPOINT=simple_replicated_merge_tree_pause_before_adding_fetched_part
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"' EXIT

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;

    CREATE TABLE r1 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;
    CREATE TABLE r2 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY key;

    SYSTEM ENABLE FAILPOINT $FAILPOINT;
"

# The second replica fetches the part, and it is paused before it adds the part to its working set.
$CLICKHOUSE_CLIENT -q "INSERT INTO r1 SETTINGS insert_quorum = 2, insert_quorum_timeout = 3000 VALUES (1)" 2>&1 | grep -o -m1 'UNKNOWN_STATUS_OF_INSERT'

$CLICKHOUSE_CLIENT -q "
    SYSTEM WAIT FAILPOINT $FAILPOINT PAUSE;
    SELECT 'r1', count() FROM r1;
    SELECT 'r2', count() FROM r2;

    SYSTEM DISABLE FAILPOINT $FAILPOINT;
    SYSTEM SYNC REPLICA r2;

    -- The data of this INSERT is already inserted, so it waits for the quorum of the data that was inserted before.
    INSERT INTO r1 SETTINGS insert_quorum = 2 VALUES (1);
    SELECT 'r1', count() FROM r1;
    SELECT 'r2', count() FROM r2;

    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;
"
