#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test relies on the number of replicas of the table.
# no-parallel, no-fasttest: the test enables a fail point.

# An INSERT into two partitions adds two parts to the common set of parts by one transaction, and then it makes them visible one by one.
# If the query fails when the first part is already visible, that part stays as it is: it is a part of the table,
# and it is in its directory when the table is loaded again. The replica is registered for the second part as well,
# so the part is not removed with the query: the replica moves it to its place in background,
# and the data that is inserted again is a duplicate.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PARTS="SELECT 'part', partition_id, rows FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active ORDER BY partition_id"

FAILPOINT=simple_replicated_merge_tree_insert_fail_between_parts
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"' EXIT

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS t SYNC;

    CREATE TABLE t (p UInt8, key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1')
    PARTITION BY p ORDER BY key;

    SYSTEM ENABLE FAILPOINT $FAILPOINT;
"

$CLICKHOUSE_CLIENT -q "INSERT INTO t VALUES (0, 0), (1, 1)" 2>&1 | grep -o -m1 "FAULT_INJECTED"

$CLICKHOUSE_CLIENT -q "
    SYSTEM SYNC REPLICA t;
    SELECT 'rows', count() FROM t;
    $PARTS;
    SELECT 'name', name FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active ORDER BY name;

    DETACH TABLE t;
    ATTACH TABLE t;
    SYSTEM SYNC REPLICA t;

    SELECT 'rows after the table is attached again', count() FROM t;
    $PARTS;

    -- The data of both parts is a duplicate.
    INSERT INTO t VALUES (0, 0), (1, 1);
    SELECT 'rows after the data is inserted again', count() FROM t;
    $PARTS;

    DROP TABLE t SYNC;
"
