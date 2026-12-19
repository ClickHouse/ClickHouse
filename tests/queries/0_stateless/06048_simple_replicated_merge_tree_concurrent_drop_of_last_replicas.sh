#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the tables are dropped and created by concurrent queries of one server.
# no-parallel, no-fasttest: the test enables fail points.

# Two queries find out at the same time that a table has no replicas anymore: `DROP TABLE` of the last replica
# and `SYSTEM DROP REPLICA`. A table is created at the same path in Keeper right away.
# Only one of the queries removes the nodes of the table from Keeper, and a table cannot be created at this path
# until it has finished: otherwise the nodes of the new table would be removed.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PAUSE_DROP_REPLICA=simple_replicated_merge_tree_pause_after_dropping_replica
PAUSE_DROP_TABLE=simple_replicated_merge_tree_pause_before_removing_table_nodes
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $PAUSE_DROP_REPLICA; SYSTEM DISABLE FAILPOINT $PAUSE_DROP_TABLE"' EXIT

# The path of the tables in Keeper, as the `{database}` macro in the engine arguments expands it.
TABLE_PATH="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;

    CREATE TABLE r1 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;
    INSERT INTO r1 VALUES (1);

    SYSTEM ENABLE FAILPOINT $PAUSE_DROP_REPLICA;
"

# A replica that does not exist anymore is removed, and the query stops before it finds out whether the table has other replicas.
$CLICKHOUSE_CLIENT -q "SYSTEM DROP REPLICA 'removed' FROM ZKPATH '$TABLE_PATH'" &
drop_replica=$!

$CLICKHOUSE_CLIENT -q "
    SYSTEM WAIT FAILPOINT $PAUSE_DROP_REPLICA PAUSE;
    SYSTEM ENABLE FAILPOINT $PAUSE_DROP_TABLE;
"

# The last replica is dropped: its query is the one that removes the nodes of the table, and it stops before that.
$CLICKHOUSE_CLIENT -q "DROP TABLE r1 SYNC" &

$CLICKHOUSE_CLIENT -q "
    SYSTEM WAIT FAILPOINT $PAUSE_DROP_TABLE PAUSE;
    SYSTEM DISABLE FAILPOINT $PAUSE_DROP_REPLICA;
"

# The first query finds out that the table has no replicas. It must not remove the nodes.
wait $drop_replica

# A table is created at the same path. It waits until the nodes of the previous table are removed.
$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    CREATE TABLE r2 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY key
" &

# If the table could be created before that, the query of the last replica would remove its nodes after it continues.
for _ in {1..20}; do
    [ "$($CLICKHOUSE_CLIENT -q "EXISTS TABLE r2")" == "1" ] && break
    sleep 0.1
done

$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $PAUSE_DROP_TABLE"
wait

$CLICKHOUSE_CLIENT -q "
    INSERT INTO r2 VALUES (2);
    SELECT 'rows', count() FROM r2;
    SELECT 'nodes', arraySort(groupArray(name)) FROM system.zookeeper WHERE path = '$TABLE_PATH' AND name IN ('replicas', 'dropped');

    DROP TABLE r2 SYNC;
    SELECT 'tables in Keeper', count() FROM system.zookeeper WHERE path = '/clickhouse/tables/$CLICKHOUSE_DATABASE' AND name = 't';
"
