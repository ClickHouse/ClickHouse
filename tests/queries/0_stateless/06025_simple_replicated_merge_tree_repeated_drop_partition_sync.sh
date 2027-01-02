#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test relies on the number of replicas of the table.

# A `DROP PARTITION` query with `alter_sync = 2` waits until all replicas have removed the data.
# Another `DROP PARTITION` of the same partition must not make it return earlier: the marker of the first removal
# stays in Keeper until the replica that is not active has processed it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;

    CREATE TABLE r1 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;
    CREATE TABLE r2 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY key;

    INSERT INTO r1 VALUES (1);
    SYSTEM SYNC REPLICA r2;
    DETACH TABLE r2 SYNC;
"

# The first query removes the data and waits for the replica that is not active.
$CLICKHOUSE_CLIENT -q "
    ALTER TABLE r1 DROP PARTITION tuple() SETTINGS alter_sync = 2, replication_wait_for_inactive_replica_timeout = 5
" 2>&1 | grep -o -m1 "UNFINISHED" &

# The data is removed from the replica of the query before the query starts to wait.
for _ in {1..600}
do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM r1")" == "0" ] && break
    sleep 0.1
done

# The partition is dropped again when it has no parts, and then when it has a new part.
$CLICKHOUSE_CLIENT -q "
    ALTER TABLE r1 DROP PARTITION tuple() SETTINGS alter_sync = 1;
    INSERT INTO r1 VALUES (2);
    ALTER TABLE r1 DROP PARTITION tuple() SETTINGS alter_sync = 1;
"

wait

$CLICKHOUSE_CLIENT -q "
    ATTACH TABLE r2;
    SYSTEM SYNC REPLICA r2;

    SELECT 'r1', count() FROM r1;
    SELECT 'r2', count() FROM r2;

    -- All replicas are active, so a query that waits for the earlier removals as well is finished.
    ALTER TABLE r1 DROP PARTITION tuple() SETTINGS alter_sync = 2;

    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;
"
