#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test relies on the number of replicas of the table.
# no-parallel, no-fasttest: the test enables a fail point.

# A partition is removed while a replica is fetching a part of it: the replica has registered itself as an owner of the part,
# then the removal is processed by all replicas and the marker of the removed range is deleted, and only after that
# the replica is about to add the fetched part to its working set. The removed rows must not appear again.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FAILPOINT=simple_replicated_merge_tree_pause_before_adding_fetched_part
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"' EXIT

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;

    CREATE TABLE r1 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key
        SETTINGS cleanup_delay_period = 1, cleanup_delay_period_random_add = 0;
    CREATE TABLE r2 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY key
        SETTINGS cleanup_delay_period = 1, cleanup_delay_period_random_add = 0;

    SYSTEM ENABLE FAILPOINT $FAILPOINT;
    INSERT INTO r1 VALUES (1);
    SYSTEM WAIT FAILPOINT $FAILPOINT PAUSE;

    -- The second replica has fetched the part, but it has not added it to the working set yet.
    SELECT 'r2', count() FROM r2;

    -- Both replicas process the removal of the partition.
    ALTER TABLE r1 DROP PARTITION ID 'all' SETTINGS alter_sync = 2;
"

# The marker of the removed range is deleted when all replicas have processed it.
for _ in {1..600}
do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT sum(numChildren) FROM system.zookeeper WHERE path = '/clickhouse/tables/$CLICKHOUSE_DATABASE/t/parts'")" == "0" ] && break
    sleep 0.1
done

$CLICKHOUSE_CLIENT -q "
    SELECT 'nodes of parts', sum(numChildren) FROM system.zookeeper WHERE path = '/clickhouse/tables/$CLICKHOUSE_DATABASE/t/parts';

    -- The second replica finds out that the marker is deleted.
    SYSTEM SYNC REPLICA r2 PULL;

    SYSTEM DISABLE FAILPOINT $FAILPOINT;
    SYSTEM SYNC REPLICA r2;

    SELECT 'r1', count() FROM r1;
    SELECT 'r2', count() FROM r2;
    SELECT 'active parts', count() FROM system.parts WHERE database = currentDatabase() AND active;

    -- The parts that are inserted after that are replicated as usual.
    INSERT INTO r1 VALUES (2);
    SYSTEM SYNC REPLICA r2;
    SELECT 'r2', key FROM r2 ORDER BY key;

    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;
"
