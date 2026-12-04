#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test relies on the number of replicas of the table: in a `Replicated` database the tables
# have replicas on the other servers as well, and those find out in background that a part is lost.
# no-parallel, no-fasttest: the test enables a fail point.

# `ATTACH PARTITION` fails after its part is added to the common set of parts: nobody has that part, and its data is only
# in the `detached` directory. The same data is attached again, by another replica or by the same one.
# It must not be skipped as a duplicate of the part that nobody has: that part is removed afterwards as a lost one,
# and the query that has succeeded would have attached nothing.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FAILPOINT=simple_replicated_merge_tree_insert_lose_parts_after_commit
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"' EXIT

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;
    DROP TABLE IF EXISTS single SYNC;

    CREATE TABLE r1 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;
    CREATE TABLE r2 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY key;

    INSERT INTO r1 VALUES (1);
    SYSTEM SYNC REPLICA r2;
    ALTER TABLE r1 DETACH PARTITION tuple() SETTINGS alter_sync = 2;
    SELECT 'detached', table, name FROM system.detached_parts WHERE database = currentDatabase() ORDER BY table;

    -- The replicas do not obtain the parts of each other, and they do not find out in background that a part is lost.
    SYSTEM STOP REPLICATION QUEUES r1;
    SYSTEM STOP REPLICATION QUEUES r2;

    -- The query of the first replica fails when its part is already in the common set of parts.
    SYSTEM ENABLE FAILPOINT $FAILPOINT;
    ALTER TABLE r1 ATTACH PARTITION tuple(); -- { serverError FAULT_INJECTED }
    SYSTEM DISABLE FAILPOINT $FAILPOINT;
    SELECT 'rows', (SELECT count() FROM r1), (SELECT count() FROM r2);

    -- The second replica attaches the same data.
    ALTER TABLE r2 ATTACH PARTITION tuple();
    SELECT 'rows', (SELECT count() FROM r1), (SELECT count() FROM r2);
    SELECT 'detached', table, name FROM system.detached_parts WHERE database = currentDatabase() ORDER BY table;

    -- The first replica obtains the part from the second one.
    SYSTEM START REPLICATION QUEUES r1;
    SYSTEM START REPLICATION QUEUES r2;
    SYSTEM SYNC REPLICA r1;
    SYSTEM SYNC REPLICA r2;
    SELECT 'rows', (SELECT count() FROM r1), (SELECT count() FROM r2);
    SELECT 'the same parts',
        (SELECT groupArray(name) FROM system.parts WHERE database = currentDatabase() AND table = 'r1' AND active)
        = (SELECT groupArray(name) FROM system.parts WHERE database = currentDatabase() AND table = 'r2' AND active);

    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;

    -- The query is repeated on the replica where it has failed.
    CREATE TABLE single (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/single', 'r1') ORDER BY key;
    INSERT INTO single VALUES (1);
    ALTER TABLE single DETACH PARTITION tuple();
    SYSTEM STOP REPLICATION QUEUES single;

    SYSTEM ENABLE FAILPOINT $FAILPOINT;
    ALTER TABLE single ATTACH PARTITION tuple(); -- { serverError FAULT_INJECTED }
    SYSTEM DISABLE FAILPOINT $FAILPOINT;
    SELECT 'rows', count() FROM single;

    ALTER TABLE single ATTACH PARTITION tuple();
    SELECT 'rows', count() FROM single;
    SELECT 'detached', count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'single';

    DROP TABLE single SYNC;
"
