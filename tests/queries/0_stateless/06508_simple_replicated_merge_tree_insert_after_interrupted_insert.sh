#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test creates two replicas of a table in one server.
# no-parallel, no-fasttest: the test enables a fail point.

# The temporary directory of an INSERT that was interrupted after its transaction in Keeper is kept by the replica
# after it has started, until the replica has all parts that it is registered for. A temporary directory is held by its name,
# and the name has a number that is counted from zero when the table is loaded. So the first INSERT after the start
# would get the name of the directory of the first INSERT before it: it must get another name.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FAILPOINT=simple_replicated_merge_tree_insert_stop_after_commit
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"' EXIT

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;

    CREATE TABLE r1 (p UInt64, v UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') PARTITION BY p ORDER BY v;
    CREATE TABLE r2 (p UInt64, v UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') PARTITION BY p ORDER BY v;

    -- The first replica does nothing in background: it is as a server that is stopped.
    SYSTEM STOP REPLICATION QUEUES r1;

    -- The first INSERT of the replica is interrupted: the name of its temporary directory has the first number.
    SYSTEM ENABLE FAILPOINT $FAILPOINT;
    INSERT INTO r1 VALUES (1, 1); -- { serverError FAULT_INJECTED }

    -- The part is removed from the common set, so the directory is not the directory of a part of the replica when it starts.
    ALTER TABLE r2 DROP PARTITION 1;

    -- And the replica cannot obtain a part of the other replica when it starts: it does not have all parts,
    -- so it keeps the directory.
    INSERT INTO r2 VALUES (2, 2);
    DETACH TABLE r2;

    DETACH TABLE r1;
    ATTACH TABLE r1;

    -- The first INSERT after the start, into the same partition.
    INSERT INTO r1 VALUES (1, 3);
    SELECT 'r1', * FROM r1 ORDER BY ALL;

    ATTACH TABLE r2;
    SYSTEM SYNC REPLICA r1;
    SYSTEM SYNC REPLICA r2;
    SELECT 'r1', * FROM r1 ORDER BY ALL;
    SELECT 'r2', * FROM r2 ORDER BY ALL;
    SELECT 'lost parts', lost_part_count FROM system.replicas WHERE database = currentDatabase() AND table = 'r1';

    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;
"
