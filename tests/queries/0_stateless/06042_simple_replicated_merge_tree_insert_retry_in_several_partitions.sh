#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-parallel, no-fasttest
# no-shared-merge-tree: the test is about another table engine.
# no-parallel, no-fasttest: the test enables a fail point.

# An INSERT with parts in two partitions is repeated by the client. The data of the first partition is a duplicate of a part
# that another replica has inserted and this replica does not have, so the new part is stored as that part.
# The data of the second partition was inserted by this replica and lost, so it is not a duplicate, and it is inserted again.
# The part of the first partition is already in the table at that time: it must not be added to the table once more.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FAILPOINT=simple_replicated_merge_tree_insert_lose_parts_after_commit
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"' EXIT

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;

    CREATE TABLE r1 (p UInt64, v UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') PARTITION BY p ORDER BY v;
    CREATE TABLE r2 (p UInt64, v UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') PARTITION BY p ORDER BY v;

    -- The replicas do not obtain the parts of each other, and they do not find out in background that a part is lost.
    SYSTEM STOP REPLICATION QUEUES r1;
    SYSTEM STOP REPLICATION QUEUES r2;

    -- The data of the first partition is inserted by the first replica.
    INSERT INTO r1 SETTINGS insert_deduplication_token = 'x' VALUES (1, 1);

    -- The data of the second partition is inserted by the second replica, and the replica loses the part.
    SYSTEM ENABLE FAILPOINT $FAILPOINT;
    INSERT INTO r2 SETTINGS insert_deduplication_token = 'x' VALUES (2, 2); -- { serverError FAULT_INJECTED }
    SYSTEM DISABLE FAILPOINT $FAILPOINT;
    SELECT 'rows on the second replica', count() FROM r2;

    -- The whole data is inserted again.
    INSERT INTO r2 SETTINGS insert_deduplication_token = 'x' VALUES (1, 1), (2, 2);
    SELECT 'r2', * FROM r2 ORDER BY ALL;
    SELECT 'r2', name, rows FROM system.parts WHERE database = currentDatabase() AND table = 'r2' AND active ORDER BY name;

    -- And once more: now all of it is a duplicate.
    INSERT INTO r2 SETTINGS insert_deduplication_token = 'x' VALUES (1, 1), (2, 2);
    SELECT 'rows on the second replica', count() FROM r2;

    SYSTEM START REPLICATION QUEUES r1;
    SYSTEM START REPLICATION QUEUES r2;
    SYSTEM SYNC REPLICA r1;
    SYSTEM SYNC REPLICA r2;

    SELECT 'r1', * FROM r1 ORDER BY ALL;
    SELECT 'r1', name, rows FROM system.parts WHERE database = currentDatabase() AND table = 'r1' AND active ORDER BY name;
    SELECT 'rows on the second replica', count() FROM r2;

    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;
"
