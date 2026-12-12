#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test relies on the number of replicas of the table.
# no-parallel, no-fasttest: the test enables a fail point.

# A replica adds a fetched part to its working set, and then it tells in Keeper that it has the part,
# so the inserts with a quorum count the replica: it has the inserted rows.
# - For a part of the common set, it is written to the entry of the part.
# - For a source part of a merge whose result nobody has, it is written to the entry of the result.
# If the request to Keeper fails, the part is not fetched again, and the request is repeated.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FAILPOINT=simple_replicated_merge_tree_keeper_error_after_adding_fetched_part
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"' EXIT

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    SELECT 'A part of the common set';

    DROP TABLE IF EXISTS a1 SYNC;
    DROP TABLE IF EXISTS a2 SYNC;

    CREATE TABLE a1 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/a', 'r1') ORDER BY key;
    CREATE TABLE a2 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/a', 'r2') ORDER BY key;

    SYSTEM STOP FETCHES a2;
    INSERT INTO a1 VALUES (1);

    -- The request to Keeper fails after the part is added to the working set.
    SYSTEM ENABLE FAILPOINT $FAILPOINT;
    SYSTEM START FETCHES a2;
    SYSTEM SYNC REPLICA a2;
    SELECT 'a2', count() FROM a2;

    SYSTEM FLUSH LOGS part_log;
    SELECT 'the request of the replica has failed', count() > 0 FROM system.part_log
    WHERE database = currentDatabase() AND table = 'a2' AND event_type = 'DownloadPart' AND error != 0 AND exception LIKE '%Injected fault%';

    -- The data of this INSERT is already inserted, so it waits for the quorum of the data that was inserted before.
    -- The second replica is counted, although its request has failed once.
    INSERT INTO a1 SETTINGS insert_quorum = 2, insert_quorum_timeout = 20000 VALUES (1);
    SELECT 'the quorum is reached';

    DROP TABLE a1 SYNC;
    DROP TABLE a2 SYNC;

    SELECT 'A source part of a merge';

    DROP TABLE IF EXISTS b1 SYNC;
    DROP TABLE IF EXISTS b2 SYNC;

    -- The first replica assigns merges, but it does not do them. The second replica does not do merges as well.
    CREATE TABLE b1 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/b', 'r1') ORDER BY key
        SETTINGS always_fetch_merged_part = 1;
    CREATE TABLE b2 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/b', 'r2') ORDER BY key;
    SYSTEM STOP MERGES b2;

    INSERT INTO b1 VALUES (1);
    SYSTEM SYNC REPLICA b2;
    SYSTEM STOP FETCHES b2;
    INSERT INTO b1 VALUES (2);
    OPTIMIZE TABLE b1 FINAL SETTINGS alter_sync = 0;

    -- Nobody has the result of the merge, so the second replica fetches the source part that it does not have.
    -- The request to Keeper fails after the part is added to the working set.
    SYSTEM ENABLE FAILPOINT $FAILPOINT;
    SYSTEM START FETCHES b2;
    SYSTEM SYNC REPLICA b2 LIGHTWEIGHT;

    SELECT table, count(), sum(rows) FROM system.parts WHERE database = currentDatabase() AND active GROUP BY table ORDER BY table;

    SYSTEM FLUSH LOGS part_log;
    SELECT 'the request of the replica has failed', count() > 0 FROM system.part_log
    WHERE database = currentDatabase() AND table = 'b2' AND event_type = 'DownloadPart' AND error != 0 AND exception LIKE '%Injected fault%';

    -- It waits for the quorum of the part that is inside the result of the merge.
    INSERT INTO b1 SETTINGS insert_quorum = 2, insert_quorum_timeout = 20000 VALUES (2);
    SELECT 'the quorum is reached';

    SYSTEM START MERGES b2;
    SYSTEM SYNC REPLICA b2;
    SYSTEM SYNC REPLICA b1;
    SELECT table, count(), sum(rows) FROM system.parts WHERE database = currentDatabase() AND active GROUP BY table ORDER BY table;

    DROP TABLE b1 SYNC;
    DROP TABLE b2 SYNC;
"
