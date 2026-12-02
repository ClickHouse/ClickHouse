#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test relies on the number of replicas of the table.
# no-parallel, no-fasttest: the test enables a fail point.

# A replica fetches a source part of a merge whose result nobody has, and it tells about it in the entry of the result,
# so the inserts with a quorum count the replica: it has the inserted rows.
# If the request to Keeper fails after the part was added to the working set, the part is not fetched again,
# and the replica tells about the part when it looks at the result of the merge the next time.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FAILPOINT=simple_replicated_merge_tree_keeper_error_after_adding_fetched_source_part
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"' EXIT

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;

    -- The first replica assigns merges, but it does not do them. The second replica does not do merges as well.
    CREATE TABLE r1 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key
        SETTINGS always_fetch_merged_part = 1;
    CREATE TABLE r2 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY key;
    SYSTEM STOP MERGES r2;

    INSERT INTO r1 VALUES (1);
    SYSTEM SYNC REPLICA r2;
    SYSTEM STOP FETCHES r2;
    INSERT INTO r1 VALUES (2);
    OPTIMIZE TABLE r1 FINAL SETTINGS alter_sync = 0;

    -- Nobody has the result of the merge, so the second replica fetches the source part that it does not have.
    -- The request to Keeper fails after the part is added to the working set.
    SYSTEM ENABLE FAILPOINT $FAILPOINT;
    SYSTEM START FETCHES r2;
    SYSTEM SYNC REPLICA r2 LIGHTWEIGHT;

    SELECT table, count(), sum(rows) FROM system.parts WHERE database = currentDatabase() AND active GROUP BY table ORDER BY table;

    SYSTEM FLUSH LOGS part_log;
    SELECT 'the fetch of the source part has failed', count() > 0 FROM system.part_log
    WHERE database = currentDatabase() AND table = 'r2' AND event_type = 'DownloadPart' AND error != 0 AND exception LIKE '%Injected fault%';

    -- The data of this INSERT is already inserted, so it waits for the quorum of the data that was inserted before:
    -- for the part that is inside the result of the merge. The second replica is counted, although its request has failed once.
    INSERT INTO r1 SETTINGS insert_quorum = 2, insert_quorum_timeout = 20000 VALUES (2);
    SELECT 'the quorum is reached';

    SYSTEM START MERGES r2;
    SYSTEM SYNC REPLICA r2;
    SYSTEM SYNC REPLICA r1;
    SELECT table, count(), sum(rows) FROM system.parts WHERE database = currentDatabase() AND active GROUP BY table ORDER BY table;

    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;
"
