#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test relies on the number of replicas of the table.
# no-parallel, no-fasttest: the test enables a fail point.

# A replica has fetched a part and added it to its working set, and it has not told about it yet.
# The only replica that is registered as having the part is removed at this moment. Another replica finds out
# that no replica has the part, and it removes the part from the common set of parts as lost.
# The replica that has the part must not show its rows after that: the part is not in the table anymore,
# and its data can be inserted again. The replica keeps a copy of the part in the `detached` directory.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FAILPOINT=simple_replicated_merge_tree_pause_before_registering_fetched_part
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"' EXIT

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;
    DROP TABLE IF EXISTS r3 SYNC;

    CREATE TABLE r1 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;
    CREATE TABLE r2 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY key;

    SYSTEM ENABLE FAILPOINT $FAILPOINT;
    INSERT INTO r1 VALUES (1);

    -- The second replica has fetched the part, and it is about to tell that it has the part.
    SYSTEM WAIT FAILPOINT $FAILPOINT PAUSE;
    SELECT 'rows on the replica that has fetched the part', count() FROM r2;

    DROP TABLE r1 SYNC;

    -- The new replica finds out that no replica has the part.
    CREATE TABLE r3 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r3') ORDER BY key;
    SYSTEM SYNC REPLICA r3;
    SELECT 'lost parts', lost_part_count FROM system.replicas WHERE database = currentDatabase() AND table = 'r3';

    SYSTEM DISABLE FAILPOINT $FAILPOINT;
    SYSTEM SYNC REPLICA r2;

    SELECT 'rows after the part is lost', count() FROM r2;
    SELECT 'detached parts', name FROM system.detached_parts WHERE database = currentDatabase() AND table = 'r2';

    -- It is not a duplicate.
    INSERT INTO r3 VALUES (1);
    SYSTEM SYNC REPLICA r2;
    SELECT 'rows after the data is inserted again', count() FROM r2;

    DROP TABLE r2 SYNC;
    DROP TABLE r3 SYNC;
"
