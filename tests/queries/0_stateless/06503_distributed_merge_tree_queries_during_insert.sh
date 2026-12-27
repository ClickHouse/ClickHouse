#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test creates two replicas of a table in one server and reads the nodes of the table by its path.
# no-parallel, no-fasttest: the test enables a fail point.

# The transaction of an INSERT allocates the block number of the part and registers the replica for the part, and the part
# is moved to its place and added to the working set of the replica after that. So the other replicas, and the queries
# of the replica itself, can see the part in the common set of parts while the replica does not have it in the working set.
# A query that runs in between does not fail: the replica that inserts does not read the rows of an INSERT that has not finished,
# and a request of another replica for the part waits until the part is there.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PARTS_PATH="/clickhouse/tables/$CLICKHOUSE_DATABASE/t/parts/all"

FAILPOINT=simple_replicated_merge_tree_insert_pause_after_commit
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"' EXIT

$CLICKHOUSE_CLIENT --enable_distributed_merge_tree 1 -q "
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;

    CREATE TABLE r1 (k UInt64) ENGINE = DistributedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY k
        SETTINGS distributed_replicas_per_part = 2, max_replicated_merges_in_queue = 0;
    CREATE TABLE r2 (k UInt64) ENGINE = DistributedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY k
        SETTINGS distributed_replicas_per_part = 2, max_replicated_merges_in_queue = 0;

    INSERT INTO r1 VALUES (1);
    SYSTEM SYNC REPLICA r2;

    SYSTEM ENABLE FAILPOINT $FAILPOINT;
"

# The INSERT stops after its transaction in Keeper.
$CLICKHOUSE_CLIENT -q "INSERT INTO r1 VALUES (2)" &

$CLICKHOUSE_CLIENT -q "
    SYSTEM WAIT FAILPOINT $FAILPOINT PAUSE;

    -- Both replicas know about the new part.
    SYSTEM SYNC REPLICA r1 PULL;
    SYSTEM SYNC REPLICA r2 PULL;
    SELECT 'parts in Keeper', count() FROM system.zookeeper WHERE path = '$PARTS_PATH';

    -- The replica that inserts is registered for the part, and it does not have the part in the working set.
    SELECT 'r1 during the INSERT', count() FROM r1;
"

# The other replica asks the first one to process the part: the request waits until the INSERT has added the part.
$CLICKHOUSE_CLIENT -q "SELECT 'r2 during the INSERT', count() FROM r2" &

$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"
wait

$CLICKHOUSE_CLIENT -q "
    SYSTEM SYNC REPLICA r2;
    SELECT 'r1', count() FROM r1;
    SELECT 'r2', count() FROM r2;
    SELECT 'active parts', count() FROM system.parts WHERE database = currentDatabase() AND active;

    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;
"
