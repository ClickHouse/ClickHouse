#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test creates two replicas of a table in one server and reads the nodes of the table by its path.
# no-parallel, no-fasttest: the test enables a fail point.

# The replica that has produced the result of a merge moves the part to its place, registers itself for the part in Keeper,
# and then adds the part to its working set. Another replica can see the registration in between and ask the replica
# to process the part for a query: the request waits until the part is in the working set instead of failing
# with "the part was removed".

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PARTS_PATH="/clickhouse/tables/$CLICKHOUSE_DATABASE/t/parts/all"

FAILPOINT=simple_replicated_merge_tree_pause_before_adding_merged_part
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"' EXIT

$CLICKHOUSE_CLIENT --enable_distributed_merge_tree 1 -q "
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;

    CREATE TABLE r1 (k UInt64) ENGINE = DistributedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY k
        SETTINGS distributed_replicas_per_part = 1, max_replicated_merges_in_queue = 0;
    CREATE TABLE r2 (k UInt64) ENGINE = DistributedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY k
        SETTINGS distributed_replicas_per_part = 1, max_replicated_merges_in_queue = 0;

    -- The parts are on the first replica only, and it is the one that merges them.
    SYSTEM STOP MERGES r2;
    INSERT INTO r1 VALUES (1);
    INSERT INTO r1 VALUES (2);
    SYSTEM SYNC REPLICA r2;

    SYSTEM ENABLE FAILPOINT $FAILPOINT;
"

# The merge stops when the replica has registered itself for the result.
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE r1 FINAL" &

$CLICKHOUSE_CLIENT -q "
    SYSTEM WAIT FAILPOINT $FAILPOINT PAUSE;
    SYSTEM SYNC REPLICA r2 PULL;
    SELECT 'the parts in Keeper', name FROM system.zookeeper WHERE path = '$PARTS_PATH';
    SELECT 'the replicas of the result', name FROM system.zookeeper WHERE path = '$PARTS_PATH/all_0_1_1' AND name LIKE 'replica:%';
"

# The second replica asks the first one to process the result. The request waits for the part.
$CLICKHOUSE_CLIENT -q "SELECT 'r2 during the merge', count() FROM r2 SETTINGS log_comment = 'query_during_merge_$CLICKHOUSE_DATABASE'" &

for _ in {1..300}
do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE Settings['log_comment'] = 'query_during_merge_$CLICKHOUSE_DATABASE' AND elapsed > 0.2")" != "0" ] && break
    sleep 0.1
done

$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"
wait

$CLICKHOUSE_CLIENT -q "
    SELECT 'r1', count() FROM r1;
    SELECT 'r2', count() FROM r2;

    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;
"
