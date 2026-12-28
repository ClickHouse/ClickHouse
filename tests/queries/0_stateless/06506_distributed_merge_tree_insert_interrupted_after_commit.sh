#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test creates two replicas of a table in one server and reads the nodes of the table by its path.
# no-parallel, no-fasttest: the test enables a fail point.

# The transaction of an INSERT registers the replica for the new part, and the part is moved from the temporary directory
# of the query to its place after that. If the server is stopped in between, the replica finds the directory by the checksums
# of the part when it starts, and moves it to its place.
# In `DistributedMergeTree` a merge is assigned by a replica that does not have the source parts, so the part can be replaced
# in the common set of parts by the result of a merge that is not produced yet: an INSERT of the same data is a duplicate then.
# The entry of the result has what identifies the data of such a source part, and the replica finds the directory by it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PARTS_PATH="/clickhouse/tables/$CLICKHOUSE_DATABASE/t/parts/all"
PARTS_IN_KEEPER="SELECT arrayStringConcat(arraySort(groupArray(name)), ' ') FROM system.zookeeper WHERE path = '$PARTS_PATH'"
LOCAL_PARTS="SELECT arrayStringConcat(arraySort(groupArray(name)), ' ') FROM system.parts WHERE database = currentDatabase() AND active"

FAILPOINT=simple_replicated_merge_tree_insert_stop_after_commit
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"' EXIT

$CLICKHOUSE_CLIENT --enable_distributed_merge_tree 1 -q "
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;

    -- A part is on one replica: on the one that has inserted it.
    CREATE TABLE r1 (k UInt64) ENGINE = DistributedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY k
        SETTINGS distributed_replicas_per_part = 1, max_replicated_merges_in_queue = 0;
    CREATE TABLE r2 (k UInt64) ENGINE = DistributedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY k
        SETTINGS distributed_replicas_per_part = 1, max_replicated_merges_in_queue = 0;

    SELECT 'The server is stopped between the transaction of an INSERT and the move of its part';

    -- The first replica does nothing in background: it is as a server that is stopped.
    SYSTEM STOP REPLICATION QUEUES r1;
    INSERT INTO r1 VALUES (1);

    SYSTEM ENABLE FAILPOINT $FAILPOINT;
    INSERT INTO r1 VALUES (2); -- { serverError FAULT_INJECTED }

    SELECT 'parts in Keeper', ($PARTS_IN_KEEPER);
    SELECT 'parts of r1', ($LOCAL_PARTS AND table = 'r1');

    DETACH TABLE r1;
    ATTACH TABLE r1;

    SELECT 'parts of r1 after it has started', ($LOCAL_PARTS AND table = 'r1');
    SELECT 'r1', count(), sum(k) FROM r1;
    SYSTEM SYNC REPLICA r2 PULL;
    SELECT 'r2', count(), sum(k) FROM r2;

    SELECT 'A merge is assigned to the part in between';

    SYSTEM STOP REPLICATION QUEUES r1;
    SYSTEM ENABLE FAILPOINT $FAILPOINT;
    INSERT INTO r1 VALUES (3); -- { serverError FAULT_INJECTED }

    -- The second replica does not have the parts, and it assigns the merge: it does not wait for the result.
    SYSTEM SYNC REPLICA r2 PULL;
    OPTIMIZE TABLE r2 FINAL SETTINGS alter_sync = 0;

    SELECT 'parts in Keeper', ($PARTS_IN_KEEPER);
    SELECT 'the entry of the result identifies the data of the source parts',
        extract(value, 'source part digests: (\\\\d+)') FROM system.zookeeper WHERE path = '$PARTS_PATH' AND name = 'all_0_2_1';
    SELECT 'parts of r1', ($LOCAL_PARTS AND table = 'r1');

    -- The client repeats the INSERT: the data is in a part that is replaced by a merge, so it is a duplicate.
    INSERT INTO r2 VALUES (3);

    DETACH TABLE r1;
    ATTACH TABLE r1;

    -- The replica has all source parts of the merge, so it has the rows before the merge is finished.
    SELECT 'r1', count(), sum(k) FROM r1;

    -- The merge can be finished now.
    SYSTEM SYNC REPLICA r1;
    SYSTEM SYNC REPLICA r2;
    SELECT 'r1', count(), sum(k) FROM r1;
    SELECT 'r2', count(), sum(k) FROM r2;
    SELECT 'the entry of the result after it is produced',
        extract(value, 'source part digests: (\\\\d+)') FROM system.zookeeper WHERE path = '$PARTS_PATH' AND name = 'all_0_2_1';
    SELECT 'lost parts', lost_part_count FROM system.replicas WHERE database = currentDatabase() AND table = 'r1';

    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;
"
