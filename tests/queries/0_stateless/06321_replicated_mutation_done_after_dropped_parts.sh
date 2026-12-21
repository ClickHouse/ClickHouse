#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database, no-shared-merge-tree
# no-replicated-database: the replicas on the other servers of the database would mutate and drop the parts too,
# and the test needs exactly one lagging replica that it controls.
# no-shared-merge-tree: the test is about the replication queue of ReplicatedMergeTree.

# A mutation is not finished on a replica while the replica still has a part with the old data,
# even if a queued DROP_PART or DROP_RANGE is going to remove that part.
# Otherwise `mutations_sync` returns and the replica still shows the deleted rows.
# `SYSTEM STOP REPLICATION QUEUES` keeps the drop in the queue of the lagging replica.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Waits until the query returns 1.
function wait_for()
{
    while clickhouse_test_time_left
    do
        if [[ $($CLICKHOUSE_CLIENT -q "$1") == "1" ]]
        then
            return
        fi
        sleep 0.1
    done
}

function is_done()
{
    $CLICKHOUSE_CLIENT -q "SELECT is_done FROM system.mutations WHERE database = currentDatabase() AND table = '$1'"
}

# There is no event for "the mutation is not finalized", so `is_done` is watched for 2 seconds.
function is_done_before_the_drop()
{
    local result
    for _ in {1..20}
    do
        result=$(is_done "$1")
        if [[ $result == "1" ]]
        then
            break
        fi
        sleep 0.1
    done
    echo "$result"
}

SETTINGS="cleanup_delay_period = 1, max_cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, cleanup_thread_preferred_points_per_iteration = 0, remove_empty_parts = 1, empty_parts_lifetime = 0, finished_mutations_to_keep = 100"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS r1;
    DROP TABLE IF EXISTS r2;
    DROP TABLE IF EXISTS r3;
    DROP TABLE IF EXISTS r4;

    CREATE TABLE r1 (key Int) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t1', 'r1') ORDER BY tuple() SETTINGS $SETTINGS;
    CREATE TABLE r2 (key Int) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t1', 'r2') ORDER BY tuple() SETTINGS $SETTINGS;
    CREATE TABLE r3 (key Int) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t2', 'r3') ORDER BY tuple() SETTINGS $SETTINGS;
    CREATE TABLE r4 (key Int) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t2', 'r4') ORDER BY tuple() SETTINGS $SETTINGS;
"

# The mutation leaves the part empty on r2, and the cleanup thread of r2 drops the empty part with DROP_PART.
# r1 pulls the DROP_PART before it executes its own MUTATE_PART.
$CLICKHOUSE_CLIENT -q "
    INSERT INTO r1 VALUES (1);
    SYSTEM SYNC REPLICA r2;
    SYSTEM STOP REPLICATION QUEUES r1;
    ALTER TABLE r2 DELETE WHERE 1 SETTINGS mutations_sync = 1;
"
wait_for "SELECT count() > 0 FROM system.replication_queue WHERE database = currentDatabase() AND table = 'r1' AND type = 'DROP_PART'"
echo "drop_part: is_done before the drop $(is_done_before_the_drop r1)"
echo "drop_part: rows before the drop $($CLICKHOUSE_CLIENT -q "SELECT count() FROM r1")"
$CLICKHOUSE_CLIENT -q "
    SYSTEM START REPLICATION QUEUES r1;
    SYSTEM SYNC REPLICA r1;
"
wait_for "SELECT is_done FROM system.mutations WHERE database = currentDatabase() AND table = 'r1'"
echo "drop_part: is_done after the drop $(is_done r1)"
echo "drop_part: rows after the drop $($CLICKHOUSE_CLIENT -q "SELECT count() FROM r1")"

# The mutation is loaded on r3 while the DROP_RANGE of the partition is in its queue.
$CLICKHOUSE_CLIENT -q "
    INSERT INTO r3 VALUES (1);
    SYSTEM SYNC REPLICA r4;
    SYSTEM STOP REPLICATION QUEUES r3;
    ALTER TABLE r4 DROP PARTITION tuple() SETTINGS alter_sync = 1;
"
wait_for "SELECT count() > 0 FROM system.replication_queue WHERE database = currentDatabase() AND table = 'r3' AND type = 'DROP_RANGE'"
$CLICKHOUSE_CLIENT -q "ALTER TABLE r3 DELETE WHERE 1 SETTINGS mutations_sync = 0"
echo "drop_range: is_done before the drop $(is_done_before_the_drop r3)"
echo "drop_range: rows before the drop $($CLICKHOUSE_CLIENT -q "SELECT count() FROM r3")"
$CLICKHOUSE_CLIENT -q "
    SYSTEM START REPLICATION QUEUES r3;
    SYSTEM SYNC REPLICA r3;
"
wait_for "SELECT is_done FROM system.mutations WHERE database = currentDatabase() AND table = 'r3'"
echo "drop_range: is_done after the drop $(is_done r3)"
echo "drop_range: rows after the drop $($CLICKHOUSE_CLIENT -q "SELECT count() FROM r3")"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;
    DROP TABLE r3 SYNC;
    DROP TABLE r4 SYNC;
"
