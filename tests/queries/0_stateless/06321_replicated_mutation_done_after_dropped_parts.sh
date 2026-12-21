#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database, no-shared-merge-tree, no-fasttest
# no-replicated-database: the replicas on the other servers of the database would mutate and drop the parts too,
# and the test needs exactly one lagging replica that it controls.
# no-shared-merge-tree: the test is about the replication queue of ReplicatedMergeTree.
# no-fasttest: Too slow for fast test (~14s), covered by regular stateless runs.

# A mutation is not finished on a replica while the replica still has a part with the old data,
# even if a queued DROP_PART or DROP_RANGE is going to remove that part.
# Otherwise `mutations_sync` returns and the replica still shows the deleted rows.
# `SYSTEM STOP REPLICATION QUEUES` keeps the drop in the queue of the lagging replica.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The reads go over HTTP: under sanitizers a client launch takes longer than the 0.1 s between the polls.
function query()
{
    $CLICKHOUSE_CURL -sS "$CLICKHOUSE_URL" -d "$1"
}

# Waits until the query returns 1.
function wait_for()
{
    while clickhouse_test_time_left
    do
        if [[ $(query "$1") == "1" ]]
        then
            return
        fi
        sleep 0.1
    done
}

function is_done()
{
    query "SELECT is_done FROM system.mutations WHERE database = currentDatabase() AND table = '$1'"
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

# The mutation leaves the part empty on r2, and the cleanup thread of r2 drops the empty part with DROP_PART.
# r1 pulls the DROP_PART before it executes its own MUTATE_PART.
function drop_part()
{
    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS r1;
        DROP TABLE IF EXISTS r2;
        CREATE TABLE r1 (key Int) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t1', 'r1') ORDER BY tuple() SETTINGS $SETTINGS;
        CREATE TABLE r2 (key Int) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t1', 'r2') ORDER BY tuple() SETTINGS $SETTINGS;

        INSERT INTO r1 VALUES (1);
        SYSTEM SYNC REPLICA r2;
        SYSTEM STOP REPLICATION QUEUES r1;
        ALTER TABLE r2 DELETE WHERE 1 SETTINGS mutations_sync = 1;
    "
    wait_for "SELECT count() > 0 FROM system.replication_queue WHERE database = currentDatabase() AND table = 'r1' AND type = 'DROP_PART'"
    echo "drop_part: is_done before the drop $(is_done_before_the_drop r1)"
    echo "drop_part: rows before the drop $(query "SELECT count() FROM r1")"
    $CLICKHOUSE_CLIENT -q "
        SYSTEM START REPLICATION QUEUES r1;
        SYSTEM SYNC REPLICA r1;
    "
    wait_for "SELECT is_done FROM system.mutations WHERE database = currentDatabase() AND table = 'r1'"
    echo "drop_part: is_done after the drop $(is_done r1)"
    echo "drop_part: rows after the drop $(query "SELECT count() FROM r1")"
    $CLICKHOUSE_CLIENT -q "DROP TABLE r1 SYNC; DROP TABLE r2 SYNC"
}

# The mutation is loaded on r3 while the DROP_RANGE of the partition is the only entry in its queue.
function drop_range()
{
    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS r3;
        DROP TABLE IF EXISTS r4;
        CREATE TABLE r3 (key Int) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t2', 'r3') ORDER BY tuple() SETTINGS $SETTINGS;
        CREATE TABLE r4 (key Int) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t2', 'r4') ORDER BY tuple() SETTINGS $SETTINGS;

        INSERT INTO r3 VALUES (1);
        SYSTEM SYNC REPLICA r3;
        SYSTEM SYNC REPLICA r4;
        SYSTEM STOP REPLICATION QUEUES r3;
        ALTER TABLE r4 DROP PARTITION tuple() SETTINGS alter_sync = 1;
    "
    wait_for "SELECT count() > 0 FROM system.replication_queue WHERE database = currentDatabase() AND table = 'r3' AND type = 'DROP_RANGE'"
    $CLICKHOUSE_CLIENT -q "ALTER TABLE r3 DELETE WHERE 1 SETTINGS mutations_sync = 0"
    echo "drop_range: is_done before the drop $(is_done_before_the_drop r3)"
    echo "drop_range: rows before the drop $(query "SELECT count() FROM r3")"
    $CLICKHOUSE_CLIENT -q "
        SYSTEM START REPLICATION QUEUES r3;
        SYSTEM SYNC REPLICA r3;
    "
    wait_for "SELECT is_done FROM system.mutations WHERE database = currentDatabase() AND table = 'r3'"
    echo "drop_range: is_done after the drop $(is_done r3)"
    echo "drop_range: rows after the drop $(query "SELECT count() FROM r3")"
    $CLICKHOUSE_CLIENT -q "DROP TABLE r3 SYNC; DROP TABLE r4 SYNC"
}

# Same as the first case, but the queue of r5 is stopped before the insert into r5,
# so r5 has not executed the GET_PART of its own part yet when it pulls the DROP_PART.
function local_insert()
{
    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS r5;
        DROP TABLE IF EXISTS r6;
        CREATE TABLE r5 (key Int) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t3', 'r5') ORDER BY tuple() SETTINGS $SETTINGS;
        CREATE TABLE r6 (key Int) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t3', 'r6') ORDER BY tuple() SETTINGS $SETTINGS;

        SYSTEM STOP REPLICATION QUEUES r5;
        INSERT INTO r5 VALUES (1);
        SYSTEM SYNC REPLICA r6;
        ALTER TABLE r6 DELETE WHERE 1 SETTINGS mutations_sync = 1;
    "
    wait_for "SELECT count() > 0 FROM system.replication_queue WHERE database = currentDatabase() AND table = 'r5' AND type = 'DROP_PART'"
    echo "local_insert: is_done before the drop $(is_done_before_the_drop r5)"
    echo "local_insert: rows before the drop $(query "SELECT count() FROM r5")"
    $CLICKHOUSE_CLIENT -q "
        SYSTEM START REPLICATION QUEUES r5;
        SYSTEM SYNC REPLICA r5;
    "
    wait_for "SELECT is_done FROM system.mutations WHERE database = currentDatabase() AND table = 'r5'"
    echo "local_insert: is_done after the drop $(is_done r5)"
    echo "local_insert: rows after the drop $(query "SELECT count() FROM r5")"
    $CLICKHOUSE_CLIENT -q "DROP TABLE r5 SYNC; DROP TABLE r6 SYNC"
}

# The insert into r7 has committed its part in Keeper, but the part is not active on r7 yet,
# while r8 fetches it, mutates it to an empty part and drops it.
function commit()
{
    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS r7;
        DROP TABLE IF EXISTS r8;
        CREATE TABLE r7 (key Int) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t4', 'r7') ORDER BY tuple() SETTINGS $SETTINGS, sleep_before_commit_local_part_in_replicated_table_ms = 8000;
        CREATE TABLE r8 (key Int) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t4', 'r8') ORDER BY tuple() SETTINGS $SETTINGS;

        SYSTEM STOP REPLICATION QUEUES r7;
    "
    $CLICKHOUSE_CLIENT -q "INSERT INTO r7 VALUES (1)" &
    wait_for "SELECT count() = 1 FROM r8"
    $CLICKHOUSE_CLIENT -q "ALTER TABLE r8 DELETE WHERE 1 SETTINGS mutations_sync = 1"
    wait_for "SELECT count() > 0 FROM system.replication_queue WHERE database = currentDatabase() AND table = 'r7' AND type = 'DROP_PART'"
    wait
    echo "commit: is_done before the drop $(is_done_before_the_drop r7)"
    echo "commit: rows before the drop $(query "SELECT count() FROM r7")"
    $CLICKHOUSE_CLIENT -q "
        SYSTEM START REPLICATION QUEUES r7;
        SYSTEM SYNC REPLICA r7;
    "
    wait_for "SELECT is_done FROM system.mutations WHERE database = currentDatabase() AND table = 'r7'"
    echo "commit: is_done after the drop $(is_done r7)"
    echo "commit: rows after the drop $(query "SELECT count() FROM r7")"
    $CLICKHOUSE_CLIENT -q "DROP TABLE r7 SYNC; DROP TABLE r8 SYNC"
}

# r9 pulls the DROP_PART while it fetches the part slowly: the drop waits for the fetch,
# and the fetched part is active until the drop removes it.
function fetch()
{
    local fetching="SELECT count() FROM system.replicated_fetches WHERE database = currentDatabase() AND table = 'r9'"
    local result
    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS r9;
        DROP TABLE IF EXISTS r10;
        CREATE TABLE r9 (key Int) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t5', 'r9') ORDER BY tuple() SETTINGS $SETTINGS, max_replicated_fetches_network_bandwidth = 100;
        CREATE TABLE r10 (key Int) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t5', 'r10') ORDER BY tuple() SETTINGS $SETTINGS;

        INSERT INTO r10 VALUES (1);
    "
    wait_for "$fetching"
    $CLICKHOUSE_CLIENT -q "ALTER TABLE r10 DELETE WHERE 1 SETTINGS mutations_sync = 1"
    wait_for "SELECT count() > 0 OR ($fetching) = 0 FROM system.replication_queue WHERE database = currentDatabase() AND table = 'r9' AND type = 'DROP_PART'"
    result=$(is_done_before_the_drop r9)
    # Once the fetch is finished, the drop removes the part and the mutation is done.
    if [[ $(query "$fetching") == "0" ]]
    then
        result=0
    fi
    echo "fetch: is_done while the part is fetched $result"
    $CLICKHOUSE_CLIENT -q "SYSTEM SYNC REPLICA r9"
    wait_for "SELECT is_done FROM system.mutations WHERE database = currentDatabase() AND table = 'r9'"
    echo "fetch: is_done after the drop $(is_done r9)"
    echo "fetch: rows after the drop $(query "SELECT count() FROM r9")"
    $CLICKHOUSE_CLIENT -q "DROP TABLE r9 SYNC; DROP TABLE r10 SYNC"
}

# The cases use different tables, so they run in parallel; their output is printed in a fixed order.
function run_in_parallel()
{
    for c in "$@"
    do
        "$c" > "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_$c.out" &
    done
    wait
    for c in "$@"
    do
        cat "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_$c.out"
        rm -f "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_$c.out"
    done
}

run_in_parallel drop_part drop_range local_insert
# These two rely on time windows (the commit delay, the slow fetch), so the other cases do not run beside them.
run_in_parallel commit fetch
