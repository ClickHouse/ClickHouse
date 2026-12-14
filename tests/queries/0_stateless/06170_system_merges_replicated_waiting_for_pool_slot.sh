#!/usr/bin/env bash
# Tags: zookeeper, no-parallel, no-fasttest, no-shared-merge-tree, no-replicated-database, no-random-detach
# - no-parallel: the test occupies every thread of the pool of merges, and toggles the server-global fail point
#   `rmt_mutate_task_pause_in_prepare`.
# - no-fasttest: a test that runs alone is kept out of the fast test.
# - no-shared-merge-tree: the test is about the merges and mutations of `ReplicatedMergeTree`.
# - no-replicated-database: the test looks at one replica, and the fail point holds the mutations of this server only.
# - no-random-detach: `SYSTEM STOP REPLICATION QUEUES` is lost when the table is reattached, so the queue runs before
#   the fail point is enabled and the test waits forever for the expected state.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A replica executes the merges and mutations of its replication queue in the background pool, which accepts more
# tasks than it has threads. A merge or mutation that the replica has taken from the queue and that has no thread
# yet is listed in `system.merges` and `SHOW MERGES`, and the `state` column tells that it waits for a slot.
#
# The pool is shared with every other table of the server, and while the test holds its threads, the merges of
# the other tables pile up in it until it accepts no more tasks. So the test does not add anything to the pool after
# its threads are taken. All the tasks of the test are put into the replication queue of one table while the queue
# is stopped, and go to the pool at once when it is started, in the order of the queue: one mutation more than the
# pool has threads, then a merge. A mutation that gets a thread stops at its first step, where the fail point holds
# it, so the last mutation and the merge never get one.

threads=$($CLICKHOUSE_CLIENT --query "SELECT getServerSetting('background_pool_size')")
mutations=$((threads + 1))

tasks_of_the_test="database = currentDatabase() AND table = 't_rmt_waiting'"

function state_of_the_test()
{
    $CLICKHOUSE_CLIENT --query "
        SELECT 'system.merges', is_mutation, state, thread_id != 0 AS has_thread, count()
        FROM system.merges WHERE $tasks_of_the_test GROUP BY ALL ORDER BY ALL"
    $CLICKHOUSE_CLIENT --query "
        SELECT 'system.replication_queue', type, is_currently_executing, count(), any(postpone_reason)
        FROM system.replication_queue WHERE $tasks_of_the_test GROUP BY ALL ORDER BY ALL"
    $CLICKHOUSE_CLIENT --query "
        SELECT 'pool', metric, value FROM system.metrics
        WHERE metric IN ('BackgroundMergesAndMutationsPoolSize', 'BackgroundMergesAndMutationsPoolTask') ORDER BY metric"
}

# Repeats the query until it returns 1. If it does not within the time limit, tells what the test waited for
# and what it has got instead, and returns an error.
function wait_for()
{
    local what=$1
    local query=$2
    local deadline=$((SECONDS + 100))
    while [[ "$($CLICKHOUSE_CLIENT --query "$query")" != "1" ]]
    do
        if ((SECONDS >= deadline))
        then
            echo "timed out waiting for: $what"
            state_of_the_test
            return 1
        fi
        sleep 0.1
    done
}

$CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS t_rmt_waiting SYNC"

# A mutation has to be allowed while the pool is busy, and all the mutations of the test have to fit into the queue.
$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t_rmt_waiting (p UInt16, k UInt64, v UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_rmt_waiting', 'r1') PARTITION BY p ORDER BY k
    SETTINGS number_of_free_entries_in_pool_to_execute_mutation = 0, max_replicated_mutations_in_queue = 1000,
        merge_selecting_sleep_ms = 100, max_merge_selecting_sleep_ms = 200"

cleanup()
{
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT rmt_mutate_task_pause_in_prepare" 2>/dev/null
    $CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS t_rmt_waiting SYNC" 2>/dev/null
}
trap cleanup EXIT

# One part for every mutation, each in a partition of its own, so that nothing is merged by the replica itself.
# One more part, in the partition 1000, for the merge.
$CLICKHOUSE_CLIENT --query "INSERT INTO t_rmt_waiting SELECT number % $mutations, number, number FROM numbers($((mutations * 10)))"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_rmt_waiting SELECT 1000, number, number FROM numbers(10)"
$CLICKHOUSE_CLIENT --query "SYSTEM SYNC REPLICA t_rmt_waiting"

# The replica puts the tasks into its queue and does not execute them.
$CLICKHOUSE_CLIENT --query "SYSTEM STOP REPLICATION QUEUES t_rmt_waiting"

# A mutation of every partition but the partition 1000: one entry of the queue for every part.
commands=""
for ((partition = 0; partition < mutations; ++partition))
do
    commands+="${commands:+, }UPDATE v = v + 1 IN PARTITION $partition WHERE 1"
done
$CLICKHOUSE_CLIENT --query "ALTER TABLE t_rmt_waiting $commands SETTINGS mutations_sync = 0"

wait_for "the mutations of all the parts in the replication queue" "
    SELECT count() = $mutations FROM system.replication_queue WHERE $tasks_of_the_test AND type = 'MUTATE_PART'" || exit 1

# The merge of the part of the partition 1000: the last entry of the queue.
$CLICKHOUSE_CLIENT --query "OPTIMIZE TABLE t_rmt_waiting PARTITION 1000 FINAL SETTINGS alter_sync = 0"

wait_for "the merge in the replication queue" "
    SELECT count() = 1 FROM system.replication_queue WHERE $tasks_of_the_test AND type = 'MERGE_PARTS'" || exit 1

# The pool has to accept all the tasks of the test. It does not if it is busy with a backlog of the other tables,
# for example after the previous run of this test: wait until most of it is free.
wait_for "enough free slots in the pool" "
    SELECT (SELECT value FROM system.metrics WHERE metric = 'BackgroundMergesAndMutationsPoolSize')
        - (SELECT value FROM system.metrics WHERE metric = 'BackgroundMergesAndMutationsPoolTask') >= $((mutations + 5))" || exit 1

$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT rmt_mutate_task_pause_in_prepare"
$CLICKHOUSE_CLIENT --query "SYSTEM START REPLICATION QUEUES t_rmt_waiting"

# Every thread of the pool is held by a mutation of the test, and the pool has the other two tasks of the test.
wait_for "a mutation on every thread of the pool, and the other two tasks in the pool" "
    SELECT countIf(state = 'Running') = $threads AND count() = $((mutations + 1)) FROM system.merges WHERE $tasks_of_the_test" || exit 1

# The mutations that hold the threads: every one on a thread of its own.
echo 'system.merges'
$CLICKHOUSE_CLIENT --query "
    SELECT if(is_mutation, 'mutation', 'merge'), state,
        count() = $threads AS on_every_thread, uniqExact(thread_id) = $threads AS on_different_threads, min(thread_id) != 0 AS has_thread
    FROM system.merges WHERE $tasks_of_the_test AND state = 'Running'
    GROUP BY ALL ORDER BY ALL"

# The mutation and the merge that the replica has taken from its queue and that have nowhere to be executed.
$CLICKHOUSE_CLIENT --query "
    SELECT if(is_mutation, 'mutation', 'merge'), state, num_parts, partition_id = '1000' AS in_the_partition_of_the_merge, thread_id, progress, rows_read
    FROM system.merges WHERE $tasks_of_the_test AND state != 'Running'
    ORDER BY is_mutation, partition_id"

# The table, `is_mutation` and `state`.
echo 'SHOW MERGES'
$CLICKHOUSE_CLIENT --query "SHOW MERGES LIKE 't_rmt_waiting'" | cut -f 1,6,9 | sort -u

# For the replication queue all of them are being executed.
echo 'entries of the replication queue'
$CLICKHOUSE_CLIENT --query "
    SELECT type, count() = if(type = 'MUTATE_PART', $mutations, 1) AS all_entries, min(is_currently_executing) AS all_are_executing
    FROM system.replication_queue WHERE $tasks_of_the_test
    GROUP BY type ORDER BY type"

$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT rmt_mutate_task_pause_in_prepare"
$CLICKHOUSE_CLIENT --query "SYSTEM SYNC REPLICA t_rmt_waiting"

# A merge can stay in the list for a moment after its entry has left the queue.
wait_for "no merges and mutations of the test in the list" "
    SELECT count() = 0 FROM system.merges WHERE $tasks_of_the_test" || exit 1

# The name of a mutated part has one component more: the version of the mutation.
echo 'after the queue is processed'
$CLICKHOUSE_CLIENT --query "
    SELECT 'parts', count() = $((mutations + 1)) AS all_parts, countIf(length(splitByChar('_', name)) = 5) = $mutations AS mutated_parts,
        countIf(level = 1) AS merged_parts, sum(rows) = $((mutations * 10 + 10)) AS all_rows
    FROM system.parts WHERE $tasks_of_the_test AND active"
$CLICKHOUSE_CLIENT --query "
    SELECT 'values', sumIf(v - k, p != 1000) = $((mutations * 10)) AS mutated, sumIf(v - k, p = 1000) AS not_mutated FROM t_rmt_waiting"
