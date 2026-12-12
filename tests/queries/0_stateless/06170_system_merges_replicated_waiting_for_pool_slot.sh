#!/usr/bin/env bash
# Tags: zookeeper, no-parallel, no-fasttest, no-shared-merge-tree, no-replicated-database
# - no-parallel: the test occupies every thread of the pool of merges, and toggles the server-global fail point
#   `merge_task_projection_stage_pause`.
# - no-fasttest: a test that runs alone is kept out of the fast test.
# - no-shared-merge-tree: the test is about the merges and mutations of `ReplicatedMergeTree`.
# - no-replicated-database: the test looks at one replica, and the fail point holds the merges of this server only.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A replica executes the merges and mutations of its replication queue in the background pool, which accepts more
# tasks than it has threads. A merge or mutation that the replica has taken from the queue and that has no thread
# yet is listed in `system.merges` and `SHOW MERGES`, and the `state` column tells that it waits for a slot.

threads=$($CLICKHOUSE_CLIENT --query "SELECT getServerSetting('background_pool_size')")

$CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS t_rmt_blockers SYNC"
$CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS t_rmt_waiting SYNC"
$CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS t_rmt_waiting_mutation SYNC"

# The replica does not assign merges of the first two tables by itself, so the only merges are the ones of
# the `OPTIMIZE` queries below. A merge of the first table stops at its projection, where the fail point holds it.
$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t_rmt_blockers (p UInt16, k UInt64, v UInt64, PROJECTION agg (SELECT p, sum(v) GROUP BY p))
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_rmt_blockers', 'r1') PARTITION BY p ORDER BY k
    SETTINGS max_replicated_merges_in_queue = 0"

$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t_rmt_waiting (k UInt64, v UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_rmt_waiting', 'r1') ORDER BY k
    SETTINGS max_replicated_merges_in_queue = 0"

# A mutation is assigned by the replica itself; it has to be allowed while the pool is busy.
$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t_rmt_waiting_mutation (k UInt64, v UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_rmt_waiting_mutation', 'r1') ORDER BY k
    SETTINGS number_of_free_entries_in_pool_to_execute_mutation = 0,
        merge_selecting_sleep_ms = 100, max_merge_selecting_sleep_ms = 200"

# One partition for every thread of the pool.
$CLICKHOUSE_CLIENT --query "INSERT INTO t_rmt_blockers SELECT number % $threads, number, number FROM numbers($((threads * 10)))"

# The test prints the names of the parts of these two tables. An insert that is retried after a fault injected into
# its requests to Keeper takes another block number, and the names would differ.
$CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability=0 --query "INSERT INTO t_rmt_waiting SELECT number, number FROM numbers(10)"
$CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability=0 --query "INSERT INTO t_rmt_waiting SELECT number, number FROM numbers(10, 10)"
$CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability=0 --query "INSERT INTO t_rmt_waiting_mutation SELECT number, number FROM numbers(10)"

cleanup()
{
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT merge_task_projection_stage_pause" 2>/dev/null
    $CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS t_rmt_blockers SYNC" 2>/dev/null
    $CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS t_rmt_waiting SYNC" 2>/dev/null
    $CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS t_rmt_waiting_mutation SYNC" 2>/dev/null
}
trap cleanup EXIT

# The merges of all partitions of the first table take all the threads and stay there.
$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT merge_task_projection_stage_pause"
$CLICKHOUSE_CLIENT --query "OPTIMIZE TABLE t_rmt_blockers FINAL SETTINGS alter_sync = 0"

held=0
for _ in {1..600}
do
    held=$($CLICKHOUSE_CLIENT --query "
        SELECT count() FROM system.merges
        WHERE database = currentDatabase() AND table = 't_rmt_blockers' AND current_projection != ''")
    [[ "$held" -ge "$threads" ]] && break
    sleep 0.1
done
[[ "$held" -eq "$threads" ]] && echo "every thread of the pool is taken: yes" || echo "every thread of the pool is taken: no (threads=$threads, held=$held)"
$CLICKHOUSE_CLIENT --query "
    SELECT 'states of the merges that hold the threads', groupUniqArray(state), min(thread_id) != 0
    FROM system.merges WHERE database = currentDatabase() AND table = 't_rmt_blockers'"

# The replica takes this merge and this mutation from its queue, and they have nowhere to be executed.
$CLICKHOUSE_CLIENT --query "OPTIMIZE TABLE t_rmt_waiting FINAL SETTINGS alter_sync = 0"
$CLICKHOUSE_CLIENT --query "ALTER TABLE t_rmt_waiting_mutation UPDATE v = v + 1 WHERE 1 SETTINGS mutations_sync = 0"

for _ in {1..600}
do
    listed=$($CLICKHOUSE_CLIENT --query "
        SELECT uniqExact(table) FROM system.merges
        WHERE database = currentDatabase() AND table IN ('t_rmt_waiting', 't_rmt_waiting_mutation')")
    [[ "$listed" -ge 2 ]] && break
    sleep 0.1
done

echo 'system.merges'
$CLICKHOUSE_CLIENT --query "
    SELECT table, source_part_names, result_part_name, is_mutation, state, thread_id, progress, rows_read
    FROM system.merges
    WHERE database = currentDatabase() AND table IN ('t_rmt_waiting', 't_rmt_waiting_mutation')
    ORDER BY table"

# The table, `is_mutation` and `state`.
echo 'SHOW MERGES'
$CLICKHOUSE_CLIENT --query "SHOW MERGES LIKE 't_rmt_waiting%'" | cut -f 1,6,9 | sort

# For the replication queue they are being executed.
echo 'entries of the replication queue'
$CLICKHOUSE_CLIENT --query "
    SELECT table, type, is_currently_executing FROM system.replication_queue
    WHERE database = currentDatabase() AND table IN ('t_rmt_waiting', 't_rmt_waiting_mutation')
    ORDER BY table"

$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT merge_task_projection_stage_pause"
$CLICKHOUSE_CLIENT --query "SYSTEM SYNC REPLICA t_rmt_blockers"
$CLICKHOUSE_CLIENT --query "SYSTEM SYNC REPLICA t_rmt_waiting"
$CLICKHOUSE_CLIENT --query "SYSTEM SYNC REPLICA t_rmt_waiting_mutation"

# A merge can stay in the list for a moment after its entry has left the queue.
for _ in {1..600}
do
    listed=$($CLICKHOUSE_CLIENT --query "
        SELECT count() FROM system.merges
        WHERE database = currentDatabase() AND table IN ('t_rmt_blockers', 't_rmt_waiting', 't_rmt_waiting_mutation')")
    [[ "$listed" -eq 0 ]] && break
    sleep 0.1
done
echo "merges after the queue is processed: $listed"
$CLICKHOUSE_CLIENT --query "
    SELECT table, groupArray(name), sum(rows) FROM system.parts
    WHERE database = currentDatabase() AND table IN ('t_rmt_waiting', 't_rmt_waiting_mutation') AND active
    GROUP BY table ORDER BY table"
$CLICKHOUSE_CLIENT --query "SELECT 'sums', (SELECT sum(v) FROM t_rmt_waiting), (SELECT sum(v) FROM t_rmt_waiting_mutation)"
