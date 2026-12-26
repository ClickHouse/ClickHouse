#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The background pool accepts more merges and mutations than it has threads, so a merge or a mutation that has been
# assigned can wait in the queue of the pool for a free thread. `system.merges` and `SHOW MERGES` list it from the
# moment it is assigned, and the `state` column tells that it waits.
#
# The test runs in `clickhouse-local` to have a pool of its own: one thread that accepts three tasks. A merge paused
# by a fail point holds the thread, while a merge of another table and a mutation wait in the queue.

merges_of_the_test="system.merges WHERE database = currentDatabase() AND table LIKE 't_merges_waiting_%'"

# `clickhouse-local` is a single session, so a wait cannot be a loop of the shell around it: repeat a query that
# sleeps while the pool has fewer than three tasks of the test, and does nothing otherwise.
function wait_for_three_tasks()
{
    for seconds in 0.01 0.02 0.05 0.1 0.2 0.5 1 $(yes 2 | head -n 30)
    do
        echo "SELECT sleep($seconds) FROM (SELECT count() AS tasks FROM $merges_of_the_test) WHERE tasks < 3 FORMAT Null;"
    done
}

output=$({
    cat <<EOF
-- A merge is assigned only by \`SYSTEM SCHEDULE MERGE\`. The other settings let a table live with a pool this small.
CREATE TABLE t_merges_waiting_1 (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS merge_selector_algorithm = 'Manual',
    number_of_free_entries_in_pool_to_execute_mutation = 0,
    number_of_free_entries_in_pool_to_lower_max_size_of_merge = 0,
    number_of_free_entries_in_pool_to_execute_optimize_entire_partition = 0;

CREATE TABLE t_merges_waiting_2 AS t_merges_waiting_1;

INSERT INTO t_merges_waiting_1 SELECT number, number FROM numbers(100);
INSERT INTO t_merges_waiting_1 SELECT number, number FROM numbers(100, 100);
INSERT INTO t_merges_waiting_1 SELECT number, number FROM numbers(200, 100);
INSERT INTO t_merges_waiting_2 SELECT number, number FROM numbers(100);
INSERT INTO t_merges_waiting_2 SELECT number, number FROM numbers(100, 100);

SELECT 'threads and tasks of the pool', getServerSetting('background_pool_size'), value
FROM system.metrics WHERE metric = 'BackgroundMergesAndMutationsPoolSize';

-- The first merge stops after it has written its part and holds the only thread of the pool.
SYSTEM ENABLE FAILPOINT merge_mutate_task_pause_after_part_handoff;
SYSTEM SCHEDULE MERGE t_merges_waiting_1 PARTS 'all_1_1_0', 'all_2_2_0';
SYSTEM WAIT FAILPOINT merge_mutate_task_pause_after_part_handoff PAUSE;

-- The merge of the other table and the mutation of the part that the first merge has not taken are assigned
-- to the pool and wait there.
SYSTEM SCHEDULE MERGE t_merges_waiting_2 PARTS 'all_1_1_0', 'all_2_2_0';
ALTER TABLE t_merges_waiting_1 UPDATE v = v + 1 WHERE 1 SETTINGS mutations_sync = 0;
EOF
    wait_for_three_tasks

    cat <<EOF
SELECT 'system.merges';
SELECT table, source_part_names, result_part_name, is_mutation, state, thread_id != 0 AS has_thread, progress, rows_read
FROM $merges_of_the_test ORDER BY table, is_mutation;

SHOW MERGES LIKE 't_merges_waiting_%' FORMAT JSONEachRow;

-- The pool executes all the three.
SYSTEM DISABLE FAILPOINT merge_mutate_task_pause_after_part_handoff;
SYSTEM SYNC MERGES t_merges_waiting_1;
SYSTEM SYNC MERGES t_merges_waiting_2;
-- A mutation that waits for its turn waits for the first mutation as well.
ALTER TABLE t_merges_waiting_1 UPDATE v = v WHERE 0 SETTINGS mutations_sync = 1;

SELECT 'after the pool has executed everything';
SELECT table, name FROM system.parts WHERE database = currentDatabase() AND table LIKE 't_merges_waiting_%' AND active ORDER BY table, name;
SELECT count(), sum(v) FROM t_merges_waiting_1;
SELECT count(), sum(v) FROM t_merges_waiting_2;
EOF
} | ${CLICKHOUSE_LOCAL} --multiquery --ignore-error -- --background_pool_size=1 --background_merges_mutations_concurrency_ratio=3 2>&1)

# Everything but the rows of `SHOW MERGES`.
echo "$output" | grep -v '^{'

# `SHOW MERGES`: the table, `is_mutation` and `state` of every row.
echo 'SHOW MERGES'
echo "$output" | grep '^{' | sed -E 's/^\{"table":"([a-z0-9_]+)".*"is_mutation":"?([0-9]+)"?.*"state":"([A-Za-z]+)".*/\1 \2 \3/' | sort
