#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest
# no-parallel, no-fasttest: the test uses fail points and reads a server-wide metric

# A task of `RESTORE` that the thread pool has accepted uses the `RestorerFromBackup` of the query, so the query keeps
# track of it and waits for it before it finishes. Keeping track of a task allocates, and that allocation is made
# before the task is scheduled: if it fails, there is no task yet, and the query fails with nothing left behind.
#
# The fail point `backup_metadata_finder_fail_to_track_task` stands for a failure of that allocation, so the test tells the right
# order from the wrong one only by where the fail point is. With the allocation after the scheduling, the query fails
# with its task accepted but not waited for. The `INSERT` paused below makes such a task visible: it holds the write
# lock of the table, so the task stays in the pool, and the metric above zero, after the query has finished.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT backup_metadata_finder_fail_to_track_task" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT restore_pause_before_data_restore_tasks" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT infinite_sleep" 2>/dev/null
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -m -q "
DROP TABLE IF EXISTS t;
CREATE TABLE t (x UInt64) ENGINE = Log;
INSERT INTO t VALUES (1), (2), (3);
BACKUP TABLE t TO $backup FORMAT Null;
"

# An `INSERT` paused inside `sleep` holds the write lock of the table.
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT infinite_sleep"
$CLICKHOUSE_CLIENT -q "INSERT INTO t SELECT 4 FROM numbers(1) WHERE sleep(0.001) = 0" &
timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT infinite_sleep PAUSE"

# Make the scheduling of the task that restores the data of the table fail. The restore is paused right before it,
# when all its earlier tasks have finished.
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT restore_pause_before_data_restore_tasks"
$CLICKHOUSE_CLIENT -q "RESTORE TABLE t FROM $backup SETTINGS allow_non_empty_tables = 1" 2>&1 | grep -o -m1 "FAULT_INJECTED" &
restore_pid=$!
timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT restore_pause_before_data_restore_tasks PAUSE"
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT backup_metadata_finder_fail_to_track_task"
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT restore_pause_before_data_restore_tasks"
wait $restore_pid

# The restore has finished, so none of its tasks is queued or running. The metric also counts the job that runs the
# query itself, which ends a moment after the query returns, hence the wait. A task left behind stays blocked on the
# write lock for `lock_acquire_timeout`, which is longer than this wait.
deadline=$((SECONDS + 30))
while [ $SECONDS -lt "$deadline" ]
do
    scheduled=$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.metrics WHERE metric = 'RestoreThreadsScheduled'")
    [ "$scheduled" = "0" ] && break
    sleep 0.1
done
echo "$scheduled"

$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT infinite_sleep"
wait

# The same restore works without the fail point.
$CLICKHOUSE_CLIENT -q "RESTORE TABLE t FROM $backup SETTINGS allow_non_empty_tables = 1 FORMAT Null"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(x) FROM t"

$CLICKHOUSE_CLIENT -q "DROP TABLE t"
