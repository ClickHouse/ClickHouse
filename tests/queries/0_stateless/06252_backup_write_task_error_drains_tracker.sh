#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest
# no-parallel, no-fasttest: the test uses fail points

# The write phase schedules a task per file but tracks only a bounded number of them at a time,
# collecting finished ones to make room. A write that throws must leave nothing outstanding behind
# it: `~TaskTracker` asserts that it has no task left before it waits, and a write that outlived the
# phase would be writing into a backup already being cleaned up.
#
# Two fail points put the phase in that state. `backup_pause_before_writing_file` holds the first
# write to start, and `backup_fail_writing_file` throws on a later one - in that order, because once
# a write has failed the ones that have not started return without writing, so a pause placed after
# the failure might never be reached. The backup therefore fails with a write still in flight, and
# cannot finish until this test releases that write.
#
# This needs the server to run writes on at least two threads, which `backup_threads` does by
# default: with one, the held write owns the only slot and nothing can fail until it is released.
# The test checks that rather than assuming it - it asks the server for the failure, and reports it
# if it did not happen with the write still held.
#
# What this covers, precisely. `waitAll` walks the tracked writes in the order they were submitted,
# so it is that wait - not the scope guard - which blocks on the held write here; the guard then
# drains the writes queued behind the failing one, which have finished but not been collected. The
# guard's own regression is not visible from SQL either way: without it the assertion in
# `~TaskTracker` aborts a debug build during unwinding, which is what this test sets up.
#
# Reaching the guard while a write is still held needs the error to skip `waitAll`, which happens
# two ways, neither of them drivable from here. It can surface from `TaskTracker::add`, which
# collects only once `2 * backup_threads` writes are tracked: the pool takes no more than
# `backup_threads` at a time, so that many writes must finish first, and the phase stops submitting
# one iteration after a write fails - so whether the failure lands in that window is a race. Or it
# can be thrown by an entry with nothing to write, which runs inline on the submitting thread; that
# needs a base backup to produce such entries, and a second fail point, since the pause below is
# inside the shared job body and an inline entry would take it first.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FAIL=backup_fail_writing_file
PAUSE=backup_pause_before_writing_file

function cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "SYSTEM DISABLE FAILPOINT $PAUSE" 2>/dev/null
    ${CLICKHOUSE_CLIENT} -q "SYSTEM DISABLE FAILPOINT $FAIL" 2>/dev/null
    rm -f "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_out"
}
trap cleanup EXIT

fail_id=${CLICKHOUSE_TEST_UNIQUE_NAME}_fail
retry_id=${CLICKHOUSE_TEST_UNIQUE_NAME}_retry
backup="Disk('backups', '$retry_id')"
out="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_out"

# One wide part per partition, a dozen or so files each, so writes overlap and there is one for each
# fail point to take. The partition count is over `max_partitions_per_insert_block`, lifted here only.
${CLICKHOUSE_CLIENT} -m --query "
DROP TABLE IF EXISTS t;
CREATE TABLE t (x Int32, y String) ENGINE = MergeTree PARTITION BY x ORDER BY x SETTINGS min_bytes_for_wide_part = 0;
SYSTEM STOP MERGES t;
INSERT INTO t SELECT number, toString(number) FROM numbers(128) SETTINGS max_partitions_per_insert_block = 0;
"

${CLICKHOUSE_CLIENT} -q "
SYSTEM ENABLE FAILPOINT $PAUSE;
SYSTEM ENABLE FAILPOINT $FAIL;
"

# Every `FAULT_INJECTED` thrown so far. The fail point is the only source of one here, so a rise in
# this counter is the server saying that a write has thrown.
faults_before=$(${CLICKHOUSE_CLIENT} -q "SELECT sum(value) FROM system.errors WHERE name = 'FAULT_INJECTED'")

${CLICKHOUSE_CLIENT} --query "BACKUP TABLE ${CLICKHOUSE_DATABASE}.t TO $backup SETTINGS id = '$fail_id'" > "$out" 2>&1 &
backup_pid=$!

# Blocks until a write is held, so from here on one write is in flight for certain. The timeout keeps
# a server that somehow holds none to a failed test rather than a hung one.
timeout 60 ${CLICKHOUSE_CLIENT} -q "SYSTEM WAIT FAILPOINT $PAUSE PAUSE"

# A different write has now thrown, with the held one still held: the phase is failing around a
# write in flight, which is the state being tested, rather than merely having a write in flight.
for _ in {1..300}
do
    faults_now=$(${CLICKHOUSE_CLIENT} -q "SELECT sum(value) FROM system.errors WHERE name = 'FAULT_INJECTED'")
    [ "$faults_now" -gt "$faults_before" ] && break
    sleep 0.1
done
if [ "$faults_now" -gt "$faults_before" ]
then
    echo "a write failed while another was in flight"
else
    echo "no write failed while another was in flight"
fi

# Long enough for a phase that abandons the write in flight to have finished the backup by now. Ask
# the server rather than the client process, which can still be alive after being sent the error.
# This pins down the phase, not one of the two waits inside it: a failed backup must not return
# while any write it started is still running, whichever wait is the one holding it.
sleep 3
${CLICKHOUSE_CLIENT} -q "
SELECT if(status = 'CREATING_BACKUP', 'waits for the write in flight', 'returned while a write was in flight')
FROM system.backups WHERE id = '$fail_id'
"

${CLICKHOUSE_CLIENT} -q "SYSTEM DISABLE FAILPOINT $PAUSE"
wait "$backup_pid"

# The failing write's own error is what the backup reports, not an error from the wait around it.
grep -o "FAULT_INJECTED" "$out" | head -n1

${CLICKHOUSE_CLIENT} -q "SYSTEM DISABLE FAILPOINT $FAIL"

# The server is still usable and the failed backup cleaned up after itself, so the same destination
# can be written again.
${CLICKHOUSE_CLIENT} --query "BACKUP TABLE ${CLICKHOUSE_DATABASE}.t TO $backup SETTINGS id = '$retry_id'" | grep -o "BACKUP_CREATED"

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS ${CLICKHOUSE_DATABASE}.t"
