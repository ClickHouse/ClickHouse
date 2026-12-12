#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest
# no-parallel: the `MEMORY RESERVATION` resource and the failpoints are server-wide.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `BACKUP ... ASYNC` and `RESTORE ... ASYNC` evaluate the subquery in `PARTITION` after the HTTP request has ended.
# Their pipelines use the memory reservation of the query, so it must stay until the operation is done.

workload="w_${CLICKHOUSE_TEST_UNIQUE_NAME}"
backup_dest="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"
# One row per block: `SleepFunctionCalls` grows while the subquery runs.
partition="PARTITION tuple((SELECT toUInt64(sum(sleepEachRow(0.1))) FROM numbers(20) SETTINGS max_block_size = 1))"

function cleanup()
{
    for fp in completed_pipeline_pause_before_teardown backups_pause_before_publishing_progress restore_pause_before_publishing_final_progress
    do
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $fp" 2>/dev/null
    done
    wait
    $CLICKHOUSE_CLIENT -q "DROP WORKLOAD IF EXISTS $workload" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP RESOURCE IF EXISTS memory" 2>/dev/null
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -m -q "
    CREATE OR REPLACE RESOURCE memory (MEMORY RESERVATION);
    CREATE WORKLOAD $workload SETTINGS max_memory = '1Gi';
    DROP TABLE IF EXISTS t;
    CREATE TABLE t (x UInt64) ENGINE = MergeTree PARTITION BY x ORDER BY x;
    INSERT INTO t VALUES (0), (1);
"
$CLICKHOUSE_CLIENT -q "BACKUP TABLE t TO $backup_dest FORMAT Null"

function allocations()
{
    $CLICKHOUSE_CLIENT -q "SELECT max(allocations) FROM system.scheduler WHERE resource = 'memory' AND position(path, '$workload') > 0"
}

# $1: the statement, $2: a failpoint that holds the operation after its subquery, $3: the operation id
function check()
{
    local query_id="completed_pipeline_pause_failpoint_$3"
    $CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT completed_pipeline_pause_before_teardown"
    $CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT $2"

    # The request stops before it releases its workload resources.
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&query_id=$query_id&workload=$workload" -d "$1 SETTINGS id = '$3' ASYNC FORMAT Null" &
    $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT completed_pipeline_pause_before_teardown PAUSE"

    # The request ends while the pipeline of the subquery runs.
    for _ in {1..600}
    do
        [ "$($CLICKHOUSE_CLIENT -q "SELECT ProfileEvents['SleepFunctionCalls'] > 0 FROM system.processes WHERE query_id = '$query_id'")" = "1" ] && break
        sleep 0.1
    done
    $CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT completed_pipeline_pause_before_teardown"
    wait

    # The operation still runs, so it keeps the reservation.
    $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $2 PAUSE"
    allocations
    $CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT $2"

    # It is released when the operation is done.
    for _ in {1..600}
    do
        [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE query_id = '$query_id'")" = "0" ] && [ "$(allocations)" = "0" ] && break
        sleep 0.1
    done
    $CLICKHOUSE_CLIENT -q "SELECT status FROM system.backups WHERE id = '$3'"
    allocations
}

check "BACKUP TABLE t $partition TO Null" backups_pause_before_publishing_progress "${CLICKHOUSE_TEST_UNIQUE_NAME}_backup"
check "RESTORE TABLE t AS t_restored $partition FROM $backup_dest" restore_pause_before_publishing_final_progress "${CLICKHOUSE_TEST_UNIQUE_NAME}_restore"
