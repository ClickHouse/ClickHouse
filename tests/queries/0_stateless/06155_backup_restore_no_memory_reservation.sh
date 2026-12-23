#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest
# no-parallel: the `MEMORY RESERVATION` resource and the failpoint are server-wide.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `BACKUP` and `RESTORE` take no memory reservation of their workload: `BACKUP ... ASYNC` and `RESTORE ... ASYNC`
# evaluate the subquery in `PARTITION` after the HTTP request has ended.

workload="w_${CLICKHOUSE_TEST_UNIQUE_NAME}"
backup_dest="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"
# One row per block: `SleepFunctionCalls` grows while the subquery runs.
partition="PARTITION tuple((SELECT toUInt64(sum(sleepEachRow(0.1))) FROM numbers(20) SETTINGS max_block_size = 1))"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT completed_pipeline_pause_before_teardown" 2>/dev/null
    wait
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t, t_null, t_restored, t_restored_on_cluster" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP WORKLOAD IF EXISTS ${workload}_on_cluster" 2>/dev/null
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
    CREATE TABLE t_null (x UInt64) ENGINE = Null;
"
$CLICKHOUSE_CLIENT -q "BACKUP TABLE t TO $backup_dest FORMAT Null"

function allocations()
{
    $CLICKHOUSE_CLIENT -q "SELECT max(allocations) FROM system.scheduler WHERE resource = 'memory' AND position(path, '$workload') > 0"
}

# $1: the statement, $2: the query id. The request stops before it releases its workload resources.
function paused_allocations()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT completed_pipeline_pause_before_teardown"
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&query_id=$2&workload=$workload&reserve_memory=1048576" -d "$1" &
    $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT completed_pipeline_pause_before_teardown PAUSE"
    allocations
}

# Another query of the workload shows its reservation.
paused_allocations "INSERT INTO t_null SELECT 1" "completed_pipeline_pause_failpoint_${CLICKHOUSE_TEST_UNIQUE_NAME}_insert"
$CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT completed_pipeline_pause_before_teardown"
wait
for _ in {1..600}
do
    [ "$(allocations)" = "0" ] && break
    sleep 0.1
done

# $1: the operation id, $2: the status while it runs
function final_status()
{
    for _ in {1..600}
    do
        [ "$($CLICKHOUSE_CLIENT -q "SELECT status FROM system.backups WHERE id = '$1'")" != "$2" ] && break
        sleep 0.1
    done
    $CLICKHOUSE_CLIENT -q "SELECT status FROM system.backups WHERE id = '$1'"
}

# $1: the statement, $2: the operation id, $3: the status while it runs
function check()
{
    local query_id="completed_pipeline_pause_failpoint_$2"
    paused_allocations "$1 SETTINGS id = '$2' ASYNC FORMAT Null" "$query_id"

    # The request ends while the pipeline of the subquery runs.
    local running=0
    for _ in {1..600}
    do
        [ "$($CLICKHOUSE_CLIENT -q "SELECT ProfileEvents['SleepFunctionCalls'] > 0 FROM system.processes WHERE query_id = '$query_id'")" = "1" ] && running=1 && break
        sleep 0.1
    done
    echo "$running"
    $CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT completed_pipeline_pause_before_teardown"
    wait

    final_status "$2" "$3"
}

check "BACKUP TABLE t $partition TO Null" "${CLICKHOUSE_TEST_UNIQUE_NAME}_backup" CREATING_BACKUP
check "RESTORE TABLE t AS t_restored $partition FROM $backup_dest" "${CLICKHOUSE_TEST_UNIQUE_NAME}_restore" RESTORING

# ON CLUSTER in a workload that fits one reservation: the initiator does not block the query of its own host.
$CLICKHOUSE_CLIENT -q "CREATE WORKLOAD ${workload}_on_cluster IN $workload SETTINGS max_memory = '128Mi'"

# $1: the statement, $2: the operation id
function check_on_cluster()
{
    $CLICKHOUSE_CLIENT --workload "${workload}_on_cluster" --reserve_memory 134217728 --workload_admission_timeout_ms 10000 \
        --distributed_ddl_task_timeout 60 -q "$1 SETTINGS id = '$2' FORMAT Null"
    $CLICKHOUSE_CLIENT -q "SELECT status FROM system.backups WHERE id = '$2'"
}

check_on_cluster "BACKUP TABLE t ON CLUSTER test_shard_localhost TO Null" "${CLICKHOUSE_TEST_UNIQUE_NAME}_backup_on_cluster"
check_on_cluster "RESTORE TABLE t AS t_restored_on_cluster ON CLUSTER test_shard_localhost FROM $backup_dest" "${CLICKHOUSE_TEST_UNIQUE_NAME}_restore_on_cluster"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM t_restored_on_cluster"
