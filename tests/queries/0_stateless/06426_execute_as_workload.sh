#!/usr/bin/env bash
# Tags: no-parallel
# no-parallel: the CPU resource schedules the threads of every query on the server

# The statement of `EXECUTE AS` is scheduled in the workload of the target user, not in the one of the impersonating user

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CPU="cpu_06426"
QUERY="query_06426"
MEMORY="memory_06426"
ALL="all_06426"
LOW="low_06426"
OUTER_USER="outer_${CLICKHOUSE_DATABASE}"
TARGET_USER="target_${CLICKHOUSE_DATABASE}"
PROFILE="profile_${CLICKHOUSE_DATABASE}"
HOLDER="holder_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id = '${HOLDER}' SYNC FORMAT Null" 2>/dev/null ||:
    wait
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t, t2"
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${OUTER_USER}, ${TARGET_USER}"
    $CLICKHOUSE_CLIENT -q "DROP SETTINGS PROFILE IF EXISTS ${PROFILE}"
    $CLICKHOUSE_CLIENT -q "DROP WORKLOAD IF EXISTS $LOW"
    $CLICKHOUSE_CLIENT -q "DROP WORKLOAD IF EXISTS $ALL"
    $CLICKHOUSE_CLIENT -q "DROP RESOURCE IF EXISTS $CPU"
    $CLICKHOUSE_CLIENT -q "DROP RESOURCE IF EXISTS $QUERY"
    $CLICKHOUSE_CLIENT -q "DROP RESOURCE IF EXISTS $MEMORY"
}

cleanup
trap cleanup EXIT TERM

$CLICKHOUSE_CLIENT -m -q "
    CREATE RESOURCE $CPU (MASTER THREAD, WORKER THREAD);
    CREATE RESOURCE $QUERY (QUERY);
    CREATE WORKLOAD $ALL;
    CREATE WORKLOAD $LOW IN $ALL;
    CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x AS SELECT number FROM numbers(3000000);
    CREATE USER ${OUTER_USER}, ${TARGET_USER};
    GRANT IMPERSONATE ON ${TARGET_USER} TO ${OUTER_USER};
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t TO ${TARGET_USER};
    GRANT CREATE TABLE ON ${CLICKHOUSE_DATABASE}.* TO ${TARGET_USER};
    GRANT TABLE ENGINE ON Memory TO ${TARGET_USER};
    GRANT KILL QUERY ON *.* TO ${TARGET_USER};
    GRANT SELECT ON system.processes TO ${TARGET_USER};
    GRANT SELECT ON system.scheduler TO ${TARGET_USER};
"

# The query slots admitted and the CPU slots requested in the workload `low`.
# The statement uses CPU for many quanta, and a request canceled at the end of the query counts too.
function low_requests()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT
            (SELECT admits FROM system.scheduler WHERE resource = '$QUERY' AND path = '/$ALL/$LOW/queue'),
            (SELECT dequeued_requests + canceled_requests FROM system.scheduler WHERE resource = '$CPU' AND path = '/$ALL/$LOW/queue')"
}

# Prints whether the statement got a query slot and requested CPU slots in the workload `low`
function execute_as_target()
{
    read -r slots_before cpu_before <<< "$(low_requests)"
    # Parallel replicas would read on other nodes, in their own queries
    $CLICKHOUSE_CLIENT --user "${OUTER_USER}" --enable_parallel_replicas 0 -q "EXECUTE AS ${TARGET_USER} SELECT sum(sipHash64(x, x)) FROM ${CLICKHOUSE_DATABASE}.t $1" >/dev/null
    read -r slots_after cpu_after <<< "$(low_requests)"
    echo "query slot: $((slots_after > slots_before)), cpu: $((cpu_after > cpu_before))"
}

echo "--- the default workload"
execute_as_target ""

echo "--- the workload in the SETTINGS clause of the statement"
execute_as_target "SETTINGS workload = '$LOW'"

echo "--- the workload in the settings profile of the target user"
$CLICKHOUSE_CLIENT -q "CREATE SETTINGS PROFILE ${PROFILE} SETTINGS workload = '$LOW' TO ${TARGET_USER}"
execute_as_target ""

echo "--- a metadata statement is not admitted"
read -r slots_before _ <<< "$(low_requests)"
$CLICKHOUSE_CLIENT --user "${OUTER_USER}" -q "EXECUTE AS ${TARGET_USER} CREATE TABLE ${CLICKHOUSE_DATABASE}.t2 (x UInt64) ENGINE = Memory"
read -r slots_after _ <<< "$(low_requests)"
echo "query slot: $((slots_after > slots_before))"

echo "--- the workload is full"
$CLICKHOUSE_CLIENT -q "CREATE OR REPLACE WORKLOAD $LOW IN $ALL SETTINGS max_concurrent_queries = 1"
$CLICKHOUSE_CLIENT --query_id "${HOLDER}" -q "SELECT sleepEachRow(1) FROM numbers(300) SETTINGS workload = '$LOW', max_block_size = 1, function_sleep_max_microseconds_per_block = 0, max_execution_time = 300" >/dev/null 2>&1 &
for _ in {1..300}
do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE query_id = '${HOLDER}'")" -eq 1 ] && break
    sleep 0.1
done
timeout 60 $CLICKHOUSE_CLIENT --user "${OUTER_USER}" -q "EXECUTE AS ${TARGET_USER} SELECT 1 SETTINGS workload_admission_timeout_ms = 100" 2>&1 | grep -o -m1 "QUERY_SLOT_ACQUISITION_TIMEOUT"
echo "SHOW PROCESSLIST timeouts: $(timeout 60 $CLICKHOUSE_CLIENT --user "${OUTER_USER}" --workload_admission_timeout_ms 100 -q "EXECUTE AS ${TARGET_USER} SHOW PROCESSLIST FORMAT Null" 2>&1 | grep -c "QUERY_SLOT_ACQUISITION_TIMEOUT")"
$CLICKHOUSE_CLIENT --user "${OUTER_USER}" --workload_admission_timeout_ms 5000 -q "EXECUTE AS ${TARGET_USER} KILL QUERY WHERE query_id = '${HOLDER}' SYNC FORMAT Null" 2>&1 | grep -o -m1 "QUERY_SLOT_ACQUISITION_TIMEOUT"
echo "running after KILL QUERY: $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE query_id = '${HOLDER}'")"

echo "--- the memory reservation of the statement"
$CLICKHOUSE_CLIENT -m -q "
    CREATE RESOURCE $MEMORY (MEMORY RESERVATION);
    CREATE OR REPLACE WORKLOAD $LOW IN $ALL SETTINGS max_memory = 1000000000;
"
$CLICKHOUSE_CLIENT --user "${OUTER_USER}" -q "
    EXECUTE AS ${TARGET_USER} SELECT sum(allocated) FROM system.scheduler
    WHERE resource = '$MEMORY' AND type = 'allocation_queue' AND startsWith(path, '/$ALL/$LOW/')
    SETTINGS reserve_memory = 100000000"
