#!/usr/bin/env bash
# Tags: no-parallel
# - no-parallel: the `QUERY` and `MEMORY RESERVATION` resources are server-wide, and the check of
#   `max_concurrent_queries_for_all_users` counts the queries of the whole server

# A query waiting for workload admission (a query slot or a memory reservation) is shown in `system.processes`,
# and `KILL QUERY`, `replace_running_query`, a client `Cancel` packet and a closed HTTP connection end the wait.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

prefix="${CLICKHOUSE_DATABASE}"
wl="${prefix}_wl"
wl_memory="${prefix}_wl_memory"

function cleanup()
{
    # Nothing is left to kill when the test passes
    $CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id LIKE '${prefix}\_%' SYNC FORMAT Null" > /dev/null 2>&1
    $CLICKHOUSE_CLIENT -m -q "
        DROP WORKLOAD IF EXISTS ${wl};
        DROP WORKLOAD IF EXISTS ${wl_memory};
        DROP RESOURCE IF EXISTS ${prefix}_query;
        DROP RESOURCE IF EXISTS ${prefix}_memory;
    "
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -m -q "
    CREATE RESOURCE ${prefix}_query (QUERY);
    CREATE RESOURCE ${prefix}_memory (MEMORY RESERVATION);
    CREATE WORKLOAD ${wl} SETTINGS max_concurrent_queries = 1;
    CREATE WORKLOAD ${wl_memory} SETTINGS max_memory = '10Mi';
"

# Waits until the query `$1` is in `system.processes` with `admission_state` `$2`.
function wait_for_state()
{
    for _ in {1..600}
    do
        if [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE query_id = '$1' AND admission_state = '$2'") == 1 ]]
        then
            return
        fi
        sleep 0.1
    done
    echo "Query $1 did not reach $2"
}

# Waits until the query `$1` has left `system.processes`.
function wait_for_exit()
{
    for _ in {1..600}
    do
        if [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE query_id = '$1'") == 0 ]]
        then
            return
        fi
        sleep 0.1
    done
    echo "Query $1 did not exit"
}

# Runs the query `$3` with the query id `$2` in the background, writing its output to the file `$1`, which
# `print_error` reads once the query has ended.
function start_query()
{
    $CLICKHOUSE_CLIENT --query_id "$2" "${@:4}" -q "$3" > "${CLICKHOUSE_TMP}/$1" 2>&1 &
}

function print_error()
{
    grep -o -m1 -E 'QUERY_WAS_CANCELLED|QUERY_WITH_SAME_ID_IS_ALREADY_RUNNING' "${CLICKHOUSE_TMP}/$1"
}

function exception_code()
{
    $CLICKHOUSE_CLIENT -m -q "
        SYSTEM FLUSH LOGS query_log;
        SELECT errorCodeToName(exception_code) FROM system.query_log
        WHERE current_database = currentDatabase() AND event_date >= yesterday() AND query_id = '$1' AND type != 'QueryStart'"
}

# The holders run until they are killed, so they have no limits: one holds the only query slot of `wl`, the other the whole memory of `wl_memory`.
$CLICKHOUSE_CLIENT --query_id "${prefix}_slot_holder" -q "SELECT count() FROM system.numbers SETTINGS workload = '${wl}', priority = 2, max_rows_to_read = 0, max_execution_time = 0" > /dev/null 2>&1 &
$CLICKHOUSE_CLIENT --query_id "${prefix}_memory_holder" -q "SELECT count() FROM system.numbers SETTINGS workload = '${wl_memory}', reserve_memory = '10Mi', max_rows_to_read = 0, max_execution_time = 0" > /dev/null 2>&1 &
wait_for_state "${prefix}_slot_holder" Admitted
wait_for_state "${prefix}_memory_holder" Admitted

echo "--- KILL QUERY ASYNC"
start_query async.out "${prefix}_async" "SELECT 1 SETTINGS workload = '${wl}'"
waiter_pid=$!
wait_for_state "${prefix}_async" WaitingForQuerySlot
$CLICKHOUSE_CLIENT -q "SELECT workload = '${wl}', admission_state, admission_wait_microseconds > 0, is_cancelled FROM system.processes WHERE query_id = '${prefix}_async'"
$CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id = '${prefix}_async' ASYNC FORMAT Null"
wait "$waiter_pid"
print_error async.out

echo "--- KILL QUERY SYNC"
start_query sync.out "${prefix}_sync" "SELECT 1 SETTINGS workload = '${wl}'"
waiter_pid=$!
wait_for_state "${prefix}_sync" WaitingForQuerySlot
$CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id = '${prefix}_sync' SYNC FORMAT Null"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE query_id = '${prefix}_sync'"
wait "$waiter_pid"
print_error sync.out

echo "--- memory reservation"
start_query memory.out "${prefix}_memory" "SELECT 1 SETTINGS workload = '${wl_memory}', reserve_memory = '1Mi'"
waiter_pid=$!
wait_for_state "${prefix}_memory" WaitingForMemoryReservation
$CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id = '${prefix}_memory' SYNC FORMAT Null"
wait "$waiter_pid"
print_error memory.out

echo "--- duplicate query id"
start_query replaced.out "${prefix}_replaced" "SELECT 1 SETTINGS workload = '${wl}'"
replaced_pid=$!
wait_for_state "${prefix}_replaced" WaitingForQuerySlot
# Rejected at once, not after the wait for admission
$CLICKHOUSE_CLIENT --query_id "${prefix}_replaced" -q "SELECT 1 SETTINGS workload = '${wl}'" 2>&1 | grep -o -m1 'QUERY_WITH_SAME_ID_IS_ALREADY_RUNNING'

echo "--- replace_running_query"
start_query replacing.out "${prefix}_replaced" "SELECT 1 SETTINGS workload = '${wl}'" --replace_running_query 1
replacing_pid=$!
wait "$replaced_pid"
print_error replaced.out
wait_for_state "${prefix}_replaced" WaitingForQuerySlot
$CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id = '${prefix}_replaced' SYNC FORMAT Null"
wait "$replacing_pid"
print_error replacing.out

echo "--- timeout"
$CLICKHOUSE_CLIENT -q "SELECT 1 SETTINGS workload = '${wl}', workload_admission_timeout_ms = 100" 2>&1 | grep -o -m1 'QUERY_SLOT_ACQUISITION_TIMEOUT'

echo "--- a waiting query is not counted in max_concurrent_queries_for_all_users"
$CLICKHOUSE_CLIENT --query_id "${prefix}_not_counted" -q "SELECT 1 SETTINGS workload = '${wl}'" > /dev/null 2>&1 &
waiter_pid=$!
wait_for_state "${prefix}_not_counted" WaitingForQuerySlot
# Running now: the two holders. The query below is the third one, so it passes a limit of 3.
$CLICKHOUSE_CLIENT -q "SELECT 'passed' SETTINGS max_concurrent_queries_for_all_users = 3"
$CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id = '${prefix}_not_counted' SYNC FORMAT Null"
wait "$waiter_pid"

echo "--- a waiting query does not preempt running queries of a lower priority"
start_query priority.out "${prefix}_priority" "SELECT 1 SETTINGS workload = '${wl}', priority = 1"
waiter_pid=$!
wait_for_state "${prefix}_priority" WaitingForQuerySlot
# A running query checks for queries of a higher priority when it reports progress: wait until the holder has done it
rows_before=$($CLICKHOUSE_CLIENT -q "SELECT read_rows FROM system.processes WHERE query_id = '${prefix}_slot_holder'")
for _ in {1..600}
do
    rows=$($CLICKHOUSE_CLIENT -q "SELECT read_rows FROM system.processes WHERE query_id = '${prefix}_slot_holder'")
    [[ "$rows" -gt "$rows_before" ]] && break
    sleep 0.1
done
$CLICKHOUSE_CLIENT -q "SELECT read_rows > ${rows_before}, ProfileEvents['QueryPreempted'] FROM system.processes WHERE query_id = '${prefix}_slot_holder'"
$CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id = '${prefix}_priority' SYNC FORMAT Null"
wait "$waiter_pid"

echo "--- client cancel over TCP"
$CLICKHOUSE_CLIENT --query_id "${prefix}_tcp_cancel" -q "SELECT 1 SETTINGS workload = '${wl}'" > /dev/null 2>&1 &
client_pid=$!
wait_for_state "${prefix}_tcp_cancel" WaitingForQuerySlot
kill -INT "$client_pid"
wait_for_exit "${prefix}_tcp_cancel"
wait "$client_pid"
exception_code "${prefix}_tcp_cancel"

echo "--- client cancel over HTTP"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&query_id=${prefix}_http_cancel&readonly=2&cancel_http_readonly_queries_on_client_close=1&workload=${wl}" \
    -d "SELECT 1" > /dev/null 2>&1 &
curl_pid=$!
wait_for_state "${prefix}_http_cancel" WaitingForQuerySlot
kill "$curl_pid"
wait_for_exit "${prefix}_http_cancel"
wait "$curl_pid"
exception_code "${prefix}_http_cancel"

echo "--- holders"
$CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id IN ('${prefix}_slot_holder', '${prefix}_memory_holder') SYNC FORMAT Null"
wait
