#!/usr/bin/env bash
# Tags: no-parallel
# no-parallel: the server allows only one MASTER THREAD / WORKER THREAD resource at a time

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# While the only CPU slot is held by a sleeping query, the fair node of A, B and C (H has another priority) loses its only
# active child A, is activated again by B and is then removed. The priority node above it must count it once.

resource=r_$CLICKHOUSE_TEST_UNIQUE_NAME
all=all_$CLICKHOUSE_TEST_UNIQUE_NAME
a=a_$CLICKHOUSE_TEST_UNIQUE_NAME
b=b_$CLICKHOUSE_TEST_UNIQUE_NAME
c=c_$CLICKHOUSE_TEST_UNIQUE_NAME
h=h_$CLICKHOUSE_TEST_UNIQUE_NAME
holder=${CLICKHOUSE_TEST_UNIQUE_NAME}_holder

# Bounds every client call, so a wedged query cannot block `wait` until the test timeout
CALL_TIMEOUT=60
# The waiters run for tens of seconds on sanitizer builds under the thread fuzzer of the flaky check
WAITER_TIMEOUT=120

function cleanup()
{
    timeout $CALL_TIMEOUT $CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id = '$holder' SYNC FORMAT Null" >& /dev/null
    wait
    for workload in "$a" "$b" "$c" "$h" "$all"; do
        timeout $CALL_TIMEOUT $CLICKHOUSE_CLIENT -q "DROP WORKLOAD IF EXISTS $workload" >& /dev/null
    done
    timeout $CALL_TIMEOUT $CLICKHOUSE_CLIENT -q "DROP RESOURCE IF EXISTS $resource" >& /dev/null
}
trap cleanup EXIT

function wait_for_one()
{
    for _ in {1..600}; do
        [[ $(timeout $CALL_TIMEOUT $CLICKHOUSE_CLIENT -q "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "Timeout: $1"
}

function wait_for_active_workload()
{
    wait_for_one "SELECT is_active FROM system.scheduler WHERE resource = '$resource' AND type = 'workload' AND endsWith(path, '/$1')"
}

function print_priority_active_children()
{
    echo "priority node active children: $(timeout $CALL_TIMEOUT $CLICKHOUSE_CLIENT -q "SELECT active_children FROM system.scheduler WHERE resource = '$resource' AND type = 'priority'")"
}

timeout $CALL_TIMEOUT $CLICKHOUSE_CLIENT -nm -q "
CREATE RESOURCE $resource (MASTER THREAD, WORKER THREAD);
CREATE WORKLOAD $all SETTINGS max_concurrent_threads = 1;
CREATE WORKLOAD $a IN $all;
CREATE WORKLOAD $b IN $all;
CREATE WORKLOAD $c IN $all;
CREATE WORKLOAD $h IN $all SETTINGS priority = 1;
"

# CI may inject `use_concurrency_control = 0`, which takes the threads without asking the workload for them.
timeout $CALL_TIMEOUT $CLICKHOUSE_CLIENT --query_id "$holder" --workload "$h" -q "SELECT sleepEachRow(3) FROM numbers(20) SETTINGS max_threads = 1, max_block_size = 1, use_concurrency_control = 1 FORMAT Null" >& /dev/null &
wait_for_one "SELECT inflight_requests FROM system.scheduler WHERE resource = '$resource' AND type = 'inflight_limit'"
wait_for_one "SELECT read_rows >= 1 FROM system.processes WHERE query_id = '$holder'"

# Each waiter uses more CPU than its first quantum, so it waits for the slot
waiter_query="SELECT count() FROM numbers(200000000) SETTINGS max_threads = 1, max_block_size = 65505, use_concurrency_control = 1, max_rows_to_read = 0, max_bytes_to_read = 0, max_execution_time = $WAITER_TIMEOUT FORMAT Null"

timeout $WAITER_TIMEOUT $CLICKHOUSE_CLIENT --workload "$a" -q "$waiter_query" &
pid_a=$!
wait_for_active_workload "$a"

# The fair node loses its only active child, then B activates it again
timeout $CALL_TIMEOUT $CLICKHOUSE_CLIENT -q "CREATE OR REPLACE WORKLOAD $a IN $all SETTINGS priority = 2"
timeout $WAITER_TIMEOUT $CLICKHOUSE_CLIENT --workload "$b" -q "$waiter_query" &
pid_b=$!
wait_for_active_workload "$b"
print_priority_active_children

# The fair node is removed
timeout $CALL_TIMEOUT $CLICKHOUSE_CLIENT -q "CREATE OR REPLACE WORKLOAD $c IN $all SETTINGS priority = 3"
print_priority_active_children

# Frees the slot, so B and then A are dequeued through the priority node
timeout $CALL_TIMEOUT $CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id = '$holder' SYNC FORMAT Null"
wait $pid_b
echo "B: $?"
wait $pid_a
echo "A: $?"
timeout $CALL_TIMEOUT $CLICKHOUSE_CLIENT -q "SELECT 1"
