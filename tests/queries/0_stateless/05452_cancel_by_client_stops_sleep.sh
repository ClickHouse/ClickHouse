#!/usr/bin/env bash
# Tags: no-distributed-plan
# Tag no-distributed-plan: the tasks of the cancelled queries keep sleeping for up to 5 minutes and fail the hung check, https://github.com/ClickHouse/ClickHouse/issues/141488

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A query cancelled by its client over the native protocol must stop a long `sleepEachRow` block (300 s here)
# instead of running it to the end. The cases are independent, so they run concurrently and print in order at the end.

settings="max_block_size = 100, max_threads = 1, function_sleep_max_microseconds_per_block = 600000000"

function count_queries()
{
    $CLICKHOUSE_CURL -sS "$CLICKHOUSE_URL" -d "SELECT count() FROM system.processes WHERE $1"
}

# The query has been running for a while, so it is sleeping.
function wait_for_query()
{
    local where=$1
    local start=$SECONDS
    while (( SECONDS - start < 60 )); do
        [ "$(count_queries "$where AND elapsed > 1")" = 1 ] && return
        sleep 0.1
    done
    echo "query did not start: $where"
}

function wait_until_gone()
{
    local name=$1 where=$2
    local start=$SECONDS
    while (( SECONDS - start < 60 )); do
        if [ "$(count_queries "$where")" = 0 ]; then
            echo "$name: stopped"
            return
        fi
        sleep 0.2
    done
    echo "$name: still running"
    $CLICKHOUSE_CLIENT -q "KILL QUERY WHERE $where SYNC FORMAT Null"
}

# The remote part of a query whose initiator is killed: the initiator cancels it with a `Cancel` packet.
function case_remote()
{
    local query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_remote"
    $CLICKHOUSE_CLIENT --query_id "$query_id" -q "
        SELECT count() FROM remote('127.0.0.2', numbers(100)) WHERE sleepEachRow(3) = 0
        SETTINGS prefer_localhost_replica = 0, $settings" >/dev/null 2>&1 &
    wait_for_query "initial_query_id = '$query_id' AND NOT is_initial_query AND query LIKE '%sleepEachRow%'"
    $CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id = '$query_id' SYNC FORMAT Null"
    wait_until_gone "remote" "initial_query_id = '$query_id'"
}

# The remote part of a cluster table function: one stream sleeps on the first URL (6000 rows, 300 s), the other keeps
# asking the initiator for the next of the 300 one-row URLs, so the `Cancel` is received by a read task request
# (`interactive_delay` keeps the connection's own thread from reading it first).
function case_cluster()
{
    local query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_cluster"
    local url="http://127.0.0.1:${CLICKHOUSE_PORT_HTTP}/?query=SELECT+{0..300}+AS+n+FROM+numbers(6000)+WHERE+n+%3D+0+OR+number+%3D+0"
    $CLICKHOUSE_CLIENT --query_id "$query_id" -q "
        SELECT count() FROM urlCluster('test_shard_localhost', '$url', 'TSV', 'x UInt64') WHERE x + sleepEachRow(0.05) >= 0
        SETTINGS max_threads = 2, max_threads_min_free_memory_per_thread = 0, use_concurrency_control = 0, max_block_size = 10000,
            input_format_parallel_parsing = 0, function_sleep_max_microseconds_per_block = 600000000, interactive_delay = 10000000
        " >/dev/null 2>&1 &
    wait_for_query "initial_query_id = '$query_id' AND NOT is_initial_query AND read_rows >= 6000"
    $CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id = '$query_id' SYNC FORMAT Null"
    wait_until_gone "cluster function" "initial_query_id = '$query_id'"
}

# The client dies while it receives the result of one stream and the other one sleeps, so the server sees that on a
# write (`interactive_delay` keeps it from polling the socket first). The first stream is longer than the test profile's
# `max_rows_to_read` allows.
function case_select_killed()
{
    local query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_select_killed"
    $CLICKHOUSE_CLIENT --query_id "$query_id" --interactive_delay 600000000 -q "
        SELECT number, 0 AS s FROM numbers(1000000000) UNION ALL SELECT number, sleepEachRow(3) AS s FROM numbers(100)
        SETTINGS max_threads = 2, max_threads_min_free_memory_per_thread = 0, use_concurrency_control = 0, max_block_size = 100,
            max_rows_to_read = 0, function_sleep_max_microseconds_per_block = 600000000" >/dev/null 2>&1 &
    local client_pid=$!
    wait_for_query "query_id = '$query_id'"
    kill -KILL $client_pid
    wait $client_pid 2>/dev/null
    wait_until_gone "select, client killed" "query_id = '$query_id'"
}

# A query with a completed pipeline (INSERT SELECT) cancelled by `clickhouse-client` on SIGINT.
function case_insert()
{
    local query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_insert"
    $CLICKHOUSE_CLIENT --query_id "$query_id" -q "
        INSERT INTO FUNCTION null('x UInt8') SELECT sleepEachRow(3) FROM numbers(100)
        SETTINGS $settings" >/dev/null 2>&1 &
    local client_pid=$!
    wait_for_query "query_id = '$query_id'"
    kill -INT $client_pid
    wait_until_gone "insert select" "query_id = '$query_id'"
}

# A streamed INSERT: with `parallel_view_processing` the pipeline runs in its own threads, so the server still reads
# from the client while the materialized view sleeps on the first block.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE src (x UInt8) ENGINE = Memory;
    CREATE TABLE dst (x UInt8) ENGINE = Memory;
    CREATE MATERIALIZED VIEW mv TO dst AS SELECT sleepEachRow(3) + x AS x FROM src"

function start_streamed_insert()
{
    local query_id=$1 query=${2:-"INSERT INTO src FORMAT TSV"}
    # A FIFO per query: another client may still be reading its own, and would take this query's data.
    fifo="${CLICKHOUSE_TMP}/${query_id}.fifo"
    rm -f "$fifo"
    mkfifo "$fifo"
    $CLICKHOUSE_CLIENT --query_id "$query_id" --async_insert 0 --parallel_view_processing 1 --max_threads 4 \
        --max_threads_min_free_memory_per_thread 0 --input_format_parallel_parsing 0 --max_insert_block_size 100 \
        --max_block_size 100 --function_sleep_max_microseconds_per_block 600000000 \
        -q "$query" < "$fifo" >/dev/null 2>&1 &
    client_pid=$!
    # Let bash pick the descriptor: under CI, shell_config.sh sends the xtrace to fd 3.
    exec {fifo_fd}>"$fifo"
    seq 150 1>&"${fifo_fd}"
    wait_for_query "query_id = '$query_id' AND read_rows > 0"
}

# After SIGINT, `clickhouse-client` sends a `Cancel` when it reads the next block from stdin.
function case_streamed_insert()
{
    local query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_streamed_insert"
    start_streamed_insert "$query_id"
    kill -INT $client_pid
    seq 100 1>&"${fifo_fd}" 2>/dev/null
    wait_until_gone "streamed insert" "query_id = '$query_id'"
    exec {fifo_fd}>&-
    rm -f "$fifo"
    # The query ends with the client's exception, not with the generic cancellation of the process list entry.
    $CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
    $CLICKHOUSE_CLIENT -q "
        SELECT 'streamed insert exception', errorCodeToName(exception_code) FROM system.query_log
        WHERE current_database = currentDatabase() AND query_id = '$query_id' AND type = 'ExceptionWhileProcessing'"
}

# The client dies, so the server reads the end of the connection instead of a `Cancel`.
function case_streamed_insert_killed()
{
    local query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_streamed_insert_killed"
    start_streamed_insert "$query_id"
    kill -KILL $client_pid
    wait $client_pid 2>/dev/null
    wait_until_gone "streamed insert, client killed" "query_id = '$query_id'"
    exec {fifo_fd}>&-
    rm -f "$fifo"
}

# With `input()` a pipeline thread reads the data, so it is the one that receives the `Cancel`.
function case_input()
{
    local query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_input"
    start_streamed_insert "$query_id" "INSERT INTO src SELECT * FROM input('x UInt8') FORMAT TSV"
    kill -INT $client_pid
    seq 100 1>&"${fifo_fd}" 2>/dev/null
    wait_until_gone "insert select from input" "query_id = '$query_id'"
    exec {fifo_fd}>&-
    rm -f "$fifo"
}

# A completed pipeline that runs inside the query: CREATE TABLE ... AS SELECT in an Atomic database fills the table
# before publishing it. The database is created here, so that a Replicated one does not replay the query under another query id.
ctas_database="${CLICKHOUSE_DATABASE}_ctas"
$CLICKHOUSE_CLIENT -q "CREATE DATABASE $ctas_database ENGINE = Atomic"
function case_ctas()
{
    local query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_ctas"
    $CLICKHOUSE_CLIENT --query_id "$query_id" -q "
        CREATE TABLE $ctas_database.t ENGINE = Memory AS SELECT sleepEachRow(3) AS x FROM numbers(100)
        SETTINGS $settings" >/dev/null 2>&1 &
    local client_pid=$!
    wait_for_query "query_id = '$query_id'"
    kill -INT $client_pid
    wait_until_gone "create as select" "query_id = '$query_id'"
}

# Each case keeps a client running, and a sanitizer client takes hundreds of MiB in the test's memory limited cgroup,
# so at most four cases run at a time.
function run_cases()
{
    local name
    for name in "$@"; do
        # A case's clients are children of its subshell, so the subshell waits for them.
        { "case_$name"; wait; } > "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_${name}.out" &
    done
    wait
    for name in "$@"; do
        cat "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_${name}.out"
        rm -f "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_${name}.out"
    done
}

run_cases remote cluster select_killed insert
run_cases streamed_insert streamed_insert_killed input ctas

$CLICKHOUSE_CLIENT -q "DROP DATABASE $ctas_database"
