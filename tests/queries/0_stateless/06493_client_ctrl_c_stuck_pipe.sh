#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: waits for signals and for the end of cancelled queries.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# One Ctrl+C must stop the client also when it writes to a pipe or to a pager that nobody reads.

fifo="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.fifo"
file="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.outfile"
second_file="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.second"
stderr_file="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.stderr"
query_id=""

settings="max_block_size = 8192, max_threads = 4, output_format_parallel_formatting = 1, max_memory_usage = 0, max_rows_to_read = 0,
    max_result_rows = 0, max_result_bytes = 0, max_execution_time = 0"
query="SELECT number, repeat('x', 100) FROM numbers(1000000000)"

function remove_files()
{
    rm -f "$fifo" "$file" "$second_file" "$stderr_file"
}

# The test keeps the pipe open for reading, but it never reads.
function open_pipe()
{
    remove_files
    mkfifo "$fifo"
    exec {fifo_fd}<>"$fifo"
    query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_$1"
}

function wait_for()
{
    local start=$SECONDS
    while (( SECONDS - start < 60 )); do
        "$@" && return 0
        sleep 0.1
    done
    return 1
}

function progress_of_query()
{
    $CLICKHOUSE_CURL -sS "$CLICKHOUSE_URL" -d "SELECT read_rows FROM system.processes WHERE query_id = '$query_id'"
}

# The query has read something and makes no progress anymore: its output is stuck.
function query_is_stuck()
{
    local before after
    before=$(progress_of_query)
    sleep 0.5
    after=$(progress_of_query)
    [[ "${before:-0}" != 0 && "$before" == "$after" ]]
}

# For an output that begins when the query is over, or that has no server.
function wait_for_first_byte()
{
    read -r -t 60 -N 1 -u "$fifo_fd" || return 1
    # Time to fill the pipe.
    sleep 1
}

function query_is_gone() { [ -z "$(progress_of_query)" ]; }

function client_is_gone() { ! kill -0 "$client_pid" 2>/dev/null; }

function interrupt_client()
{
    local name=$1 client_pid=$2
    kill -INT "$client_pid"
    if wait_for client_is_gone; then
        wait "$client_pid"
        echo "$name: exit code $?"
    else
        echo "$name: the client is stuck"
        kill -KILL "$client_pid"
        wait "$client_pid" 2>/dev/null
    fi
    wait_for query_is_gone || echo "$name: the query is still running"
    exec {fifo_fd}>&-
    [ -f "$stderr_file" ] && cat "$stderr_file"
}

open_pipe select
$CLICKHOUSE_CLIENT --query_id "$query_id" -q "$query SETTINGS $settings FORMAT TSV" >"$fifo" 2>"$stderr_file" {fifo_fd}>&- &
wait_for query_is_stuck || echo "the query did not start"
interrupt_client "SELECT" $!

open_pipe logs
$CLICKHOUSE_CLIENT --query_id "$query_id" --send_logs_level trace -q "$query SETTINGS $settings FORMAT TSV" >"$fifo" 2>&1 {fifo_fd}>&- &
wait_for query_is_stuck || echo "the query did not start"
interrupt_client "SELECT with logs in the same pipe" $!

open_pipe pager
$CLICKHOUSE_CLIENT --query_id "$query_id" --pager 'exec sleep 1000' -q "$query SETTINGS $settings FORMAT TSV" >/dev/null 2>"$stderr_file" {fifo_fd}>&- &
wait_for query_is_stuck || echo "the query did not start"
interrupt_client "pager" $!

open_pipe outfile
$CLICKHOUSE_CLIENT --query_id "$query_id" -q "$query INTO OUTFILE '$file' AND STDOUT FORMAT TSV SETTINGS $settings" >"$fifo" 2>"$stderr_file" {fifo_fd}>&- &
wait_for query_is_stuck || echo "the query did not start"
interrupt_client "INTO OUTFILE AND STDOUT" $!
echo "complete rows at the end of the file: $(tail -n 1 "$file" | grep -c -P '^\d+\tx{100}$')"

# This format writes everything at the end, when the server has already finished the query.
open_pipe outfile_columns
$CLICKHOUSE_CLIENT --query_id "$query_id" -q "
    SELECT number, repeat('x', 100) FROM numbers(50000) INTO OUTFILE '$file' AND STDOUT FORMAT JSONColumns SETTINGS $settings;
    SELECT 'second' INTO OUTFILE '$second_file'" >"$fifo" 2>"$stderr_file" {fifo_fd}>&- &
wait_for_first_byte || echo "the output did not start"
wait_for query_is_gone || echo "the server did not finish the query"
interrupt_client "INTO OUTFILE AND STDOUT, JSONColumns" $!
$CLICKHOUSE_LOCAL -q "SELECT 'rows in the file', count(), max(number) FROM file('$file', JSONColumns, 'number UInt64')"
[ -e "$second_file" ] && echo "the next query was executed"

open_pipe columns
$CLICKHOUSE_CLIENT --query_id "$query_id" -q "
    SELECT number, repeat('x', 100) FROM numbers(50000) FORMAT JSONColumns SETTINGS $settings;
    SELECT 'second' INTO OUTFILE '$second_file'" >"$fifo" 2>"$stderr_file" {fifo_fd}>&- &
wait_for_first_byte || echo "the output did not start"
wait_for query_is_gone || echo "the server did not finish the query"
interrupt_client "SELECT, JSONColumns" $!
[ -e "$second_file" ] && echo "the next query was executed"

# The error of the query goes to the pipe that its rows have filled.
open_pipe error
$CLICKHOUSE_CLIENT --query_id "$query_id" -q "
    SELECT repeat('x', 100000), throwIf(sleepEachRow(0.2) = 0 AND number = 3) FROM numbers(10)
    SETTINGS max_block_size = 1, max_threads = 1, output_format_parallel_formatting = 1 FORMAT TSV" >"$fifo" 2>&1 {fifo_fd}>&- &
wait_for_first_byte || echo "the output did not start"
wait_for query_is_gone || echo "the server did not finish the query"
interrupt_client "SELECT that fails" $!

# With `async_insert` the client would handle it as an ordinary query.
open_pipe returning
$CLICKHOUSE_CLIENT --query_id "$query_id" -q "
    INSERT INTO FUNCTION null('x UInt8') RETURNING ($query) SETTINGS async_insert = 0, $settings VALUES (1);
    SELECT 'second' INTO OUTFILE '$second_file'" >"$fifo" 2>"$stderr_file" {fifo_fd}>&- &
wait_for query_is_stuck || echo "the query did not start"
interrupt_client "INSERT RETURNING" $!
[ -e "$second_file" ] && echo "the next query was executed"

# In clickhouse-local the thread that writes the `Pretty` format cancels the query on its own.
open_pipe local
$CLICKHOUSE_LOCAL -q "$query SETTINGS $settings FORMAT PrettyCompact" >"$fifo" 2>"$stderr_file" {fifo_fd}>&- &
wait_for_first_byte || echo "the output did not start"
interrupt_client "clickhouse-local, Pretty" $!

remove_files
