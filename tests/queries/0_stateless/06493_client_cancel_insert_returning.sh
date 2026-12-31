#!/usr/bin/env bash
# Tags: no-distributed-plan
# Tag no-distributed-plan: the tasks of the cancelled queries keep sleeping for 5 minutes, https://github.com/ClickHouse/ClickHouse/issues/141488

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# One Ctrl+C (SIGINT) must cancel a running `INSERT ... RETURNING`, as it does for `SELECT`.

prefix="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
echo 1 > "${prefix}.tsv"

no_limits="--max_rows_to_read 0 --max_result_rows 0 --max_result_bytes 0"

function count_queries()
{
    $CLICKHOUSE_CURL -sS "$CLICKHOUSE_URL" -d "SELECT count() FROM system.processes WHERE $1"
}

function wait_for_query()
{
    local where=$1
    local start=$SECONDS
    while (( SECONDS - start < 60 )); do
        [ "$(count_queries "$where")" = 1 ] && return
        sleep 0.1
    done
    echo "query did not start: $where"
}

function wait_for_output()
{
    local file=$1
    local start=$SECONDS
    while (( SECONDS - start < 60 )); do
        [ -s "$file" ] && return
        sleep 0.1
    done
    echo "no output: $file"
}

# The callers send one SIGINT. A second one would terminate the client in any case.
function wait_for_exit()
{
    local name=$1 pid=$2
    local start=$SECONDS
    while (( SECONDS - start < 60 )); do
        if ! kill -0 "$pid" 2>/dev/null; then
            wait "$pid"
            echo "$name: client exited with $?"
            return
        fi
        sleep 0.1
    done
    echo "$name: client is still running"
    kill -KILL "$pid"
    wait "$pid" 2>/dev/null
}

function wait_until_gone()
{
    local name=$1 query_id=$2
    local start=$SECONDS
    while (( SECONDS - start < 60 )); do
        if [ "$(count_queries "query_id = '$query_id'")" = 0 ]; then
            echo "$name: query stopped"
            return
        fi
        sleep 0.1
    done
    echo "$name: query is still running"
    $CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id = '$query_id' SYNC FORMAT Null"
}

# One server thread sleeps or sends the result, so another one must read the data.
several_threads="--max_threads 4 --max_threads_min_free_memory_per_thread 0 --use_concurrency_control 0"

# The server reads `Cancel` after all the data packets that are already in the socket buffers. Large packets keep their number
# small, so a slow server gets to `Cancel` in time.
large_packets="--input_format_parallel_parsing 0 --max_insert_block_size 10000"

# The input never ends, so the data is still being sent at the signal. The client is slower than the server, so it does not
# leave the loop that receives the result between two blocks.
function case_sending_data()
{
    local query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_sending_data" started="${prefix}.started"
    # shellcheck disable=SC2086
    yes 1 | $CLICKHOUSE_CLIENT $no_limits $several_threads $large_packets --query_id "$query_id" \
        --output_format_parallel_formatting 0 --max_block_size 1000 -q "
        INSERT INTO FUNCTION null('x UInt64')
        RETURNING (SELECT number, repeat('\t', 1000) FROM numbers(1000000000000)) FORMAT TSV" > >(head -c 1 > "$started"; cat > /dev/null) &
    local client_pid=$!
    wait_for_output "$started"
    # The unread result packets pile up.
    wait_for_query "query_id = '$query_id' AND elapsed > 1"
    kill -INT "$client_pid"
    wait_for_exit "sending data" "$client_pid"
    wait_until_gone "sending data" "$query_id"
    rm -f "$started"
}

# All data is sent, and there is no result yet.
function interrupt_before_result()
{
    local name=$1 query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_$2"
    shift 2
    # shellcheck disable=SC2086
    $CLICKHOUSE_CLIENT $no_limits $several_threads --query_id "$query_id" "$@" \
        --max_block_size 100 --function_sleep_max_microseconds_per_block 600000000 -q "
        INSERT INTO FUNCTION null('x UInt64')
        RETURNING (SELECT sleepEachRow(3) FROM numbers(100)) FROM INFILE '${prefix}.tsv' FORMAT TSV" > /dev/null &
    local client_pid=$!
    wait_for_query "query_id = '$query_id' AND elapsed > 1"
    kill -INT "$client_pid"
    wait_for_exit "$name" "$client_pid"
    wait_until_gone "$name" "$query_id"
}

function case_waiting_for_result()
{
    interrupt_before_result "waiting for result" waiting_for_result
}

# The client sends one `Cancel`, so the server must not take it as a request for a partial result.
function case_partial_result()
{
    interrupt_before_result "waiting for result, partial_result_on_first_cancel" partial_result --partial_result_on_first_cancel 1
}

# The same for a `Cancel` during the upload. `Memory` publishes the rows only when the query finishes. One row of each block is
# enough, and the table stays small.
function case_partial_result_upload()
{
    local name="sending data for input, partial_result_on_first_cancel" query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_partial_result_upload"
    # shellcheck disable=SC2086
    yes 1 | $CLICKHOUSE_CLIENT $large_packets --query_id "$query_id" --partial_result_on_first_cancel 1 -q "
        INSERT INTO t_06493 SELECT x FROM input('x UInt64') WHERE rowNumberInBlock() = 0 FORMAT TSV" &
    local client_pid=$!
    wait_for_query "query_id = '$query_id' AND elapsed > 1"
    kill -INT "$client_pid"
    wait_for_exit "$name" "$client_pid"
    wait_until_gone "$name" "$query_id"
    echo "$name: rows inserted: $($CLICKHOUSE_CLIENT -q "SELECT count() FROM t_06493")"
}

function case_local()
{
    local result="${prefix}.local"
    # shellcheck disable=SC2086
    $CLICKHOUSE_LOCAL $no_limits --max_block_size 1 --max_threads 1 -q "
        INSERT INTO FUNCTION null('x UInt64')
        RETURNING (SELECT number, sleepEachRow(1) FROM numbers(300)) FROM INFILE '${prefix}.tsv' FORMAT TSV" > "$result" &
    local client_pid=$!
    wait_for_output "$result"
    kill -INT "$client_pid"
    wait_for_exit "clickhouse-local" "$client_pid"
    rm -f "$result"
}

# Without an interrupt: the query ends while the client still has data to send, so the client has already seen the final
# packet when it starts to wait for the result.
function case_early_end()
{
    { echo 1; sleep 2; echo 2; } | timeout 60 $CLICKHOUSE_CLIENT --max_insert_block_size 1 --input_format_parallel_parsing 0 -q "
        INSERT INTO FUNCTION null('x UInt64')
        RETURNING (SELECT count()) SELECT x FROM input('x UInt64') LIMIT 1 FORMAT TSV"
    echo "early end: client exited with $?"
}

$CLICKHOUSE_CLIENT -q "CREATE TABLE t_06493 (x UInt64) ENGINE = Memory"

cases="sending_data waiting_for_result partial_result partial_result_upload local early_end"
for name in $cases; do
    "case_$name" > "${prefix}_${name}.out" &
done
wait
for name in $cases; do
    cat "${prefix}_${name}.out"
    rm -f "${prefix}_${name}.out"
done
$CLICKHOUSE_CLIENT -q "DROP TABLE t_06493"
rm -f "${prefix}.tsv"
