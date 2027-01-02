#!/usr/bin/env bash
# Tags: no-replicated-database, no-ordinary-database, no-parallel, no-fasttest, no-random-detach
# Tag no-replicated-database: tables of `Replicated` databases are not reattached.
# Tag no-ordinary-database: `CREATE TABLE ... AS SELECT` fills a temporary table only in an `Atomic` database.
# Tags no-parallel, no-fasttest: the failpoints are server-global state.
# Tag no-random-detach: the test sets `reattach_tables_before_query_execution_probability` itself.

# `reattach_tables_before_query_execution_probability` must not reattach the temporary table of a running
# `CREATE TABLE ... AS SELECT`: the query renames it to the final name without holding a lock on it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CTAS_FP=create_or_replace_before_rename
HOOK_FP=reattach_tables_pause_before_detach
READER_QUERY_ID="${CLICKHOUSE_DATABASE}_reader"
CTAS_OUT="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_ctas.out"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $CTAS_FP" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $HOOK_FP" 2>/dev/null
    rm -f "$CTAS_OUT"
}
trap cleanup EXIT

# The hook pauses at this table when it skips the temporary table. The tables are visited in the order of their
# names, so the hook reaches `_tmp_replace_*` first.
$CLICKHOUSE_CLIENT -q "CREATE TABLE idle (x UInt64) ENGINE = MergeTree ORDER BY x"

# The failpoint is server-global: another `CREATE OR REPLACE` (e.g. of the union table of a system log at its first
# flush) can take the pause, and then the `CREATE` below renames its table at once. The query that holds the pause
# keeps its own `_tmp_replace_*` table until it resumes, so the pause is ours if no other database has one.
paused=0
for _ in {1..10}
do
    $CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT $CTAS_FP"
    $CLICKHOUSE_CLIENT -q "CREATE TABLE t ENGINE = MergeTree ORDER BY x AS SELECT number AS x FROM numbers(10)" >"$CTAS_OUT" 2>&1 &
    ctas_pid=$!
    # The query has filled its temporary table and waits before renaming it to `t`.
    $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $CTAS_FP PAUSE"
    other_tmp_tables=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database != currentDatabase() AND startsWith(name, '_tmp_replace_')")
    tmp_table=$($CLICKHOUSE_CLIENT -q "SELECT name FROM system.tables WHERE database = currentDatabase() AND startsWith(name, '_tmp_replace_')")
    if [ "$other_tmp_tables" = 0 ] && [ -n "$tmp_table" ]
    then
        paused=1
        break
    fi
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $CTAS_FP"
    wait $ctas_pid
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t SYNC"
done

if [ "$paused" = 0 ]
then
    echo "Another query took the pause of $CTAS_FP in every attempt" >&2
    exit 1
fi

$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT $HOOK_FP"

# The hook pauses after checking a table (it is idle), before detaching it.
function run_hook()
{
    $CLICKHOUSE_CLIENT --reattach_tables_before_query_execution_probability 1 -q "SELECT 'query'" >/dev/null 2>&1
}

# The hook skips a table which it finds in use (e.g. by a background task of the server), and then it does not
# reach the failpoint and finishes at once. Repeat the query until it pauses at the failpoint.
# Sets `hook_pid` to the process of the paused query.
function start_paused_hook()
{
    timeout 120 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $HOOK_FP PAUSE" &
    local wait_pid=$!
    for _ in {1..100}
    do
        run_hook &
        hook_pid=$!
        while kill -0 $hook_pid 2>/dev/null && kill -0 $wait_pid 2>/dev/null
        do
            sleep 0.1
        done
        kill -0 $wait_pid 2>/dev/null || break
        wait $hook_pid
    done
    wait $wait_pid
}

start_paused_hook
# The reattach is paused before its `DETACH`.
kill -0 "$hook_pid" 2>/dev/null && echo "paused"

# A slow reader starts using the temporary table after the check, so that a hook which detached it has to wait for
# the reader, while the `CREATE` renames the table. It reads for 30 seconds, to outlast the steps until the rename
# on a slow server, and is killed after them.
# `sleepEachRow` is inside the aggregate, so that the query is not answered from the column statistics without reading the table.
# The rows can be read in one block, so allow sleeping for all of them in one block.
$CLICKHOUSE_CLIENT --query_id "$READER_QUERY_ID" -q "SELECT sum(x + sleepEachRow(3)) FROM \`$tmp_table\` SETTINGS max_block_size = 1, max_threads = 1, function_sleep_max_microseconds_per_block = 60000000" >/dev/null 2>&1 &
reader_pid=$!

for _ in {1..600}
do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE query_id = '$READER_QUERY_ID' AND read_rows > 0")" -ge 1 ] && break
    sleep 0.1
done
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE query_id = '$READER_QUERY_ID' AND read_rows > 0"

$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $HOOK_FP"

# The hook either finishes, or detaches the temporary table and waits for the reader.
for _ in {1..600}
do
    kill -0 "$hook_pid" 2>/dev/null || break
    [ "$($CLICKHOUSE_CLIENT -q "EXISTS TABLE \`$tmp_table\`")" = 0 ] && break
    sleep 0.1
done

# The `CREATE` still waits before the rename.
$CLICKHOUSE_CLIENT -q "EXISTS TABLE t"
$CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT $CTAS_FP"
wait "$ctas_pid"

$CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id = '$READER_QUERY_ID' SYNC SETTINGS kill_throw_if_noop = false" >/dev/null
wait $reader_pid
wait "$hook_pid"

cat "$CTAS_OUT"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(x) FROM t"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND startsWith(name, '_tmp_replace_')"
$CLICKHOUSE_CLIENT -q "EXISTS TABLE idle"
