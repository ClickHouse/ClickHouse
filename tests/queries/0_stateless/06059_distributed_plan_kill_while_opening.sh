#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel
# no-fasttest: the test enables a failpoint.
# no-parallel: the failpoint holds the `open_query` of every distributed query on the server.
#
# A distributed query opens itself on all its workers before its first stage, while it holds the lock its source's `onCancel`
# takes too. The failpoint holds the workers' `open_query` handlers and the query is killed meanwhile: the coordinator stops
# waiting for the opens without them, and once they are released, each open finds the query torn down and cleans its token up.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./distributed_plan.lib
. "$CUR_DIR"/distributed_plan.lib

QUERY_ID="${CLICKHOUSE_DATABASE}_kill_while_opening"
CLIENT_OUTPUT="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_kill_while_opening.out"

function cleanup()
{
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT stateless_worker_pause_before_open_query" 2>/dev/null || true
    rm -f "$CLIENT_OUTPUT"
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT --query "CREATE TABLE t_kill_while_opening (k UInt64) ENGINE = MergeTree ORDER BY k"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_kill_while_opening SELECT number FROM numbers(1000)"

$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT stateless_worker_pause_before_open_query"
$CLICKHOUSE_CLIENT --query_id "$QUERY_ID" --query "SELECT sum(k) FROM t_kill_while_opening
    SETTINGS $DISTRIBUTED_PLAN_SETTINGS, distributed_plan_default_reader_bucket_count = 4" > "$CLIENT_OUTPUT" 2>&1 &
CLIENT_PID=$!

$CLICKHOUSE_CLIENT --query "SYSTEM WAIT FAILPOINT stateless_worker_pause_before_open_query PAUSE"
UNIQUE_ID=$(unique_id_of "$QUERY_ID")
$CLICKHOUSE_CLIENT --query "KILL QUERY WHERE query_id = '$QUERY_ID' ASYNC" > /dev/null

echo "-- The coordinator stops waiting for the opens while the workers still hold them."
STOPPED_WAITING=$(wait_for "SELECT count() > 0 FROM $TEXT_LOG AND query_id = '$QUERY_ID'
    AND message LIKE 'Stopped waiting for the query to open on its workers: %'" > /dev/null && echo 1 || echo 0)
echo "stopped_waiting_while_held: $STOPPED_WAITING"

$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT stateless_worker_pause_before_open_query"
wait $CLIENT_PID
echo "client_got_query_was_cancelled: $(grep -q 'QUERY_WAS_CANCELLED' "$CLIENT_OUTPUT" && echo 1 || echo 0)"

TASK_LINES="SELECT countIf(message LIKE 'Opened query % under token %') AS opened,
    countIf(message LIKE 'Cleaned up query % under token %') AS cleaned_up,
    countIf(message LIKE 'Starting a batch of %') AS batches
    FROM $TEXT_LOG AND position(message, '$UNIQUE_ID') > 0"
wait_for "SELECT opened > 0 AND cleaned_up = opened FROM ($TASK_LINES)" > /dev/null

echo "-- Released, the opens reach every worker of the query (opened = 2), each finds the query torn down and cleans its token"
echo "-- up (every_opened_cleaned_up), and no batch of tasks is sent (batches = 0)."
$CLICKHOUSE_CLIENT --query "
    SELECT opened, cleaned_up = opened AS every_opened_cleaned_up, batches FROM ($TASK_LINES)
    SETTINGS output_format_pretty_row_numbers = 0
    FORMAT PrettyCompactMonoBlock"
