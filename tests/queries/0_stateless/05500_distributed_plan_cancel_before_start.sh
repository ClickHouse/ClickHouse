#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-random-detach
# no-fasttest: the test enables a failpoint.
# no-parallel: the failpoint holds the task starts of every distributed query on the server.
# no-random-detach: the query to cancel runs in a background client and can fail at once while another query reattaches its
# table, so the `KILL QUERY` finds nothing to kill.
#
# The coordinator sends the `start_tasks` batches of several workers at once from its sender threads, so the teardown can
# overtake a batch that is on the wire. A batch starts only under the token the query was opened under on that worker, so a
# batch that arrives after the teardown closed and dropped the token is refused, however late it is.
# The failpoint holds the worker's start handlers after the body is read, the query is killed meanwhile, and the batches are
# released only after the coordinator has cancelled and cleaned up the query on every worker it was opened on.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./distributed_plan.lib
. "$CUR_DIR"/distributed_plan.lib

QUERY_ID="${CLICKHOUSE_DATABASE}_cancel_before_start"

function cleanup()
{
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT stateless_worker_pause_before_start_task" 2>/dev/null || true
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT --query "CREATE TABLE t_cancel_before_start (k UInt64) ENGINE = MergeTree ORDER BY k"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_cancel_before_start SELECT number FROM numbers(1000)"

$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT stateless_worker_pause_before_start_task"
$CLICKHOUSE_CLIENT --query_id "$QUERY_ID" --query "SELECT sum(k) FROM t_cancel_before_start
    SETTINGS $DISTRIBUTED_PLAN_SETTINGS, distributed_plan_default_reader_bucket_count = 4" \
    > /dev/null 2>&1 &
CLIENT_PID=$!

$CLICKHOUSE_CLIENT --query "SYSTEM WAIT FAILPOINT stateless_worker_pause_before_start_task PAUSE"
$CLICKHOUSE_CLIENT --query "KILL QUERY WHERE query_id = '$QUERY_ID' ASYNC" > /dev/null

UNIQUE_ID=$(unique_id_of "$QUERY_ID")
TASK_LINES="SELECT countIf(message LIKE 'Opened query % under token %') AS opened,
    countIf(message LIKE 'Cancelled the % tasks of query % under token %') AS cancelled,
    countIf(message LIKE 'Cleaned up query % under token %') AS cleaned_up,
    sumIf(toUInt64OrZero(extract(message, 'batch of (\\d+) tasks')), message LIKE 'Starting a batch of %') AS arrived,
    sumIf(toUInt64OrZero(extract(message, 'Refusing (\\d+) of')), message LIKE 'Refusing % tasks of % the query is not open%') AS refused
    FROM $TEXT_LOG AND position(message, '$UNIQUE_ID') > 0"

# The teardown has cancelled the query and dropped its token on every worker it was opened on; up to two batches are held.
wait_for "SELECT opened > 0 AND cancelled > 0 AND cleaned_up = opened FROM ($TASK_LINES)"

# The held batches reach `startTasks` now, after the cleanup; the senders skip the other batches as the query is cancelled.
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT stateless_worker_pause_before_start_task"
wait $CLIENT_PID
wait_for "SELECT arrived > 0 AND refused = arrived FROM ($TASK_LINES)"

# Tasks run in the worker's default database, so they are found through the initial query.
$CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log"
RECENT="event_date >= yesterday() AND event_time >= now() - INTERVAL 300 SECOND"
echo "-- The query is killed while the worker holds its first batches: the coordinator cancels the query on its workers and"
echo "-- cleans it up on every worker it was opened on, then the held batches arrive (one or two of them, so only that some"
echo "-- arrived is shown), every one of their tasks is refused, and none runs. initial_query_logged shows that the lookup of"
echo "-- the tasks finds the query."
$CLICKHOUSE_CLIENT --query "
    SELECT opened > 0 AS query_opened, cancelled > 0 AS query_cancelled, cleaned_up = opened AS every_opened_cleaned_up,
        arrived > 0 AS batches_arrived, refused = arrived AS all_arrived_refused,
        (SELECT count() > 0 FROM system.query_log
            WHERE $RECENT AND current_database = currentDatabase() AND query_id = '$QUERY_ID') AS initial_query_logged,
        (SELECT count() FROM system.query_log WHERE $RECENT AND query_id != '$QUERY_ID' AND initial_query_id = '$QUERY_ID') AS ran
    FROM ($TASK_LINES)
    SETTINGS output_format_pretty_row_numbers = 0
    FORMAT PrettyCompactMonoBlock"
