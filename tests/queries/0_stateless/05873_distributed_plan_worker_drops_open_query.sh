#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel
# no-fasttest: the test enables failpoints.
# no-parallel: the failpoints and the metric `StatelessWorkerOpenQueries` are server-wide.
#
# A worker drops an open query, and so its `max_queries` slot, once the query's tasks are gone, however they end.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./distributed_plan.lib
. "$CUR_DIR"/distributed_plan.lib

function cleanup()
{
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT stateless_worker_fail_after_registering_task" 2>/dev/null || true
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT distributed_plan_delay_failed_task_release" 2>/dev/null || true
}
trap cleanup EXIT

# The tasks of the query `$1` that still run, once none has run for a while or after the wait's limit.
function tasks_left()
{
    wait_for "SELECT count() = 0 FROM system.processes WHERE initial_query_id = '$1' AND query_id != '$1'" > /dev/null
    $CLICKHOUSE_CLIENT --query "SELECT count() FROM system.processes WHERE initial_query_id = '$1' AND query_id != '$1'"
}

$CLICKHOUSE_CLIENT --query "CREATE TABLE t_drops_open_query (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY v
    SETTINGS index_granularity = 1000"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_drops_open_query SELECT number % 100, number FROM numbers(100000)"

# A worker fails right after registering a task of a batch: it does not keep that task, so the teardown does not wait for it.
QUERY_ID="${CLICKHOUSE_DATABASE}_registration_error"
OPEN_BEFORE=$(open_queries)
$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT stateless_worker_fail_after_registering_task"
ERROR=$($CLICKHOUSE_CLIENT --query_id "$QUERY_ID" --query "SELECT count(), sum(c) FROM (SELECT k, count() AS c FROM t_drops_open_query GROUP BY k)
    SETTINGS $DISTRIBUTED_PLAN_SETTINGS, distributed_plan_force_exchange_kind = 'Streaming', distributed_plan_force_shuffle_aggregation = 1,
    distributed_plan_default_reader_bucket_count = 2, distributed_plan_default_shuffle_join_bucket_count = 2, max_execution_time = 60" 2>&1 \
    | grep -o -m1 "FAULT_INJECTED")
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT stateless_worker_fail_after_registering_task"
UNIQUE_ID=$(unique_id_of "$QUERY_ID")
# The query is dropped after the teardown's cleanup, which comes after its warning about a task that does not end.
LEFT=$(open_queries_left "$OPEN_BEFORE")
TASKS_LEFT=$(tasks_left "$QUERY_ID")
$CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS text_log"
# Whether a task is still running at the cleanup is not checked: both worker addresses of the test cluster are this server, and
# the tasks the other address started can still be stopping at its cleanup.
CASES=("('registration_error', '$ERROR', $($CLICKHOUSE_CLIENT --query "
    SELECT countIf(query_id = '$QUERY_ID' AND message LIKE '%did not reach a terminal state after cancellation%') > 0
    FROM $TEXT_LOG"), NULL, $TASKS_LEFT, $LEFT)")

# A failing reader frees its resources for 5 s, longer than the coordinator waits for it after the cancel: the coordinator cleans
# the query up anyway, and the worker keeps the task until it ends.
QUERY_ID="${CLICKHOUSE_DATABASE}_running_at_cleanup"
OPEN_BEFORE=$(open_queries)
$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT distributed_plan_delay_failed_task_release"
ERROR=$($CLICKHOUSE_CLIENT --query_id "$QUERY_ID" --query "SELECT v, count() FROM t_drops_open_query WHERE NOT throwIf(v = 777, 'reading task fails')
    GROUP BY v FORMAT Null SETTINGS $DISTRIBUTED_PLAN_SETTINGS, distributed_plan_force_exchange_kind = 'Streaming',
    distributed_plan_default_shuffle_join_bucket_count = 3, distributed_plan_default_reader_bucket_count = 3,
    distributed_plan_max_rows_to_broadcast = 0" 2>&1 | grep -o -m1 "FUNCTION_THROW_IF_VALUE_IS_NON_ZERO")
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT distributed_plan_delay_failed_task_release"
UNIQUE_ID=$(unique_id_of "$QUERY_ID")
wait_for "SELECT count() > 0 FROM $TEXT_LOG AND position(message, '$UNIQUE_ID') > 0 AND message LIKE 'Cleaned up query %'
    AND message NOT LIKE '%, 0 tasks still running'"
LEFT=$(open_queries_left "$OPEN_BEFORE")
TASKS_LEFT=$(tasks_left "$QUERY_ID")
$CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS text_log"
CASES+=("('running_at_cleanup', '$ERROR', $($CLICKHOUSE_CLIENT --query "
    SELECT countIf(query_id = '$QUERY_ID' AND message LIKE '%did not reach a terminal state after cancellation%') > 0,
        countIf(position(message, '$UNIQUE_ID') > 0 AND message LIKE 'Cleaned up query %' AND message NOT LIKE '%, 0 tasks still running') > 0
    FROM $TEXT_LOG" | tr '\t' ','), $TASKS_LEFT, $LEFT)")

echo "-- registration_error: the worker fails right after registering a task of a batch: the query fails with the injected error,"
echo "-- the worker drops the task at once, so the teardown does not wait for it, and no task or open query is left."
echo "-- running_at_cleanup: a failing reader frees its resources for 5 s, longer than the teardown waits for it: the teardown"
echo "-- cleans the query up anyway, the worker keeps the running task until it ends, and then drops the query."
echo "-- worker_kept_running_task is not checked for registration_error: both worker addresses are this server."
$CLICKHOUSE_CLIENT --query "
    SELECT * FROM VALUES('case String, error String, teardown_waited UInt8, worker_kept_running_task Nullable(UInt8), tasks_left UInt64,
        open_queries_left UInt64',
        $(IFS=,; echo "${CASES[*]}"))
    SETTINGS output_format_pretty_row_numbers = 0
    FORMAT PrettyCompactMonoBlock"
