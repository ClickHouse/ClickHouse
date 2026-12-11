#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel
# no-fasttest: the test enables failpoints.
# no-parallel: the failpoints lose the next status reply with an ended or a failing task on the server, fail every status poll,
# delay the release of failed tasks, and fail the next start of a task.
#
# The coordinator polls each worker with one `get_statuses` at a time, from `open_query` to `cleanup_query`. A poll acknowledges
# the ended tasks of the previous reply, and the worker erases them; the cleanup drops the ended tasks not acknowledged yet, so
# each task is erased once, by one of the two. A worker sends an ended task again until it is acknowledged, so a lost reply
# loses no final status. A failed poll is sent again, and polls failing for a whole lease fail the query. The tables show the
# coordinator's profile events next to what the coordinator and the workers logged.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./distributed_plan.lib
. "$CUR_DIR"/distributed_plan.lib

function cleanup()
{
    for failpoint in stateless_worker_status_reply_lost stateless_worker_status_poll_fails stateless_worker_failing_status_reply_lost \
        distributed_plan_delay_failed_task_release stateless_worker_task_schedule_fault
    do
        $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $failpoint" 2>/dev/null || true
    done
}
trap cleanup EXIT

# Small granules: a reader sees a cancellation between two of them, and its `sleepEachRow` runs over a whole granule.
$CLICKHOUSE_CLIENT --query "CREATE TABLE t_status_polls (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY v SETTINGS index_granularity = 1000"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_status_polls SELECT number % 1000, number FROM numbers(100000)"

AGGREGATION="SELECT count(), sum(c) FROM (SELECT k, count() AS c FROM t_status_polls GROUP BY k)"
COMMON="distributed_plan_default_reader_bucket_count = 8, distributed_plan_force_shuffle_aggregation = 1"

# Runs the query `$2` with the settings `$3` distributed, and `$4` (or the same query) locally, as the case `$1`.
function run_poll_case()
{
    local name=$1 query=$2 settings=$3 local_query=${4:-$2} id="${CASE_RUN}_${#CASES[@]}" expected actual
    expected=$($CLICKHOUSE_CLIENT --query "$local_query SETTINGS make_distributed_plan = 0")
    actual=$($CLICKHOUSE_CLIENT --query_id "$id" --query "$query SETTINGS $DISTRIBUTED_PLAN_SETTINGS, $settings" 2>&1)
    CASES+=("('$name', '$id', '$(unique_id_of "$id")', $([[ $actual == "$expected" ]] && echo 1 || echo 0))")
}

# Prints the cases of the test run, a row each.
function print_poll_cases()
{
    $CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log, text_log"
    $CLICKHOUSE_CLIENT --query "
        SELECT cases.name AS case,
            run.events['DistributedPlanRemoteTasks'] AS tasks,
            lines.ended AS ended,
            lines.acknowledged + lines.dropped_at_cleanup AS erased,
            if(case = 'waves', lines.acknowledged > 0, NULL) AS acknowledged_while_running,
            lines.retried AS retried,
            cases.result_same AS result_same
        FROM VALUES('name String, query_id String, unique_id String, result_same UInt8', $(IFS=,; echo "${CASES[*]}")) AS cases
        LEFT JOIN (SELECT query_id, ProfileEvents AS events FROM system.query_log
            WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 30 MINUTE AND type != 'QueryStart'
                AND current_database = currentDatabase() AND startsWith(query_id, '$CASE_RUN')) AS run ON run.query_id = cases.query_id
        LEFT JOIN (SELECT extract(message, '(?:uery |Task )([0-9a-f-]{36})') AS unique_id,
                countIf(message LIKE 'Task %::% ended: %') AS ended,
                sumIf(toUInt64OrZero(extract(message, '^Erased (\\\\d+) acknowledged tasks')), message LIKE 'Erased % acknowledged tasks of query %') AS acknowledged,
                sumIf(toUInt64OrZero(extract(message, ': (\\\\d+) ended tasks dropped')), message LIKE 'Cleaned up query %') AS dropped_at_cleanup,
                countIf(message LIKE 'Polling query % on %, retrying%') AS retried
            FROM $TEXT_LOG AND (message LIKE 'Task %::% ended: %' OR message LIKE 'Erased % acknowledged tasks of query %'
                OR message LIKE 'Cleaned up query %' OR message LIKE 'Polling query % on %, retrying%')
            GROUP BY unique_id) AS lines ON lines.unique_id = cases.unique_id
        ORDER BY case
        SETTINGS output_format_pretty_row_numbers = 0
        FORMAT PrettyCompactMonoBlock"
}

run_poll_case "plain" "$AGGREGATION" "$COMMON"

# The readers of the first half of the table are fast, and the slow readers of the other half run for seconds after them.
run_poll_case "waves" "SELECT count(), sum(v) FROM t_status_polls WHERE v < 50000 OR sleepEachRow(0.0001) = 0" \
    "$SLOW_READER_SETTINGS, distributed_plan_default_reader_bucket_count = 2, distributed_plan_force_exchange_kind = 'Persisted'" \
    "SELECT count(), sum(v) FROM t_status_polls"

$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT stateless_worker_status_reply_lost"
run_poll_case "reply_lost" "$AGGREGATION" "$COMMON"
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT stateless_worker_status_reply_lost"

echo "-- The coordinator applies the final status of every task once (ended = tasks), and every task is erased once on its worker,"
echo "-- by an acknowledgement or by the cleanup (erased = tasks). waves: the fast readers are acknowledged and erased while the"
echo "-- slow ones run (acknowledged_while_running = 1). reply_lost: the first reply with an ended task is lost, the poll is sent"
echo "-- again (retried = 1) and gets the ended task again. The results equal local."
print_poll_cases

# Every status poll fails while the slow readers run, with a lease of 3 s: the query fails long before its readers would end.
FAILING_ID="${CASE_RUN}_polls_fail"
$CLICKHOUSE_CLIENT --query_id "$FAILING_ID" --query "SELECT count() FROM t_status_polls WHERE sleepEachRow(0.001) = 0
    SETTINGS $DISTRIBUTED_PLAN_SETTINGS, $SLOW_READER_SETTINGS, distributed_plan_default_reader_bucket_count = 4,
        distributed_plan_worker_query_lease_ms = 3000" > /dev/null 2>&1 &
CLIENT_PID=$!
wait_for_running_tasks "$FAILING_ID" > /dev/null
$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT stateless_worker_status_poll_fails"
wait $CLIENT_PID
QUERY_FAILED=$?
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT stateless_worker_status_poll_fails"
FAILING_UNIQUE_ID=$(unique_id_of "$FAILING_ID")

echo "-- polls_fail: no poll renews the query, so every worker it was opened on expires it and cancels its tasks"
echo "-- (expired_on_every_worker = 1). The polls are retried (retried > 0) until one worker has not answered for its lease"
echo "-- (gave_up = 1). The query fails (failed = 1) about 3 s after the polls started to fail, long before its readers of 25 s"
echo "-- would end (failed_before_readers_end = 1)."
$CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log, text_log"
$CLICKHOUSE_CLIENT --query "
    SELECT
        (SELECT countIf(message LIKE 'Query $FAILING_UNIQUE_ID under token % expired%') FROM $TEXT_LOG)
            = (SELECT any(ProfileEvents['DistributedPlanQueryOpenRequests']) FROM system.query_log
                WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 30 MINUTE AND type != 'QueryStart'
                    AND query_id = '$FAILING_ID') AS expired_on_every_worker,
        (SELECT countIf(message LIKE 'Polling query $FAILING_UNIQUE_ID on %, retrying%') > 0 FROM $TEXT_LOG) AS retried,
        (SELECT countIf(message LIKE 'The stateless worker % has not answered the status polls of query $FAILING_UNIQUE_ID for % ms') > 0
            FROM $TEXT_LOG) AS gave_up,
        $([[ $QUERY_FAILED != 0 ]] && echo 1 || echo 0) AS failed,
        (SELECT max(query_duration_ms) < 20000 FROM system.query_log
            WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 30 MINUTE AND type != 'QueryStart'
                AND query_id = '$FAILING_ID') AS failed_before_readers_end
    SETTINGS output_format_pretty_row_numbers = 0
    FORMAT PrettyCompactMonoBlock"

# A reader fails and frees its resources for 5 s, longer than the teardown waits for it, and the first reply with its failure is
# lost: the next replies carry the failure again, so the client gets the root cause, not the error of a task that only saw its
# exchange connection close. No logs are forwarded, so new log lines of the reader do not bring its failure back on their own.
FAILING_REPLY_ID="${CASE_RUN}_failing_reply_lost"
$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT distributed_plan_delay_failed_task_release"
$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT stateless_worker_failing_status_reply_lost"
ERROR=$($CLICKHOUSE_CLIENT --query_id "$FAILING_REPLY_ID" --query "SELECT v, count() FROM t_status_polls
    WHERE NOT throwIf(v = 777, 'reading task fails') GROUP BY v FORMAT Null
    SETTINGS $DISTRIBUTED_PLAN_SETTINGS, distributed_plan_force_exchange_kind = 'Streaming', distributed_plan_default_reader_bucket_count = 3,
        distributed_plan_default_shuffle_join_bucket_count = 3, distributed_plan_max_rows_to_broadcast = 0, send_logs_level = 'none'" 2>&1 \
    | grep -E '^Code: [0-9]+' | tail -1 | grep -o -E '\([A-Z_]+\)$' | tr -d '()')
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT stateless_worker_failing_status_reply_lost"
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT distributed_plan_delay_failed_task_release"
FAILING_REPLY_UNIQUE_ID=$(unique_id_of "$FAILING_REPLY_ID")

echo "-- failing_reply_lost: the reply with the reader's failure is lost (reply_lost = 1) and the poll is sent again (retried = 1);"
echo "-- the failure comes again while the reader still frees its resources, so the client gets the reader's error."
$CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS text_log"
$CLICKHOUSE_CLIENT --query "
    SELECT '$ERROR' AS error,
        countIf(message LIKE '%Injected loss of a status reply with a failing task of query $FAILING_REPLY_UNIQUE_ID%') > 0 AS reply_lost,
        countIf(message LIKE 'Polling query $FAILING_REPLY_UNIQUE_ID on %, retrying%') > 0 AS retried
    FROM $TEXT_LOG
    SETTINGS output_format_pretty_row_numbers = 0
    FORMAT PrettyCompactMonoBlock"

# The first task a worker schedules cannot start: it stays registered and ends as failed, so its batch is accepted and the
# status poll reports the task with the cause.
SCHEDULE_FAULT_ID="${CASE_RUN}_schedule_fault"
$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT stateless_worker_task_schedule_fault"
ERROR=$($CLICKHOUSE_CLIENT --query_id "$SCHEDULE_FAULT_ID" --query "$AGGREGATION SETTINGS $DISTRIBUTED_PLAN_SETTINGS, $COMMON,
    distributed_plan_force_exchange_kind = 'Streaming'" 2>&1 | grep -E '^Code: [0-9]+' | tail -1 | grep -o -E '\([A-Z_]+\)$' | tr -d '()')
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT stateless_worker_task_schedule_fault"

echo "-- schedule_fault: a task that cannot start fails the query with its own error, which its status carries, not with the"
echo "-- error of a refused request, and its worker accepted the whole batch (all_batches_accepted = 1)."
$CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log, text_log"
$CLICKHOUSE_CLIENT --query "
    SELECT '$ERROR' AS error,
        (SELECT ProfileEvents['DistributedPlanRemoteTasksSent'] = ProfileEvents['DistributedPlanRemoteTasks'] FROM system.query_log
            WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 30 MINUTE AND type != 'QueryStart'
                AND query_id = '$SCHEDULE_FAULT_ID') AS all_batches_accepted
    SETTINGS output_format_pretty_row_numbers = 0
    FORMAT PrettyCompactMonoBlock"

# The teardown cancels the query and polls it for the final statuses, and those polls renew its lease of 1 s: a reader that fails
# and frees its resources for 5 s is waited for until the teardown gives up after 3 s, long after the lease would have ended.
SHORT_LEASE_ID="${CASE_RUN}_short_lease"
$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT distributed_plan_delay_failed_task_release"
$CLICKHOUSE_CLIENT --query_id "$SHORT_LEASE_ID" --query "SELECT v, count() FROM t_status_polls
    WHERE NOT throwIf(v = 777, 'reading task fails') GROUP BY v FORMAT Null
    SETTINGS $DISTRIBUTED_PLAN_SETTINGS, distributed_plan_force_exchange_kind = 'Streaming', distributed_plan_default_reader_bucket_count = 3,
        distributed_plan_default_shuffle_join_bucket_count = 3, distributed_plan_max_rows_to_broadcast = 0, send_logs_level = 'none',
        distributed_plan_worker_query_lease_ms = 1000" > /dev/null 2>&1
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT distributed_plan_delay_failed_task_release"
SHORT_LEASE_UNIQUE_ID=$(unique_id_of "$SHORT_LEASE_ID")

echo "-- short_lease: the teardown's polls keep the cancelled query alive on the worker, so the teardown waits for the held reader"
echo "-- until it gives up (waited_for_reader = 1)."
$CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS text_log"
$CLICKHOUSE_CLIENT --query "
    SELECT countIf(message LIKE 'Task $SHORT_LEASE_UNIQUE_ID::% did not reach a terminal state after cancellation%') > 0 AS waited_for_reader
    FROM $TEXT_LOG
    SETTINGS output_format_pretty_row_numbers = 0
    FORMAT PrettyCompactMonoBlock"
