#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-random-detach
# no-fasttest: the test enables failpoints.
# no-parallel: the failpoints lose the reply to the next `open_query` and the `cancel_query` requests of the next teardown on the
# server.
# no-random-detach: the queries that run beside a background query reattach its table, so the background query can fail.
#
# A distributed query opens itself on each worker before its first batch there (`open_query` with the lease of
# `distributed_plan_worker_query_lease_ms`, which returns a new token on every call), keeps it open by its status poll there, sent from the open to the cleanup also while the worker
# runs no task, and its teardown cleans it up on every worker it was opened on (`cleanup_query`), which also cancels the tasks
# still running there.
# A query not renewed within its lease is cancelled and dropped by the worker, which looks for expired queries at the earliest
# lease deadline, so the cases that expire one run with a lease of 3 s. The tables show the requests of the coordinator next
# to what the workers logged.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./distributed_plan.lib
. "$CUR_DIR"/distributed_plan.lib

function cleanup()
{
    for failpoint in stateless_worker_open_query_reply_lost distributed_plan_cancel_query_lost
    do
        $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $failpoint" 2>/dev/null || true
    done
}
trap cleanup EXIT

# Small granules: a reader sees a cancellation between two of them, and its `sleepEachRow` runs over a whole granule.
$CLICKHOUSE_CLIENT --query "CREATE TABLE t_query_tokens (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY v SETTINGS index_granularity = 1000"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_query_tokens SELECT number % 1000, number FROM numbers(100000)"

AGGREGATION="SELECT count(), sum(c) FROM (SELECT k, count() AS c FROM t_query_tokens GROUP BY k)"
COMMON="distributed_plan_default_reader_bucket_count = 4, distributed_plan_force_shuffle_aggregation = 1"

# Prints the cases whose names are `$@`, a row each.
function print_token_cases()
{
    local names
    names=$(printf "'%s'," "$@")
    $CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log, text_log"
    $CLICKHOUSE_CLIENT --query "
        SELECT cases.name AS case,
            run.events['DistributedPlanQueryOpenRequests'] AS opens,
            run.events['DistributedPlanQueryCleanupRequests'] AS cleanups,
            worker.entries AS worker_entries,
            worker.expired AS worker_expired,
            worker.cleaned_up + worker.dropped AS worker_gone,
            cases.result_same AS result_same
        FROM VALUES('name String, query_id String, unique_id String, result_same UInt8', $(IFS=,; echo "${CASES[*]}")) AS cases
        LEFT JOIN (SELECT query_id, ProfileEvents AS events FROM system.query_log
            WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND type != 'QueryStart'
                AND current_database = currentDatabase() AND startsWith(query_id, '$CASE_RUN')) AS run ON run.query_id = cases.query_id
        LEFT JOIN (SELECT extract(message, 'uery (\\\\S+) under token') AS unique_id,
                countIf(message LIKE 'Opened query %') AS entries,
                countIf(message LIKE 'Cleaned up query %, 0 tasks still running') AS cleaned_up,
                countIf(message LIKE 'Query % under token % expired%') AS expired, countIf(message LIKE 'Dropped query %') AS dropped
            FROM $TEXT_LOG AND message LIKE '%uery % under token %'
            GROUP BY unique_id) AS worker ON worker.unique_id = cases.unique_id
        WHERE cases.name IN (${names%,})
        ORDER BY case
        SETTINGS output_format_pretty_row_numbers = 0
        FORMAT PrettyCompactMonoBlock"
}

run_case_with_unique_id "plain" "$AGGREGATION" "$COMMON"

# A lease of 3 s, so the entry the lost reply left behind expires soon.
$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT stateless_worker_open_query_reply_lost"
run_case_with_unique_id "open_reply_lost" "$AGGREGATION" "$COMMON, distributed_plan_worker_query_lease_ms = 3000"
UNUSED_ID=$(unique_id_of "${CASE_RUN}_1")
wait_for "SELECT count() > 0 FROM $TEXT_LOG AND message LIKE 'Dropped query $UNUSED_ID under token %'" > /dev/null

echo "-- Every worker the query was opened on gets cleanup_query (cleanups = opens), and every entry a worker made is gone in the"
echo "-- end, at its cleanup or after its expiry (worker_gone = worker_entries). open_reply_lost: the first open's reply is"
echo "-- lost after the worker made its entry, so the retry makes a second entry (worker_entries = opens + 1) and the query runs"
echo "-- under the second token; the unused entry expires (worker_expired = 1). The results equal local."
print_token_cases plain open_reply_lost

# A lease of 3 s. The readers of the first half of the table are fast, so a worker is idle for seconds while the coordinator
# waits for the other half to be written to the persisted exchange; the status poll keeps the query open there.
run_case_with_unique_id "renewed_while_waiting" "SELECT count(), sum(v) FROM t_query_tokens WHERE v < 50000 OR sleepEachRow(0.0001) = 0" \
    "$SLOW_READER_SETTINGS, distributed_plan_default_reader_bucket_count = 2, distributed_plan_force_exchange_kind = 'Persisted',
        distributed_plan_worker_query_lease_ms = 3000" \
    "SELECT count(), sum(v) FROM t_query_tokens"

echo "-- renewed_while_waiting: the query runs longer than its lease of 3 s (longer_than_lease = 1) and nothing expires."
print_token_cases renewed_while_waiting
$CLICKHOUSE_CLIENT --query "SELECT query_duration_ms > 3000 AS longer_than_lease FROM system.query_log
    WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND type = 'QueryFinish'
        AND current_database = currentDatabase() AND query_id = '${CASE_RUN}_2'
    SETTINGS output_format_pretty_row_numbers = 0 FORMAT PrettyCompactMonoBlock"

# The teardown's `cancel_query` requests are lost, so the slow readers still run when `cleanup_query` arrives.
LOST_ID="${CASE_RUN}_cancel_lost"
$CLICKHOUSE_CLIENT --query_id "$LOST_ID" --query "SELECT count() FROM t_query_tokens WHERE sleepEachRow(0.001) = 0
    SETTINGS $DISTRIBUTED_PLAN_SETTINGS, $SLOW_READER_SETTINGS, distributed_plan_default_reader_bucket_count = 4" > /dev/null 2>&1 &
CLIENT_PID=$!
wait_for_running_tasks "$LOST_ID" > /dev/null
$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT distributed_plan_cancel_query_lost"
$CLICKHOUSE_CLIENT --query "KILL QUERY WHERE query_id = '$LOST_ID' ASYNC" > /dev/null
wait $CLIENT_PID
LOST_LINES="SELECT countIf(message LIKE 'Opened query %') AS opened,
        countIf(message LIKE 'Cancelled the % tasks of query %') AS cancelled,
        countIf(message LIKE 'Cleaned up query %' AND message NOT LIKE '%, 0 tasks still running') AS cleaned_up_while_running,
        countIf(message LIKE 'Dropped query %') AS ended_after_cleanup
    FROM $TEXT_LOG AND message LIKE '%uery $(unique_id_of "$LOST_ID") under token %'"
wait_for "SELECT opened > 0 AND ended_after_cleanup = opened FROM ($LOST_LINES)" > /dev/null
$CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log"

echo "-- cancel_query_lost: no worker gets cancel_query (cancelled = 0), so the readers still run at the cleanup on every worker"
echo "-- (cleaned_up_while_running = opened); the cleanup cancels them, so they stop long before their 25 s (readers_cut_short = 1),"
echo "-- and each worker drops the query once they have ended (ended_after_cleanup = opened)."
$CLICKHOUSE_CLIENT --query "SELECT *, (SELECT count() > 0 AND max(query_duration_ms) < 20000 FROM system.query_log
        WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND type != 'QueryStart'
            AND initial_query_id = '$LOST_ID' AND query_id != initial_query_id AND query LIKE 'stage_0_%') AS readers_cut_short
    FROM ($LOST_LINES) SETTINGS output_format_pretty_row_numbers = 0 FORMAT PrettyCompactMonoBlock"
