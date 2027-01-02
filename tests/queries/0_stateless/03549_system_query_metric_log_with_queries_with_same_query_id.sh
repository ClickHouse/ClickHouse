#!/usr/bin/env bash
# Tags: no-msan, no-distributed-plan
# Tag no-distributed-plan: the tasks of the cancelled queries keep sleeping for 2 minutes and fail the hung check, https://github.com/ClickHouse/ClickHouse/issues/141488

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh


# Disable force_primary_key_reverse_order: tests query_metric_log, creates MergeTree tables internally
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --force_primary_key_reverse_order=0"

readonly query_prefix=$CLICKHOUSE_DATABASE
readonly same_query_not_finish="${query_prefix}_not_two_finish"
readonly same_query_finish="${query_prefix}_two_finish"

# We launch two queries so that the second is not run because the first one is still running.
$CLICKHOUSE_CLIENT --query-id="$same_query_not_finish" -q "SELECT sleep(120) SETTINGS function_sleep_max_microseconds_per_block=1000000000, query_metric_log_interval=100, replace_running_query=0 FORMAT Null; -- { serverError QUERY_WAS_CANCELLED}" &

# In this case, we let the first one running a little bit and run the second one so that it cancels the first one.
$CLICKHOUSE_CLIENT --query-id="$same_query_finish" -q "SELECT sleep(120) SETTINGS function_sleep_max_microseconds_per_block=1000000000, query_metric_log_interval=0, replace_running_query=0 FORMAT Null; -- { serverError QUERY_WAS_CANCELLED}" &

# Ensure both queries have started
while clickhouse_test_time_left; do
    $CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS system.query_log;"
    count=$($CLICKHOUSE_CLIENT -q """
        SELECT
            count()
        FROM
            system.query_log
        WHERE
            event_date >= yesterday()
            AND current_database = currentDatabase()
            AND (query_id = '$same_query_not_finish' OR query_id = '$same_query_finish')
            AND query ILIKE 'SELECT %'
            AND type = 'QueryStart';
    """)

    if [[ $count -ge 2 ]]; then
        break
    fi
    sleep 0.5
done

# Use a larger `replace_running_query_max_wait_ms` than the 5000ms default because on slow
# builds (e.g. `amd_llvm_coverage`) the chain
#     is_killed=true → sleep() notices cancellation → QUERY_WAS_CANCELLED unwinds →
#     ProcessListEntry destructor removes query from map → notify_all
# can take longer than 5s, causing a spurious `QUERY_WITH_SAME_ID_IS_ALREADY_RUNNING`
# "already running and can't be stopped" failure. 30s is well beyond worst-case coverage
# timing but still bounded.
$CLICKHOUSE_CLIENT --query-id="$same_query_finish" -q "SELECT sleep(2) SETTINGS query_metric_log_interval=100, replace_running_query=1, replace_running_query_max_wait_ms=30000 FORMAT Null;" &
$CLICKHOUSE_CLIENT --query-id="$same_query_not_finish" -q "SELECT 'a' SETTINGS query_metric_log_interval=0, replace_running_query=0 FORMAT Null;" 2> /dev/null

# Kill the initial query because the second one didn't replace it
$CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id = '$same_query_not_finish' SYNC FORMAT Null" &

wait

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log, query_metric_log"

# We check that the first query collected enough metrics
$CLICKHOUSE_CLIENT -q """
    SELECT '-- Ensure the second query with same query_id did not finish the first one';
    SELECT
        countIf(type = 'QueryStart'), countIf(type = 'QueryFinish'), countIf(type = 'ExceptionBeforeStart'), countIf(type = 'ExceptionWhileProcessing')
    FROM
        system.query_log
    WHERE
        event_date >= yesterday()
        AND query_id = '$same_query_not_finish'
        AND query LIKE 'SELECT%'
        AND current_database = currentDatabase();
    SELECT if(count() > 1, 'ok', 'error') FROM system.query_metric_log WHERE event_date >= yesterday() AND event_time >= now() - 600 AND query_id = '$same_query_not_finish';
"""

# We check that there's enough metrics collected by the second query. Note we cannot really
# distinguish from which of the two queries it comes from, though. We rely on the
# query_metric_log_interval=0 to ensure that one doesn't collect anything.
$CLICKHOUSE_CLIENT -q """
    SELECT '-- Ensure the second query cancels the previous one and runs to completion';
    SELECT
        countIf(type = 'QueryStart'), countIf(type = 'QueryFinish'), countIf(type = 'ExceptionBeforeStart'), countIf(type = 'ExceptionWhileProcessing')
    FROM
        system.query_log
    WHERE
        event_date >= yesterday()
        AND query_id = '$same_query_finish'
        AND query LIKE 'SELECT%'
        AND current_database = currentDatabase();
    SELECT if(count() >= 1, 'ok', 'error') FROM system.query_metric_log WHERE event_date >= yesterday() AND event_time >= now() - 600 AND query_id = '$same_query_finish';
"""
