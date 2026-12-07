#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel
# no-fasttest: the test enables a failpoint.
# no-parallel: the failpoint loses the reply to the next `open_query` of any distributed query on the server.
#
# A distributed query opens itself on each worker before its first batch there (`open_query`, which returns a new token on
# every call), and its teardown cleans it up on every worker it was opened on (`cleanup_query`). The table shows the requests
# of the coordinator next to the entries the workers made.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./distributed_plan.lib
. "$CUR_DIR"/distributed_plan.lib

function cleanup()
{
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT stateless_worker_open_query_reply_lost" 2>/dev/null || true
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT --query "CREATE TABLE t_query_tokens (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY v"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_query_tokens SELECT number % 1000, number FROM numbers(100000)"

AGGREGATION="SELECT count(), sum(c) FROM (SELECT k, count() AS c FROM t_query_tokens GROUP BY k)"
COMMON="distributed_plan_default_reader_bucket_count = 4, distributed_plan_force_shuffle_aggregation = 1"
CASES=()

# Runs the query `$2` locally and distributed with the settings `$3`, as the case `$1`.
function run_token_case()
{
    local name=$1 query=$2 settings=$3 id="${CASE_RUN}_${#CASES[@]}" expected actual
    expected=$($CLICKHOUSE_CLIENT --query "$query SETTINGS make_distributed_plan = 0, $settings")
    actual=$($CLICKHOUSE_CLIENT --query_id "$id" --query "$query SETTINGS $DISTRIBUTED_PLAN_SETTINGS, $settings")
    CASES+=("('$name', '$id', '$(unique_id_of "$id")', $([[ $actual == "$expected" ]] && echo 1 || echo 0))")
}

run_token_case "plain" "$AGGREGATION" "$COMMON"

$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT stateless_worker_open_query_reply_lost"
run_token_case "open_reply_lost" "$AGGREGATION" "$COMMON"

$CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log, text_log"
echo "-- Every worker the query was opened on is cleaned up (cleanups = opens) and no cancel is sent when every task finished."
echo "-- open_reply_lost: the first open's reply is lost after the worker made its entry, so the retry makes a second entry"
echo "-- (worker_entries = opens + 1) and the query runs under the second token. The results equal local. A cancel is shown"
echo "-- by 05500_distributed_plan_cancel_before_start."
$CLICKHOUSE_CLIENT --query "
    SELECT cases.name AS case,
        run.events['DistributedPlanQueryOpenRequests'] AS opens,
        run.events['DistributedPlanQueryCancelRequests'] > 0 AS cancelled,
        run.events['DistributedPlanQueryCleanupRequests'] AS cleanups,
        worker.entries AS worker_entries,
        worker.cleaned_up AS worker_cleaned_up,
        cases.result_same AS result_same
    FROM VALUES('name String, query_id String, unique_id String, result_same UInt8', $(IFS=,; echo "${CASES[*]}")) AS cases
    LEFT JOIN (SELECT query_id, ProfileEvents AS events FROM system.query_log
        WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 30 MINUTE AND type = 'QueryFinish'
            AND current_database = currentDatabase() AND startsWith(query_id, '$CASE_RUN')) AS run ON run.query_id = cases.query_id
    LEFT JOIN (SELECT extract(message, 'query (\\S+) under token') AS unique_id,
            countIf(message LIKE 'Opened query %') AS entries, countIf(message LIKE 'Cleaned up query %') AS cleaned_up
        FROM $TEXT_LOG AND (message LIKE 'Opened query % under token %' OR message LIKE 'Cleaned up query % under token %')
        GROUP BY unique_id) AS worker ON worker.unique_id = cases.unique_id
    ORDER BY case
    SETTINGS output_format_pretty_row_numbers = 0
    FORMAT PrettyCompactMonoBlock"
