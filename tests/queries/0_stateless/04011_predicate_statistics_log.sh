#!/usr/bin/env bash
# Tags: no-fasttest
# Random settings limits: index_granularity_bytes=(10485760, None)
# Q6 compares per-reader total_selectivity: smaller granules leave a short last granule that skews one reader.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE="test_pred_ext_${CLICKHOUSE_DATABASE}"
TABLE_MC="${TABLE}_mc"
TABLE_OFF="${TABLE}_disabled"

# optimize_skip_always_true_conditions = 0: a condition that is true for the whole part is not evaluated, so it is not logged.
ENABLE_STATS="SET predicate_statistics_sample_rate = 1, optimize_move_to_prewhere = 1, optimize_skip_always_true_conditions = 0"
ENABLE_STATS_MULTI_STEP="$ENABLE_STATS, enable_multiple_prewhere_read_steps = 1"

# Per-invocation token so that re-running against a fixed database (direct `bash`, or
# `clickhouse-test --database=...`) never matches `query_log` / `predicate_statistics_log`
# rows left by an earlier run.
RUN="${CLICKHOUSE_DATABASE}_$$_${RANDOM}"
Q1="q1_${RUN}"
Q2="q2_${RUN}"
Q3="q3_${RUN}"
Q4="q4_${RUN}"
Q5="q5_${RUN}"
Q6="q6_${RUN}"
Q7="q7_${RUN}"
Q8="q8_${RUN}"

# Start of this run: every log read below is bounded to `event_time` >= $START so an earlier
# run's rows are excluded even within the `event_date` >= yesterday() window.
START=$($CLICKHOUSE_CLIENT --query "SELECT now()")

# Under parallel replicas the reads run on remote sub-queries, so `system.predicate_statistics_log`
# rows are keyed by the sub-query `query_id` rather than the client one. Match them all through
# `initial_query_id`, scoped to this run.
qids() { echo "query_id IN (SELECT query_id FROM system.query_log WHERE initial_query_id = '$1' AND event_date >= yesterday() AND event_time >= '$START' AND type = 'QueryFinish')"; }

$CLICKHOUSE_CLIENT -m --query "
$ENABLE_STATS;
DROP TABLE IF EXISTS $TABLE;
CREATE TABLE $TABLE (
    id UInt64,
    status String,
    category String,
    score Float64,
    tag Nullable(String)
) ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 8192, min_bytes_for_wide_part = 0;

INSERT INTO $TABLE SELECT
    number,
    if(number % 10 = 0, 'active', 'inactive'),
    if(number % 3 = 0, 'cat_a', 'cat_b'),
    number * 0.1,
    if(number % 5 = 0, NULL, 'val')
FROM numbers(100000);
"

# Q1: simple equality → ~10% selectivity, non-empty predicate_expression
$CLICKHOUSE_CLIENT --query_id="$Q1" --query "$ENABLE_STATS; SELECT * FROM $TABLE WHERE status = 'active' FORMAT Null"

# Q2: 100% selectivity (all rows pass)
$CLICKHOUSE_CLIENT --query_id="$Q2" --query "$ENABLE_STATS; SELECT * FROM $TABLE WHERE id >= 0 FORMAT Null"

# Q3: 0% selectivity (no rows pass)
$CLICKHOUSE_CLIENT --query_id="$Q3" --query "$ENABLE_STATS; SELECT * FROM $TABLE WHERE status = 'nonexistent' FORMAT Null"

# Q4: multi-column predicate is still logged (expression captures it)
$CLICKHOUSE_CLIENT -m --query "
DROP TABLE IF EXISTS $TABLE_MC;
CREATE TABLE $TABLE_MC (id UInt64, score Float64) ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 8192, min_bytes_for_wide_part = 0;
INSERT INTO $TABLE_MC SELECT number, number * 0.5 FROM numbers(1000);
"
$CLICKHOUSE_CLIENT --query_id="$Q4" --query "$ENABLE_STATS; SELECT * FROM $TABLE_MC PREWHERE id > score FORMAT Null"

# Q5: sample_rate = 0 → nothing logged
$CLICKHOUSE_CLIENT -m --query "
DROP TABLE IF EXISTS $TABLE_OFF;
CREATE TABLE $TABLE_OFF (id UInt64, status String) ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 8192, min_bytes_for_wide_part = 0;
INSERT INTO $TABLE_OFF SELECT number, 'x' FROM numbers(1000);
"
$CLICKHOUSE_CLIENT --query_id="$Q5" --query "SET predicate_statistics_sample_rate = 0, optimize_move_to_prewhere = 1; SELECT * FROM $TABLE_OFF WHERE status = 'x' FORMAT Null"

# Q6: conjunction split across multiple prewhere steps — total_selectivity is consistent and low
$CLICKHOUSE_CLIENT --query_id="$Q6" --query "$ENABLE_STATS_MULTI_STEP; SELECT * FROM $TABLE WHERE status = 'active' AND category = 'cat_a' FORMAT Null"

# Q7: force real remote parallel-replica reads so the `initial_query_id` mapping is always exercised,
# independent of the randomized `parallel_replicas_local_plan`. Rows land under the remote sub-query ids.
ENABLE_STATS_PR="$ENABLE_STATS, enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost', parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 0, automatic_parallel_replicas_mode = 0, parallel_replicas_min_number_of_rows_per_replica = 0"
$CLICKHOUSE_CLIENT --query_id="$Q7" --query "$ENABLE_STATS_PR; SELECT * FROM $TABLE WHERE status = 'active' FORMAT Null"

# Q8: the first step keeps 90% of the rows, so its filter may be combined with the next one before it is applied.
$CLICKHOUSE_CLIENT --query_id="$Q8" --query "$ENABLE_STATS_MULTI_STEP, query_plan_merge_filters = 1; SELECT * FROM $TABLE PREWHERE status = 'inactive' AND category = 'cat_a' FORMAT Null"

$CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS predicate_statistics_log, query_log"

# Q1: equality ~10% selectivity, predicate_expression is not empty
echo '--- q1 equality selectivity ~10% ---'
$CLICKHOUSE_CLIENT -m --query "
SELECT
    min(length(predicate_expression)) > 0 AS has_expr,
    sum(input_rows) > 0 AS has_input,
    sum(passed_rows) > 0 AS has_passed,
    round(sum(passed_rows) / sum(input_rows), 1) AS sel
FROM system.predicate_statistics_log
WHERE table = '$TABLE' AND $(qids "$Q1") AND predicate_expression != '';
"

# Q2: 100% selectivity
echo '--- q2 100% selectivity ---'
$CLICKHOUSE_CLIENT --query "
SELECT round(max(filter_selectivity), 1) AS sel
FROM system.predicate_statistics_log
WHERE table = '$TABLE' AND $(qids "$Q2") AND predicate_expression != '';
"

# Q3: 0% selectivity
echo '--- q3 0% selectivity ---'
$CLICKHOUSE_CLIENT -m --query "
SELECT
    sum(input_rows) > 0 AS has_input,
    sum(passed_rows) = 0 AS zero_passed
FROM system.predicate_statistics_log
WHERE table = '$TABLE' AND $(qids "$Q3") AND predicate_expression != '';
"

# Q4: multi-column predicate logged with non-empty predicate_expression
echo '--- q4 multi-column logged ---'
$CLICKHOUSE_CLIENT --query "
SELECT count() > 0 AS logged
FROM system.predicate_statistics_log
WHERE table = '$TABLE_MC' AND $(qids "$Q4") AND predicate_expression != '';
"

# Q5: disabled — nothing logged
echo '--- q5 disabled ---'
$CLICKHOUSE_CLIENT --query "
SELECT count() = 0 AS nothing_logged
FROM system.predicate_statistics_log
WHERE table = '$TABLE_OFF' AND $(qids "$Q5");
"

# Q6: conjunction — total_selectivity consistent across step rows and low
echo '--- q6 conjunction total_selectivity ---'
$CLICKHOUSE_CLIENT -m --query "
SELECT
    round(min(total_selectivity), 2) = round(max(total_selectivity), 2) AS same_whole_sel,
    min(total_selectivity) < 0.1 AS selective
FROM system.predicate_statistics_log
WHERE table = '$TABLE' AND $(qids "$Q6") AND predicate_expression != '';
"

# Selectivity bounds
echo '--- selectivity bounds ---'
$CLICKHOUSE_CLIENT -m --query "
SELECT
    min(filter_selectivity) >= 0 AS min_ok,
    max(filter_selectivity) <= 1 AS max_ok,
    min(total_selectivity) >= 0 AS total_min_ok,
    max(total_selectivity) <= 1 AS total_max_ok
FROM system.predicate_statistics_log
WHERE table = '$TABLE' AND event_time >= '$START' AND predicate_expression != '';
"

# passed_rows <= input_rows invariant
echo '--- passed <= input ---'
$CLICKHOUSE_CLIENT --query "
SELECT count() = 0 AS ok
FROM system.predicate_statistics_log
WHERE table = '$TABLE' AND event_time >= '$START' AND passed_rows > input_rows;
"

# Q7: remote parallel-replica reads were actually used, and their predicate statistics are captured
# and reachable through `initial_query_id` (guards against silently dropping parallel-replica coverage).
echo '--- q7 parallel-replica reads logged ---'
# The `current_database` filter belongs on the initiator row (it holds the profile event); the remote
# sub-query rows run under `default`, so `qids` must NOT filter by it or the linkage would drop them.
$CLICKHOUSE_CLIENT -m --query "
SELECT
    (SELECT sum(ProfileEvents['ParallelReplicasUsedCount']) > 0
     FROM system.query_log
     WHERE initial_query_id = '$Q7' AND current_database = currentDatabase() AND event_date >= yesterday() AND event_time >= '$START' AND type = 'QueryFinish') AS used_parallel_replicas,
    sum(passed_rows) > 0 AS has_passed,
    round(sum(passed_rows) / sum(input_rows), 1) AS sel
FROM system.predicate_statistics_log
WHERE table = '$TABLE' AND $(qids "$Q7") AND predicate_expression != '';
"

# Q8: the PREWHERE is split into two steps, and the second counts the rows that passed both, whether or not the first filter was applied.
echo '--- q8 non-selective first step: rows passing every step ---'
$CLICKHOUSE_CLIENT -m --query "
SELECT
    sumIf(input_rows, predicate_expression LIKE '%cat_a%') = (SELECT count() FROM $TABLE) AS step_input_ok,
    sumIf(passed_rows, predicate_expression LIKE '%cat_a%') = (SELECT count() FROM $TABLE WHERE status = 'inactive' AND category = 'cat_a') AS step_passed_ok,
    sumIf(total_passed_rows, predicate_expression LIKE '%cat_a%') = (SELECT count() FROM $TABLE WHERE status = 'inactive' AND category = 'cat_a') AS total_ok,
    uniqExact(predicate_expression) = 2 AS two_steps
FROM system.predicate_statistics_log
WHERE table = '$TABLE' AND $(qids "$Q8") AND predicate_expression != '';
"

$CLICKHOUSE_CLIENT --query "DROP TABLE $TABLE"
$CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS $TABLE_OFF"
$CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS $TABLE_MC"
