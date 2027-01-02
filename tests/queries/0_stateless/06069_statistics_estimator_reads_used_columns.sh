#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Order the PREWHERE conditions by statistics, regardless of the size of the read. The probe plan of automatic parallel
# replicas estimates the conditions again with the estimator of the single-node read, which the counts below do not expect.
CLICKHOUSE_CLIENT="$CLICKHOUSE_CLIENT --use_statistics 1 --min_marks_per_part_to_load_statistics 0 --optimize_move_to_prewhere 1 --allow_reorder_prewhere_conditions 1 --automatic_parallel_replicas_mode 0"

# The estimator that orders the PREWHERE conditions merges the statistics of the columns its estimates of the
# conditions read, not of every column the query reads. Every column has statistics, so the merges per loaded part
# are the number of these columns.

RUN="${CLICKHOUSE_DATABASE}_$$_${RANDOM}"

$CLICKHOUSE_CLIENT -m --query "
DROP TABLE IF EXISTS t;
CREATE TABLE t (a UInt32, b Nullable(UInt32), c UInt32, d String, n Nullable(UInt32))
ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = 'basic, uniq_v2';
SYSTEM STOP MERGES t;
"

for i in 0 1 2 3; do
    $CLICKHOUSE_CLIENT --materialize_statistics_on_insert 1 --max_insert_threads 1 --query "
    INSERT INTO t SELECT number % 100, if(number % 3 = 0, NULL, number), number, if(number % 10 = 0, '', toString(number % 50)),
        if(number % 4 = 0, NULL, number % 7)
    FROM numbers($((i * 1000)), 1000)"
done

# Runs the query and prints the estimated row counts of its condition groups.
function run()
{
    local name=$1
    local query=$2
    echo "--- $name"
    $CLICKHOUSE_CLIENT --log_comment="${name}_${RUN}" --send_logs_level=debug --query "$query FORMAT Null" 2>&1 \
        | grep -o 'Condition group (Condition(exp:.* has estimated row count [0-9]*' \
        | sed -E 's/ viable: .* has estimated row count / -> /; s/__set_[A-Za-z0-9_]*/__set/' | sort -u
}

run q1_equals "SELECT * FROM t WHERE a = 1 AND coalesce(b, c) > 0"
run q2_in_from_size "SELECT * FROM t WHERE a IN (1, 2, 3) AND d != 'x' SETTINGS statistics_max_set_size_for_exact_selectivity_estimation = 2"
run q3_is_null "SELECT * FROM t WHERE isNull(n) AND a > 0 SETTINGS optimize_functions_to_subcolumns = 0"
run q4_null_map "SELECT * FROM t WHERE n.null AND a > 0"
# No condition compares a column, or an expression of one column, with a constant, so the statistics of the read
# columns are merged: the default estimates of the estimator order the conditions.
run q5_nothing_to_read "SELECT * FROM t WHERE concat(d, toString(c)) = 'x' AND toString(c) LIKE '%5%'"
run q6_in_exact "SELECT * FROM t WHERE a IN (1, 2, 3) AND d != 'x'"
run q7_no_reorder "SELECT * FROM t WHERE a = 1 AND coalesce(b, c) > 0 SETTINGS allow_reorder_prewhere_conditions = 0"
# The bounds of a column can decide a comparison of an expression of it with a constant, so its statistics are merged.
run q12_function_of_column "SELECT * FROM t WHERE toFloat64(a) = 1 AND d != 'x'"
# The default estimate of a `LIKE` reads only the NULL share of the column, so the statistics of `d` are not merged.
run q14_like_not_nullable "SELECT * FROM t WHERE a = 1 AND d LIKE '%5%'"
# The set of a subquery is not built when the conditions are ordered, so the estimate of the `IN` reads no statistics.
$CLICKHOUSE_CLIENT --log_comment="q8_in_subquery_${RUN}" --query "SELECT * FROM t WHERE a IN (SELECT number FROM numbers(3)) AND d != 'x' FORMAT Null"

$CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log"

echo "--- merged columns per loaded part, IN estimates per estimator"
# A query may be planned more than once, which builds the estimator again: one build loads every part.
$CLICKHOUSE_CLIENT --query "
WITH (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active) AS parts
SELECT
    replaceOne(log_comment, '_${RUN}', '') AS name,
    ProfileEvents['LoadedStatistics'] > 0 AS loaded,
    if(loaded, ProfileEvents['SelectivityEstimatorMergedStatistics'] / ProfileEvents['LoadedStatistics'], 0) AS merged_columns,
    if(loaded, ProfileEvents['SelectivityEstimatorInSetEstimatedFromSize'] * parts / ProfileEvents['LoadedStatistics'], 0) AS in_set_from_size,
    if(loaded, ProfileEvents['SelectivityEstimatorInSetNotBuilt'] * parts / ProfileEvents['LoadedStatistics'], 0) AS in_set_not_built
FROM system.query_log
WHERE type = 'QueryFinish' AND is_initial_query AND current_database = currentDatabase() AND log_comment LIKE '%_${RUN}'
    AND NOT startsWith(log_comment, 'q8_')
ORDER BY name"

echo "--- q8: the column of the IN is merged only if its set is built"
# Every estimator build merges `d`, and `a` only if the set is built. A second plan may see the set built.
$CLICKHOUSE_CLIENT --query "
WITH (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active) AS parts
SELECT
    ProfileEvents['LoadedStatistics'] > 0
    AND ProfileEvents['SelectivityEstimatorMergedStatistics']
        = 2 * ProfileEvents['LoadedStatistics'] - ProfileEvents['SelectivityEstimatorInSetNotBuilt'] * parts
FROM system.query_log
WHERE type = 'QueryFinish' AND is_initial_query AND current_database = currentDatabase() AND log_comment = 'q8_in_subquery_${RUN}'"

$CLICKHOUSE_CLIENT --query "DROP TABLE t"

# A small read: the statistics of `a` are in memory, those of `c` are not. Ordering the conditions reads only `a`,
# so it merges them, and pruning the parts by `a` and `c` must not load the statistics of `c`.
$CLICKHOUSE_CLIENT -m --query "
DROP TABLE IF EXISTS t2;
CREATE TABLE t2 (a UInt32, c UInt32) ENGINE = MergeTree ORDER BY tuple()
SETTINGS auto_statistics_types = 'basic, uniq_v2', prewarm_statistics_cache = 0,
    max_bytes_to_merge_at_max_space_in_pool = 1, max_bytes_to_merge_at_min_space_in_pool = 1;
"

for i in 0 1 2 3; do
    $CLICKHOUSE_CLIENT --materialize_statistics_on_insert 1 --max_insert_threads 1 --query "
    INSERT INTO t2 SELECT number % 100, number FROM numbers($((i * 1000)), 1000)"
done

# Reattaching removes the statistics of the parts from memory.
$CLICKHOUSE_CLIENT -m --query "
DETACH TABLE t2;
ATTACH TABLE t2;
"
echo "--- q9: statistics merged from memory, none loaded from disk"
# Another test can clear the statistics cache (e.g. `CREATE TABLE ... UUID`) before the small read, which then merges
# nothing and loads nothing (2): warm the cache and read again.
for attempt in {1..10}; do
    $CLICKHOUSE_CLIENT -m --query "
    SELECT a FROM t2 WHERE a = 1 AND toString(a) != 'x' SETTINGS use_statistics_for_part_pruning = 0 FORMAT Null;
    SELECT count() FROM t2 WHERE a = 1 AND c + a > 5
    SETTINGS use_statistics_for_part_pruning = 1, min_marks_per_part_to_load_statistics = 1000000,
        log_comment = 'q9_small_${RUN}_${attempt}' FORMAT Null;
    SYSTEM FLUSH LOGS query_log;
    "
    q9=$($CLICKHOUSE_CLIENT --query "
    SELECT multiIf(ProfileEvents['LoadedStatisticsMicroseconds'] > 0, 0, ProfileEvents['SelectivityEstimatorMergedStatistics'] > 0, 1, 2)
    FROM system.query_log
    WHERE type = 'QueryFinish' AND is_initial_query AND current_database = currentDatabase()
        AND log_comment = 'q9_small_${RUN}_${attempt}'")
    [ "$q9" = 2 ] || break
done
echo "$q9"

$CLICKHOUSE_CLIENT --query "DROP TABLE t2"

# A column named like an expression over another column. The query does not read it, so the condition on the
# expression must not merge or use its statistics.
$CLICKHOUSE_CLIENT -m --query "
DROP TABLE IF EXISTS t3;
CREATE TABLE t3 (d String, \`lower(d)\` String, z UInt32) ENGINE = MergeTree ORDER BY tuple()
SETTINGS auto_statistics_types = 'basic, uniq_v2';
"
$CLICKHOUSE_CLIENT --materialize_statistics_on_insert 1 --max_insert_threads 1 --query "
INSERT INTO t3 SELECT 'x', 'q', number % 2 FROM numbers(1000)"

run q10_expression_named_like_column "SELECT d, z FROM t3 WHERE lower(d) = 'x' AND z = 1"

$CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log"

echo "--- q10: merged columns per loaded part"
$CLICKHOUSE_CLIENT --query "
SELECT ProfileEvents['SelectivityEstimatorMergedStatistics'] / ProfileEvents['LoadedStatistics']
FROM system.query_log
WHERE type = 'QueryFinish' AND is_initial_query AND current_database = currentDatabase()
    AND log_comment = 'q10_expression_named_like_column_${RUN}'"

$CLICKHOUSE_CLIENT --query "DROP TABLE t3"

# The statistics of `a` are declared but not materialized: the estimator is built from those of `c`, and its default
# estimates order the conditions.
$CLICKHOUSE_CLIENT -m --query "
DROP TABLE IF EXISTS t4;
CREATE TABLE t4 (a UInt64, b UInt64, c UInt64 STATISTICS(basic)) ENGINE = MergeTree ORDER BY tuple()
SETTINGS auto_statistics_types = '';
"
$CLICKHOUSE_CLIENT --materialize_statistics_on_insert 1 --max_insert_threads 1 --query "
INSERT INTO t4 SELECT number, number, number FROM numbers(1000)"
$CLICKHOUSE_CLIENT --query "ALTER TABLE t4 ADD STATISTICS a TYPE basic"

run q11_statistics_not_materialized "SELECT sum(c) FROM t4 WHERE a != 1 AND b % 100 = 0"

$CLICKHOUSE_CLIENT --query "DROP TABLE t4"

# The parts are attached from a table with the statistics of `c`, which this table does not declare: the estimator
# is built from them, and its default estimates order the conditions.
$CLICKHOUSE_CLIENT -m --query "
DROP TABLE IF EXISTS t5_src;
DROP TABLE IF EXISTS t5;
CREATE TABLE t5_src (a UInt64, b UInt64, c UInt64 STATISTICS(basic)) ENGINE = MergeTree ORDER BY tuple()
SETTINGS auto_statistics_types = '';
CREATE TABLE t5 (a UInt64 STATISTICS(basic), b UInt64, c UInt64) ENGINE = MergeTree ORDER BY tuple()
SETTINGS auto_statistics_types = '';
"
$CLICKHOUSE_CLIENT --materialize_statistics_on_insert 1 --max_insert_threads 1 --query "
INSERT INTO t5_src SELECT number, number, number FROM numbers(1000)"
$CLICKHOUSE_CLIENT --query "ALTER TABLE t5 ATTACH PARTITION ALL FROM t5_src"

run q13_statistics_not_declared "SELECT sum(c) FROM t5 WHERE a != 1 AND b % 100 = 0"

$CLICKHOUSE_CLIENT --query "DROP TABLE t5"
$CLICKHOUSE_CLIENT --query "DROP TABLE t5_src"
