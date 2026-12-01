#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `minmax` index on `Nullable` columns, written in format version 3 (`minmax_index_store_null_flag = 1`, table `t_on`)
# and in version 2 (table `t_off`, the control). Granules of 100 rows: 0-9 without NULL, 10-19 all NULL, 20-99 with
# two NULLs each. `marks_off` / `marks_on` are `SelectedMarks` of the same query on each table (planning-time
# evaluation), `result_same` compares both, and `t_on` with read-time evaluation, with `use_skip_indexes = 0`.

ALL_INDEXES="ib,ib3,is,iff,ikb"
SESSION="use_query_condition_cache = 0, use_statistics_for_part_pruning = 0, use_skip_indexes = 1, ast_fuzzer_runs = 0, use_skip_indexes_for_disjunctions = 1, merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0, max_threads = 1"

for arm in off on; do
    flag=$([[ $arm == on ]] && echo 1 || echo 0)
    # The index granules of `GRANULARITY 3` start at other marks under a reversed key.
    $CLICKHOUSE_CLIENT -q "
        SET force_primary_key_reverse_order = 0;
        DROP TABLE IF EXISTS t_$arm;
        CREATE TABLE t_$arm
        (
            k UInt64,
            b Nullable(Int64),
            s LowCardinality(Nullable(String)),
            f Nullable(Float64),
            INDEX ib b TYPE minmax GRANULARITY 1,
            INDEX ib3 b TYPE minmax GRANULARITY 3,
            INDEX is s TYPE minmax GRANULARITY 1,
            INDEX iff f TYPE minmax GRANULARITY 1,
            INDEX ikb (k, b) TYPE minmax GRANULARITY 1
        )
        ENGINE = MergeTree ORDER BY k
        SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0,
            min_bytes_for_full_part_storage = 0, packed_skip_index_max_bytes = 0, merge_max_block_size = 37,
            minmax_index_store_null_flag = $flag;
        INSERT INTO t_$arm SELECT number, b, if(b IS NULL, NULL, leftPad(toString(b), 5, '0')), if(number % 1000 = 500, nan, b)
            FROM (SELECT number, if((number >= 1000 AND number < 2000) OR (number >= 2000 AND number % 50 = 7), NULL, toInt64(number)) AS b
                  FROM numbers(5000));
        INSERT INTO t_$arm SELECT number, b, if(b IS NULL, NULL, leftPad(toString(b), 5, '0')), if(number % 1000 = 500, nan, b)
            FROM (SELECT number, if(number % 50 = 7, NULL, toInt64(number)) AS b FROM numbers(5000, 5000));
        OPTIMIZE TABLE t_$arm FINAL;"
done

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS cases;
    CREATE TABLE cases (n UInt32, name String, expect String, result_same UInt8) ENGINE = MergeTree ORDER BY n;"

START=$($CLICKHOUSE_CLIENT -q "SELECT now() - 1")
CASE_NUMBER=0

# run_case <name> <indexes to use> <condition> <expectation> [settings]
run_case()
{
    local name="$1" indexes="$2" cond="$3" expect="$4" extra="${5:-transform_null_in = 0}"
    local ignore
    ignore=$(tr ',' '\n' <<< "$ALL_INDEXES" | grep -v -x -F -f <(tr ',' '\n' <<< "$indexes") | paste -sd, -)
    local settings="$SESSION, ignore_data_skipping_indices = '$ignore', $extra"
    local query="SELECT count(), sum(k) FROM TABLE WHERE $cond SETTINGS $settings"

    local reference off on on_read
    reference=$($CLICKHOUSE_CLIENT -q "${query//TABLE/t_on}, use_skip_indexes_on_data_read = 0, use_skip_indexes = 0" 2>&1)
    off=$($CLICKHOUSE_CLIENT --log_comment "$name|off" -q "${query//TABLE/t_off}, use_skip_indexes_on_data_read = 0" 2>&1)
    on=$($CLICKHOUSE_CLIENT --log_comment "$name|on" -q "${query//TABLE/t_on}, use_skip_indexes_on_data_read = 0" 2>&1)
    on_read=$($CLICKHOUSE_CLIENT -q "${query//TABLE/t_on}, use_skip_indexes_on_data_read = 1" 2>&1)

    local same=0
    [[ "$off" == "$reference" && "$on" == "$reference" && "$on_read" == "$reference" ]] && same=1
    [[ $same == 0 ]] && echo "$name: reference '$reference', off '$off', on '$on', on with read-time evaluation '$on_read'"

    CASE_NUMBER=$((CASE_NUMBER + 1))
    $CLICKHOUSE_CLIENT -q "INSERT INTO cases VALUES ($CASE_NUMBER, '${name//\'/\\\'}', '$expect', $same)"
}

run_case "b = 5001" ib "b = 5001" "on 1: the real max"
run_case "b > 9950" ib "b > 9950" "on 1"
run_case "b BETWEEN 5000 AND 5150" ib "b BETWEEN 5000 AND 5150" "on 2"
run_case "b < 500" ib "b < 500" "same: the min decides"
run_case "b IS NULL" ib "b IS NULL" "same 90"
run_case "b IS NOT NULL" ib "b IS NOT NULL" "same 90"
run_case "b != 5001" ib "b != 5001" "same: negation claims nothing"
run_case "NOT (b > 5000)" ib "NOT (b > 5000)" "same"
run_case "b <=> 5001" ib "b <=> 5001" "on 1"
run_case "NOT (b <=> 5001)" ib "NOT (b <=> 5001)" "same: NULL rows match"
run_case "b IN (5001, 7001)" ib "b IN (5001, 7001)" "on 2"
run_case "b IN (5001, NULL)" ib "b IN (5001, NULL)" "on 1: no NULL in the set"
run_case "b IN (5001, NULL), transform_null_in" ib "b IN (5001, NULL)" "same: NULL rows match" "transform_null_in = 1"
run_case "b NOT IN (5001)" ib "b NOT IN (5001)" "same"
run_case "b NOT IN (5001), transform_null_in" ib "b NOT IN (5001)" "same: NULL rows match" "transform_null_in = 1"
run_case "has([5001, NULL], b)" ib "has([5001, NULL], b)" "same: NULL rows match"
run_case "b = 5001 OR b IS NULL" ib "b = 5001 OR b IS NULL" "same 90"
run_case "-b = -5001" ib "-b = -5001" "on 1: negate keeps NULL"
run_case "intDiv(b, -2) = -2500" ib "intDiv(b, -2) = -2500" "on 1"
run_case "toUInt64(b) = 5001" ib "toUInt64(b) = 5001" "on 1"
run_case "assumeNotNull(b) < 3" ib "assumeNotNull(b) < 3" "NULL rows may match"
run_case "ifNull(b, 0) = 0" ib "ifNull(b, 0) = 0" "NULL rows match"
run_case "coalesce(b, 5001) = 5001" ib "coalesce(b, 5001) = 5001" "NULL rows match"
run_case "s = '05001'" is "s = '05001'" "on 1: LowCardinality"
run_case "s LIKE '0500%'" is "s LIKE '0500%'" "on 1"
run_case "s IS NULL" is "s IS NULL" "same 90"
run_case "f = 5001" iff "f = 5001" "on 1: Float64 with NaN"
run_case "f > 9950" iff "f > 9950" "on 1"
run_case "(k, b): b = 5001" ikb "b = 5001" "on 1: two-column index"
run_case "(k, b): k >= 3000 AND b = 5001" ikb "k >= 3000 AND b = 5001" "on 1"
run_case "GRANULARITY 3: b = 5001" ib3 "b = 5001" "on 3: one index granule"
run_case "GRANULARITY 3: b IS NULL" ib3 "b IS NULL" "same 91"
run_case "b = 5001 OR s = '07001'" "ib,is" "b = 5001 OR s = '07001'" "on 2: OR across two indexes"
run_case "b = 5001 OR s IS NULL" "ib,is" "b = 5001 OR s IS NULL" "same 90"

$CLICKHOUSE_CLIENT -q "
    SYSTEM FLUSH LOGS query_log;
    SELECT c.name, c.expect, q.marks_off, q.marks_on, c.result_same
    FROM cases AS c
    LEFT JOIN
    (
        SELECT
            splitByChar('|', log_comment)[1] AS name,
            sumIf(ProfileEvents['SelectedMarks'], endsWith(log_comment, '|off')) AS marks_off,
            sumIf(ProfileEvents['SelectedMarks'], endsWith(log_comment, '|on')) AS marks_on
        FROM system.query_log
        WHERE current_database = currentDatabase() AND event_time >= '$START' AND type = 'QueryFinish'
            AND (endsWith(log_comment, '|off') OR endsWith(log_comment, '|on'))
        GROUP BY name
    ) AS q ON c.name = q.name
    ORDER BY c.n
    FORMAT PrettyCompactMonoBlock;
    DROP TABLE cases;
    DROP TABLE t_off;
    DROP TABLE t_on;"
