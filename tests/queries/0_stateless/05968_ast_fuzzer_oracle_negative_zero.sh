#!/usr/bin/env bash
# Tags: no-fasttest, long
# no-fasttest: ast_fuzzer_runs / ast_fuzzer_oracle are EXPERIMENTAL-tier settings and
#              are not allowed when `allow_feature_tier=0` (the Fast test default).
# long: every fuzzed query is checked by the whole oracle suite.
#
# `-0` and `0` of a floating-point type are one value. DISTINCT, min and max keep whichever of them
# comes first, while GROUP BY makes the key `0`, so two queries that agree can show different rows:
# `SELECT DISTINCT x` shows `-0` where `GROUP BY x`, the partitions of TLP or another plan show `0`.
# That is not a mismatch, at the top level or inside an array or a tuple. NaN is in the data too:
# every NaN is shown as `nan`. A correlated subquery over `x` also keeps either of `-0` and `0`. The fuzzer makes keys that tell `-0` from `0`, such as `1 / x`, and
# `optimize_group_by_function_keys` drops such a key as a function of `x`, which merges the groups of
# `-0` and `0`: a real difference of the results, not a matter of representation, so it is off here.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `ast_fuzzer_oracles` runs only the oracles this test checks: every self-seeded oracle runs on a random
# 1/40 to 1/50 of the queries whatever they are, and creates and drops tables of its own.

$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t_negative_zero (k UInt8, x Float64, y Float32, a Array(Float64), p Tuple(Float64, String))
    ENGINE = MergeTree ORDER BY tuple();
    INSERT INTO t_negative_zero VALUES (0, -0., -0., [-0.], (-0., 'a')), (1, 0., 0., [0.], (0., 'a')), (1, 1., 1., [1.], (1., 'b'));
    INSERT INTO t_negative_zero SELECT 2, nan, nan, [nan], (nan, 'c');
    INSERT INTO t_negative_zero SELECT 2, -nan, -nan, [-nan], (-nan, 'c');
"

# The DISTINCT-via-GROUP-BY oracle is the only one that reads the table with a GROUP BY for these seeds.
group_by_reads()
{
    $CLICKHOUSE_CLIENT --query "
        SYSTEM FLUSH LOGS query_log;
        SELECT count() FROM system.query_log
        WHERE event_date >= yesterday() AND type = 'QueryFinish' AND is_internal
            AND current_database = currentDatabase() AND query ILIKE '%GROUP BY%'
            AND has(tables, currentDatabase() || '.t_negative_zero')"
}

seeds="
SELECT DISTINCT x FROM t_negative_zero;
SELECT DISTINCT y FROM t_negative_zero;
SELECT DISTINCT a FROM t_negative_zero;
SELECT DISTINCT p FROM t_negative_zero;
SELECT DISTINCT x, y FROM t_negative_zero WHERE k = 1;
SELECT DISTINCT a, p FROM t_negative_zero WHERE k = 1;
SELECT min(x), max(x), min(y), max(y) FROM t_negative_zero WHERE k = 1;
SELECT (SELECT x), y FROM t_negative_zero WHERE k = 1;
"
rounds=$(for _ in $(seq 1 3); do echo "$seeds"; done)

mismatches=0
for _ in $(seq 1 10)
do
    batch_mismatches=$($CLICKHOUSE_CLIENT --ignore-error --query "
        SET send_logs_level = 'none';
        SET max_threads = 1, optimize_group_by_function_keys = 0;
        SET ast_fuzzer_runs = 1, ast_fuzzer_oracle = 1, ast_fuzzer_oracles = 'TLPWhere,NoREC,TLPAggregate,TLPDistinct,TLPGroupBy,TLPHaving,DQP,IdentityWhere,SubqueryWrap,GroupByKeyPermutation,DistinctViaGroupBy,PrewhereEquivalence,SkipIndexEquivalence,SettingFlipSweep';
        $rounds
    " 2>&1 >/dev/null | grep -c 'oracle mismatch')
    mismatches=$((mismatches + batch_mismatches))
    [[ $(group_by_reads) -gt 0 ]] && break
done

echo "oracle mismatches: $mismatches"
echo "DISTINCT via GROUP BY checked: $([[ $(group_by_reads) -gt 0 ]] && echo 1 || echo 0)"

# Long rows with many `-0` tokens, where the grouped side shows `0` for the `-0` of `x`: the comparison
# normalizes each row in one pass. It used to take a pass per token, more than a second per row of this size.
$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t_negative_zero_long (x Float64, s String) ENGINE = Memory;
    INSERT INTO t_negative_zero_long SELECT -0., repeat('-0,', 200000);
    INSERT INTO t_negative_zero_long SELECT 0., repeat('-0,', 200000);
"

long_group_by_reads()
{
    $CLICKHOUSE_CLIENT --query "
        SYSTEM FLUSH LOGS query_log;
        SELECT count() FROM system.query_log
        WHERE event_date >= yesterday() AND type = 'QueryFinish' AND is_internal
            AND current_database = currentDatabase() AND query ILIKE '%GROUP BY%'
            AND has(tables, currentDatabase() || '.t_negative_zero_long')"
}

long_rounds=$(for _ in $(seq 1 2); do echo "SELECT DISTINCT x, s FROM t_negative_zero_long;"; done)
long_mismatches=0
for _ in $(seq 1 10)
do
    batch_mismatches=$($CLICKHOUSE_CLIENT --ignore-error --query "
        SET send_logs_level = 'none';
        SET max_threads = 1, optimize_group_by_function_keys = 0;
        SET ast_fuzzer_runs = 1, ast_fuzzer_oracle = 1, ast_fuzzer_oracles = 'TLPWhere,NoREC,TLPAggregate,TLPDistinct,TLPGroupBy,TLPHaving,DQP,IdentityWhere,SubqueryWrap,GroupByKeyPermutation,DistinctViaGroupBy,PrewhereEquivalence,SkipIndexEquivalence,SettingFlipSweep';
        $long_rounds
    " 2>&1 >/dev/null | grep -c 'oracle mismatch')
    long_mismatches=$((long_mismatches + batch_mismatches))
    [[ $(long_group_by_reads) -gt 0 ]] && break
done

echo "long rows: oracle mismatches $long_mismatches, checked $([[ $(long_group_by_reads) -gt 0 ]] && echo 1 || echo 0)"

# A session that writes a float zero as `-0.` or `0.` (`output_format_always_write_decimal_point_in_float_and_decimal`):
# the oracles compare their rows with the setting off, so `-0.` against `0.` is not a mismatch either.
point_rounds=$(for _ in $(seq 1 15); do echo "SELECT DISTINCT x FROM t_negative_zero; SELECT DISTINCT a, p FROM t_negative_zero;"; done)
point_mismatches=$($CLICKHOUSE_CLIENT --ignore-error --query "
    SET send_logs_level = 'none';
    SET max_threads = 1, optimize_group_by_function_keys = 0, output_format_always_write_decimal_point_in_float_and_decimal = 1;
    SET ast_fuzzer_runs = 1, ast_fuzzer_oracle = 1, ast_fuzzer_oracles = 'DistinctViaGroupBy,TLPDistinct,DQP,SettingFlipSweep';
    $point_rounds
" 2>&1 >/dev/null | grep -c 'oracle mismatch')
echo "floats with a decimal point: oracle mismatches $point_mismatches"

# `Point` and `Polygon` are custom names of tuples and arrays of Float64: their zeros are compared up to the sign too.
$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t_negative_zero_geo (p Point, g Polygon) ENGINE = Memory;
    INSERT INTO t_negative_zero_geo VALUES ((-0., 0.), [[(-0., 1.), (1., 0.)]]), ((0., 0.), [[(0., 1.), (1., 0.)]]), ((1., 1.), [[(1., 1.)]]);
"
geo_rounds=$(for _ in $(seq 1 15); do echo "SELECT DISTINCT p FROM t_negative_zero_geo; SELECT DISTINCT g FROM t_negative_zero_geo;"; done)
geo_mismatches=$($CLICKHOUSE_CLIENT --ignore-error --query "
    SET send_logs_level = 'none';
    SET max_threads = 1, optimize_group_by_function_keys = 0;
    SET ast_fuzzer_runs = 1, ast_fuzzer_oracle = 1, ast_fuzzer_oracles = 'DistinctViaGroupBy,TLPDistinct';
    $geo_rounds
" 2>&1 >/dev/null | grep -c 'oracle mismatch')
echo "points and polygons: oracle mismatches $geo_mismatches"
$CLICKHOUSE_CLIENT --query "DROP TABLE t_negative_zero_geo"

$CLICKHOUSE_CLIENT --query "DROP TABLE t_negative_zero; DROP TABLE t_negative_zero_long"
