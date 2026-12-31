#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-random-merge-tree-settings
# no-fasttest: column statistics (tdigest/uniq) require the full build, fast_build can't materialize them, so the statistical path falls through to applicability_only
# no-replicated-database: hypothetical indexes are session-scoped and not replicated
# no-random-merge-tree-settings: test requires deterministic index_granularity

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -n -q "
    SET allow_experimental_statistics = 1;
    SET allow_statistics_optimize = 1;
    -- force on so the INSERT builds statistics files the statistical path reads
    SET materialize_statistics_on_insert = 1;

    DROP TABLE IF EXISTS t_hypo_stat;
    CREATE TABLE t_hypo_stat (a UInt64, b UInt64 STATISTICS(tdigest, uniq))
    ENGINE = MergeTree ORDER BY a
    SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0;

    -- 100 granules of 100 rows; b cycles 0..99
    INSERT INTO t_hypo_stat SELECT number, number % 100 FROM numbers(10000);
"

# empirical disabled -> statistical: tdigest gives ~50% selectivity for b < 50
echo "--- statistical: range query on column with stats ---"
$CLICKHOUSE_CLIENT -n -q "
    SET allow_experimental_statistics = 1;
    SET allow_statistics_optimize = 1;
    CREATE HYPOTHETICAL INDEX idx_b ON t_hypo_stat (b) TYPE minmax GRANULARITY 1;
    EXPLAIN WHATIF empirical = 0 SELECT * FROM t_hypo_stat WHERE b < 50;
" | sed -n '/^With /,$p'

# No column stats -> falls through to applicability_only.
echo "--- statistical: no stats, falls back to applicability_only ---"
$CLICKHOUSE_CLIENT -n -q "
    DROP TABLE IF EXISTS t_hypo_no_stat;
    CREATE TABLE t_hypo_no_stat (a UInt64, b UInt64)
    ENGINE = MergeTree ORDER BY a
    -- auto_statistics_types = '': this table must have no column statistics so the statistical
    -- path falls back to applicability_only. Without it the default auto-statistics (minmax, uniq),
    -- once materialized on INSERT (randomized in CI), would make the source 'statistical'.
    SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, auto_statistics_types = '';
    INSERT INTO t_hypo_no_stat SELECT number, number % 100 FROM numbers(10000);

    CREATE HYPOTHETICAL INDEX idx_b ON t_hypo_no_stat (b) TYPE minmax GRANULARITY 1;
    EXPLAIN WHATIF empirical = 0 SELECT * FROM t_hypo_no_stat WHERE b < 50;
" | grep -E '^\s+status:|^\s+source:|^\s+empirical_status:'

# With empirical = 1 (default), empirical is preferred when both are available.
echo "--- default: empirical preferred over statistical when both available ---"
$CLICKHOUSE_CLIENT -n -q "
    SET allow_experimental_statistics = 1;
    SET allow_statistics_optimize = 1;
    CREATE HYPOTHETICAL INDEX idx_b ON t_hypo_stat (b) TYPE minmax GRANULARITY 1;
    EXPLAIN WHATIF SELECT * FROM t_hypo_stat WHERE b < 50;
" | grep -E '^\s+source:|^\s+empirical_status:'

# Settings validation: unknown setting and invalid value are rejected.
echo "--- unknown setting is rejected ---"
$CLICKHOUSE_CLIENT -q "EXPLAIN WHATIF empircal = 0 SELECT * FROM t_hypo_stat WHERE b < 50" 2>&1 | grep -m1 -o 'UNKNOWN_SETTING'

echo "--- invalid value for empirical is rejected ---"
$CLICKHOUSE_CLIENT -q "EXPLAIN WHATIF empirical = 2 SELECT * FROM t_hypo_stat WHERE b < 50" 2>&1 | grep -m1 -o 'INVALID_SETTING_VALUE'

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_hypo_stat"
$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_hypo_no_stat"

# A condition that no statistic estimates gets a default selectivity, which is not printed as `row_selectivity`.
$CLICKHOUSE_CLIENT -n -q "
    SET allow_experimental_statistics = 1;
    SET materialize_statistics_on_insert = 1;

    DROP TABLE IF EXISTS t_hypo_tok_all;
    DROP TABLE IF EXISTS t_hypo_tok_none;
    DROP TABLE IF EXISTS t_hypo_tok_null;
    DROP TABLE IF EXISTS t_hypo_tok_null_uniq;
    DROP TABLE IF EXISTS t_hypo_rng;
    DROP TABLE IF EXISTS t_hypo_rng_null;
    CREATE TABLE t_hypo_tok_all (a UInt64, s String STATISTICS(uniq))
    ENGINE = MergeTree ORDER BY a
    SETTINGS index_granularity = 10, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, auto_statistics_types = '';
    CREATE TABLE t_hypo_tok_none AS t_hypo_tok_all;
    CREATE TABLE t_hypo_tok_null (a UInt64, s Nullable(String) STATISTICS(basic, uniq))
    ENGINE = MergeTree ORDER BY a
    SETTINGS index_granularity = 10, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, auto_statistics_types = '';
    CREATE TABLE t_hypo_tok_null_uniq (a UInt64, s Nullable(String) STATISTICS(uniq))
    ENGINE = MergeTree ORDER BY a
    SETTINGS index_granularity = 10, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, auto_statistics_types = '';
    CREATE TABLE t_hypo_rng (a UInt64, s Int64, t String STATISTICS(uniq))
    ENGINE = MergeTree ORDER BY a
    SETTINGS index_granularity = 10, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, auto_statistics_types = '';
    CREATE TABLE t_hypo_rng_null (a UInt64, s Nullable(Int64), t String STATISTICS(uniq))
    ENGINE = MergeTree ORDER BY a
    SETTINGS index_granularity = 10, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, auto_statistics_types = '';

    INSERT INTO t_hypo_tok_all SELECT number, 'error-1' FROM numbers(100);
    INSERT INTO t_hypo_tok_none SELECT number, 'info-1' FROM numbers(100);
    INSERT INTO t_hypo_tok_null SELECT number, if(number % 2 = 0, 'error-1', NULL) FROM numbers(100);
    INSERT INTO t_hypo_tok_null_uniq SELECT number, if(number % 2 = 0, 'error-1', NULL) FROM numbers(100);
    INSERT INTO t_hypo_rng SELECT number, number, 'x' FROM numbers(100);
    INSERT INTO t_hypo_rng_null SELECT number, if(number % 2 = 0, number, NULL), 'x' FROM numbers(100);
"

function explain_whatif()
{
    local table=$1 index_type=$2 predicate=$3 columns=${4:-s}
    echo "--- ${table}: ${predicate} ---"
    $CLICKHOUSE_CLIENT -n -q "
        CREATE HYPOTHETICAL INDEX idx_s ON ${table} (${columns}) TYPE ${index_type} GRANULARITY 1;
        EXPLAIN WHATIF empirical = 0 SELECT * FROM ${table} WHERE ${predicate};
    " | grep -E '^\s+status:|^\s+source:|^\s+row_selectivity:'
}

explain_whatif t_hypo_tok_all "tokenbf_v1(512, 3, 0)" "s = 'error-1'"
explain_whatif t_hypo_tok_all "tokenbf_v1(512, 3, 0)" "hasToken(s, 'error')"
explain_whatif t_hypo_tok_none "tokenbf_v1(512, 3, 0)" "s = 'info-1'"
explain_whatif t_hypo_tok_none "tokenbf_v1(512, 3, 0)" "hasToken(s, 'error')"
explain_whatif t_hypo_tok_all "ngrambf_v1(3, 512, 3, 0)" "s LIKE '%error%'"
explain_whatif t_hypo_tok_all "tokenbf_v1(512, 3, 0)" "s = 'error-1' AND hasToken(s, 'error')"
explain_whatif t_hypo_tok_all "minmax" "s > 'a'"
explain_whatif t_hypo_tok_null "minmax" "s = 'error-1'"
explain_whatif t_hypo_tok_null "minmax" "s > 'a' OR s IS NULL"
echo "--- t_hypo_tok_null_uniq: statistics of s ---"
$CLICKHOUSE_CLIENT -q "
    SELECT DISTINCT statistics, estimates.null_count
    FROM system.parts_columns
    WHERE database = currentDatabase() AND table = 't_hypo_tok_null_uniq' AND column = 's' AND active"
explain_whatif t_hypo_tok_null_uniq "minmax" "s = 'error-1'"
explain_whatif t_hypo_rng "minmax" "(s <= 10 OR s >= 10) AND t = 'x'" "s, t"
explain_whatif t_hypo_rng_null "minmax" "(s <= 10 OR s >= 10) AND t = 'x'" "s, t"
explain_whatif t_hypo_rng_null "minmax" "t = 'x'" "s, t"
explain_whatif t_hypo_rng "minmax" "(s != 1 OR s != 2) AND t = 'x'" "s, t"
explain_whatif t_hypo_rng_null "minmax" "NOT (s = 1 AND s = 2) AND t = 'x'" "s, t"
explain_whatif t_hypo_rng_null "minmax" "(s != 1 OR s != 2) AND t = 'x'" "s, t"

# A measured value that replaces the default is printed.
explain_whatif t_hypo_tok_null "minmax" "s IS NOT NULL"
explain_whatif t_hypo_tok_null "minmax" "s > 'a' OR s IS NOT NULL"
explain_whatif t_hypo_tok_null_uniq "minmax" "s > 'a' OR s IS NOT NULL"

# `IN` estimated from its size (the setting is below the set size) agrees with `IN` estimated from its elements.
$CLICKHOUSE_CLIENT -n -q "
    SET allow_experimental_statistics = 1;
    SET materialize_statistics_on_insert = 1;

    DROP TABLE IF EXISTS t_hypo_set;
    CREATE TABLE t_hypo_set
    (
        a UInt64,
        v Int64 STATISTICS(uniq),
        n Nullable(String) STATISTICS(basic, uniq),
        u Nullable(String) STATISTICS(uniq)
    )
    ENGINE = MergeTree ORDER BY a
    SETTINGS index_granularity = 10, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, auto_statistics_types = '';

    INSERT INTO t_hypo_set
    SELECT number, number % 100, if(number < 100, toString(number), NULL), if(number < 100, toString(number), NULL)
    FROM numbers(1000);
"
echo "--- t_hypo_set: statistics ---"
$CLICKHOUSE_CLIENT -q "
    SELECT DISTINCT column, statistics, estimates.null_count
    FROM system.parts_columns
    WHERE database = currentDatabase() AND table = 't_hypo_set' AND column != 'a' AND active
    ORDER BY column"
for max_set_size in 0 2
do
    settings="SETTINGS statistics_max_set_size_for_exact_selectivity_estimation = ${max_set_size}"
    explain_whatif t_hypo_set "minmax" "v IN (1, 3, 5) ${settings}" "v"
    explain_whatif t_hypo_set "minmax" "n IN ('1', '3', '5') ${settings}" "n"
    explain_whatif t_hypo_set "minmax" "u IN ('1', '3', '5') ${settings}" "u"
done

# 33 of 100 distinct values are exactly the default share of a range: the measured bound wins the tie.
$CLICKHOUSE_CLIENT -n -q "
    SET allow_experimental_statistics = 1;
    SET materialize_statistics_on_insert = 1;

    DROP TABLE IF EXISTS t_hypo_set_tie;
    CREATE TABLE t_hypo_set_tie (a UInt64, n Nullable(String) STATISTICS(basic, uniq))
    ENGINE = MergeTree ORDER BY a
    SETTINGS index_granularity = 10, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, auto_statistics_types = '';

    INSERT INTO t_hypo_set_tie SELECT number, if(number < 100, toString(number), NULL) FROM numbers(300);
"
elements=$(printf "'%s'," {0..32})
explain_whatif t_hypo_set_tie "minmax" "n IN (${elements%,}) SETTINGS statistics_max_set_size_for_exact_selectivity_estimation = 10" "n"

echo "--- t_hypo_set: queries that estimated IN from the size of the set ---"
$CLICKHOUSE_CLIENT -n -q "
    SYSTEM FLUSH LOGS query_log;
    SELECT
        extract(query, 'selectivity_estimation = ([0-9]+)') AS max_set_size,
        count(),
        countIf(ProfileEvents['SelectivityEstimatorInSetEstimatedFromSize'] > 0)
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
        AND query_kind = 'Explain' AND max_set_size != ''
    GROUP BY max_set_size
    ORDER BY max_set_size"

$CLICKHOUSE_CLIENT -q "DROP TABLE t_hypo_tok_all"
$CLICKHOUSE_CLIENT -q "DROP TABLE t_hypo_tok_none"
$CLICKHOUSE_CLIENT -q "DROP TABLE t_hypo_tok_null"
$CLICKHOUSE_CLIENT -q "DROP TABLE t_hypo_tok_null_uniq"
$CLICKHOUSE_CLIENT -q "DROP TABLE t_hypo_rng"
$CLICKHOUSE_CLIENT -q "DROP TABLE t_hypo_rng_null"
$CLICKHOUSE_CLIENT -q "DROP TABLE t_hypo_set"
$CLICKHOUSE_CLIENT -q "DROP TABLE t_hypo_set_tie"
