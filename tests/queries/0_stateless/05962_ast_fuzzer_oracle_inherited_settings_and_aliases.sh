#!/usr/bin/env bash
# Tags: no-fasttest, long
# no-fasttest: ast_fuzzer_runs / ast_fuzzer_oracle are EXPERIMENTAL-tier settings and
#              are not allowed when `allow_feature_tier=0` (the Fast test default).
# long: every fuzzed query is checked by the whole oracle suite.
#
# Seeds the oracle cannot compare must be skipped rather than reported as mismatches (or abort
# a debug server with a LOGICAL_ERROR):
# - `SELECT DISTINCT COLUMNS(...)`: the DISTINCT-via-GROUP-BY rewrite cannot alias a matcher.
# - a projection lambda aliased with a built-in's name and called in WHERE.
# - `FINAL` applied through the `final` setting rather than the query text.
# - an inherited `output_format`: oracle reads must still be collected as TabSeparated rows.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `ast_fuzzer_oracles` runs only the oracles this test checks: every self-seeded oracle runs on a random
# 1/40 to 1/50 of the queries whatever they are, and creates and drops tables of its own.

$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t_columns (a UInt8, b UInt8) ENGINE = MergeTree ORDER BY a;
    INSERT INTO t_columns SELECT number % 5, number % 3 FROM numbers(100);
    CREATE TABLE t_lambda (x Int64) ENGINE = MergeTree ORDER BY x;
    INSERT INTO t_lambda VALUES (-1);
    CREATE TABLE t_final (k UInt64, v UInt64, ver UInt64) ENGINE = ReplacingMergeTree(ver) ORDER BY k;
    SYSTEM STOP MERGES t_final;
    INSERT INTO t_final VALUES (1, 1, 1);
    INSERT INTO t_final VALUES (1, 2, 2);
    CREATE TABLE t_format (v Int64) ENGINE = MergeTree ORDER BY v;
    INSERT INTO t_format SELECT number FROM numbers(100);
"

# $1: a name for the output, $2: session settings, $3: the seed query.
run_seed()
{
    local rounds
    rounds=$(for _ in $(seq 1 30); do echo "$3;"; done)
    local mismatches
    mismatches=$($CLICKHOUSE_CLIENT --ignore-error --query "
        SET send_logs_level = 'none';
        $2
        SET ast_fuzzer_runs = 1, ast_fuzzer_oracle = 1, ast_fuzzer_oracles = 'TLPWhere,NoREC,TLPAggregate,TLPDistinct,TLPGroupBy,TLPHaving,DQP,IdentityWhere,SubqueryWrap,GroupByKeyPermutation,DistinctViaGroupBy,PrewhereEquivalence,SkipIndexEquivalence,SettingFlipSweep';
        $rounds
    " 2>&1 >/dev/null | grep -c 'oracle mismatch')
    echo "$1 oracle mismatches: $mismatches"
}

run_seed "COLUMNS matcher" "" "SELECT DISTINCT COLUMNS('^a\$') FROM t_columns"
run_seed "lambda alias" "" "SELECT arrayMap((z -> z + 1) AS abs, [x]) FROM t_lambda WHERE abs(x) > 0"
run_seed "final setting" "SET final = 1, apply_prewhere_after_final = 0;" "SELECT k, v FROM t_final WHERE v = 1"
run_seed "output_format JSONEachRow" "SET output_format = 'JSONEachRow';" "SELECT count() FROM t_format WHERE v > 10"
run_seed "format JSONEachRow" "SET format = 'JSONEachRow';" "SELECT count() FROM t_format WHERE v > 10"

$CLICKHOUSE_CLIENT --query "SELECT 'server alive'"

$CLICKHOUSE_CLIENT --query "DROP TABLE t_columns; DROP TABLE t_lambda; DROP TABLE t_final; DROP TABLE t_format"
