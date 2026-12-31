#!/usr/bin/env bash
# Tags: no-fasttest, long
# no-fasttest: ast_fuzzer_runs / ast_fuzzer_oracle are EXPERIMENTAL-tier settings and
#              are not allowed when `allow_feature_tier=0` (the Fast test default).
# long: every fuzzed query is checked by the oracles.
#
# A window function numbers the ties of its ORDER BY in the order the rows come, and another plan
# (aggregation in order against hash aggregation, a PREWHERE, a skip index) legally emits them in another
# order. The oracles that compare one query under two plans must skip window functions, also one in the
# definition of a view: here every group has the same count, so `row_number() OVER (ORDER BY c)` numbers
# the groups in plan order.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t_window_ties (x UInt64, v UInt64) ENGINE = MergeTree ORDER BY x;
    INSERT INTO t_window_ties SELECT number % 20, 1 FROM numbers(20000);
"

rounds=$(for _ in $(seq 1 100); do echo "SELECT x, count() AS c, row_number() OVER (ORDER BY c) AS rn FROM t_window_ties GROUP BY x;"; done)
mismatches=$($CLICKHOUSE_CLIENT --ignore-error --query "
    SET send_logs_level = 'none';
    SET max_threads = 1;
    SET ast_fuzzer_runs = 1, ast_fuzzer_oracle = 1,
        ast_fuzzer_oracles = 'SettingFlipSweep,DQP,SkipIndexEquivalence,PrewhereEquivalence';
    $rounds
" 2>&1 >/dev/null | grep -c 'oracle mismatch')
echo "oracle mismatches: $mismatches"

# The same window behind a view that the query reads: the definition of the view is screened too.
$CLICKHOUSE_CLIENT --query "
    CREATE VIEW v_window_ties SQL SECURITY INVOKER AS
    SELECT x, count() AS c, row_number() OVER (ORDER BY c) AS rn FROM t_window_ties GROUP BY x;
"
view_rounds=$(for _ in $(seq 1 100); do echo "SELECT * FROM v_window_ties;"; done)
view_mismatches=$($CLICKHOUSE_CLIENT --ignore-error --query "
    SET send_logs_level = 'none';
    SET max_threads = 1, optimize_aggregation_in_order = 1;
    SET ast_fuzzer_runs = 1, ast_fuzzer_oracle = 1,
        ast_fuzzer_oracles = 'SettingFlipSweep,DQP,SkipIndexEquivalence,PrewhereEquivalence';
    $view_rounds
" 2>&1 >/dev/null | grep -c 'oracle mismatch')
echo "through a view: oracle mismatches $view_mismatches"

$CLICKHOUSE_CLIENT --query "DROP VIEW v_window_ties; DROP TABLE t_window_ties"
