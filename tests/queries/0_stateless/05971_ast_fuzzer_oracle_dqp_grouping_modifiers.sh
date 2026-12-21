#!/usr/bin/env bash
# Tags: no-fasttest, long
# no-fasttest: ast_fuzzer_runs / ast_fuzzer_oracle are EXPERIMENTAL-tier settings and
#              are not allowed when `allow_feature_tier=0` (the Fast test default).
# long: every fuzzed query is checked by the oracles.
#
# DQP runs the identical query text under two optimizer settings, so it also checks queries with
# WITH TOTALS / ROLLUP / CUBE / GROUPING SETS: the modifier makes the same rows either way. The oracles
# that rewrite the query (TLP, NoREC, ...) must still skip them, since a subtotal row is not
# distributive over partitions of the rows.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t_dqp (k UInt8, g UInt8, v Int64) ENGINE = MergeTree ORDER BY k;
    INSERT INTO t_dqp SELECT number % 11, number % 4, toInt64(number) - 100 FROM numbers(300);
    CREATE TABLE t_tlp (k UInt8, g UInt8, v Int64) ENGINE = MergeTree ORDER BY k;
    INSERT INTO t_tlp SELECT number % 11, number % 4, toInt64(number) - 100 FROM numbers(300);
"

seeds()
{
    echo "SELECT g, sum(v), count() FROM $1 $2 GROUP BY g WITH ROLLUP;"
    echo "SELECT g, k, max(v) FROM $1 $2 GROUP BY g, k WITH CUBE;"
    echo "SELECT g, avg(v) FROM $1 $2 GROUP BY g WITH TOTALS;"
    echo "SELECT g, k, count() FROM $1 $2 GROUP BY GROUPING SETS ((g), (k), ());"
    echo "SELECT g, min(v) FROM $1 $2 GROUP BY ROLLUP(g) WITH TOTALS;"
}

# The number of oracle queries over the table $1 that keep a grouping modifier.
modifier_reads()
{
    $CLICKHOUSE_CLIENT --query "
        SYSTEM FLUSH LOGS query_log;
        SELECT count() FROM system.query_log
        WHERE event_date >= yesterday() AND type = 'QueryFinish' AND is_internal AND current_database = currentDatabase()
            AND has(tables, currentDatabase() || '.$1')
            AND match(query, '(?i)WITH TOTALS|WITH ROLLUP|WITH CUBE|GROUPING SETS|ROLLUP\\\\(|CUBE\\\\(')"
}

dqp_checks()
{
    $CLICKHOUSE_CLIENT --query "SELECT sum(value) FROM system.events WHERE event = 'ASTFuzzerOracleDQPChecks'"
}

# DQP alone, on queries with grouping modifiers.
dqp_rounds=$(for _ in $(seq 1 20); do seeds t_dqp ""; done)
dqp_before=$(dqp_checks)
dqp_mismatches=0
for _ in $(seq 1 10)
do
    batch_mismatches=$($CLICKHOUSE_CLIENT --ignore-error --query "
        SET send_logs_level = 'none';
        SET ast_fuzzer_runs = 1, ast_fuzzer_oracle = 1, ast_fuzzer_oracles = 'DQP';
        $dqp_rounds
    " 2>&1 >/dev/null | grep -c 'oracle mismatch')
    dqp_mismatches=$((dqp_mismatches + batch_mismatches))
    [[ $(modifier_reads t_dqp) -gt 0 ]] && break
done
echo "DQP: oracle mismatches $dqp_mismatches, checked a query with a grouping modifier $([[ $(modifier_reads t_dqp) -gt 0 ]] && echo 1 || echo 0), checks counted $([[ $(dqp_checks) -gt $dqp_before ]] && echo 1 || echo 0)"

# The rewriting oracles on the same shapes, with a WHERE to partition by: none of their queries keeps a modifier.
tlp_rounds=$(for _ in $(seq 1 20); do seeds t_tlp "WHERE v > 0"; done)
tlp_mismatches=$($CLICKHOUSE_CLIENT --ignore-error --query "
    SET send_logs_level = 'none';
    SET ast_fuzzer_runs = 1, ast_fuzzer_oracle = 1,
        ast_fuzzer_oracles = 'TLPWhere,TLPAggregate,TLPGroupBy,TLPHaving,TLPDistinct,NoREC,IdentityWhere,SubqueryWrap';
    $tlp_rounds
" 2>&1 >/dev/null | grep -c 'oracle mismatch')
echo "rewriting oracles: oracle mismatches $tlp_mismatches, queries with a grouping modifier $(modifier_reads t_tlp)"

$CLICKHOUSE_CLIENT --query "DROP TABLE t_dqp; DROP TABLE t_tlp"
