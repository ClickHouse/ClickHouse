#!/usr/bin/env bash
# Random settings limits: use_statistics=(1, 1); materialize_statistics_on_insert=(1, 1); query_plan_optimize_join_order_limit=(10, None); query_plan_optimize_join_order_randomize=(0, 0)
# Every step uses the columns of the previous one twice, so a filter above N steps reads the table by 2^N paths. The
# estimate of a join input follows the filter through the steps, and must not visit every path.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t1 (k UInt64, b UInt64 STATISTICS(basic, uniq)) ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = '';
    INSERT INTO t1 SELECT number, number FROM numbers(100000);
    CREATE TABLE t2 (k UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = '';
    INSERT INTO t2 SELECT number FROM numbers(100);
"

# A query over 40 steps that read `$1`. `$2` is what keeps the steps from being merged.
function doubling_steps()
{
    local query="SELECT k, b, b AS x0, b AS y0, b < 50000 AS p0, b > 70000 AS q0, materialize(1) AS t0 FROM $1"
    for i in {1..40}; do
        local j=$((i - 1))
        query="SELECT k, b, x$j + x$j AS x$i, y$j + y$j AS y$i, q$j AND p$j AS p$i, p$j OR q$j AS q$i, t$j AND t$j AS t$i FROM ($query) $2"
    done
    echo "$query"
}

# Checks `$3` for the estimated `rows` of the query `$1` with the filter `$2` as a join input. They are 0 if unknown.
function check_estimate()
{
    $CLICKHOUSE_CLIENT --enable_parallel_replicas 0 --ast_fuzzer_runs 0 --max_memory_usage 2000000000 -q "
        SELECT toUInt64OrZero(extract(explain, 's\\\\[([^\\\\]]+)\\\\]')) AS rows, $3 ? 'OK' : 'unexpected: ' || toString(rows)
        FROM (EXPLAIN PLAN SELECT count() FROM (SELECT k FROM ($1) WHERE $2) AS s INNER JOIN t2 ON s.k = t2.k)
        WHERE explain LIKE '%⋈%' LIMIT 1" | cut -f 2
}

steps=$(doubling_steps "t1" "WHERE rowNumberInAllBlocks() != 0")
echo "-- a condition on a doubled column stays unknown"
check_estimate "$steps" "x40 > 42" "rows BETWEEN 10000 AND 40000"
echo "-- the condition next to it is estimated"
check_estimate "$steps" "x40 > 42 AND b < 1000" "rows BETWEEN 100 AND 400"
echo "-- the same for nested AND and OR"
check_estimate "$steps" "p40" "rows BETWEEN 1 AND 40000"
check_estimate "$steps" "p40 AND b < 1000" "rows BETWEEN 1 AND 400"
echo "-- a condition that is always true passes every row"
check_estimate "$steps" "t40 AND b < 1000" "rows BETWEEN 500 AND 800"
check_estimate "$steps" "x40 = y40 AND b < 1000" "rows BETWEEN 500 AND 800"

echo "-- filters that pass every row over another join"
steps=$(doubling_steps "t1 INNER JOIN t2 USING (k)" "WHERE k = k LIMIT 99999")
check_estimate "$steps" "p40" "rows = 0"
