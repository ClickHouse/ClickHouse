#!/usr/bin/env bash
# Random settings limits: use_statistics=(1, 1); materialize_statistics_on_insert=(1, 1); query_plan_optimize_join_order_limit=(10, None); query_plan_optimize_join_order_randomize=(0, 0)
# Every step uses the columns of the previous one 2, 4 or 8 times, so a filter above N steps reads the table by 2^N, 4^N
# or 8^N paths. The estimate of a join input follows the filter through the steps, and must not visit every path.
# There are only 12 steps because a TSan build rejects about 25 nested subqueries as too deep recursion.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t1 (k UInt64, b UInt64 STATISTICS(basic, uniq)) ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = '';
    INSERT INTO t1 SELECT number, number FROM numbers(100000);
    CREATE TABLE t2 (k UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = '';
    INSERT INTO t2 SELECT number FROM numbers(100);
"

# A query over 12 steps that read `$1`. `$2` is what keeps the steps from being merged.
function multiplying_steps()
{
    local query="SELECT k, b, b AS x0, b AS y0, b < 50000 AS p0, b > 70000 AS q0, materialize(1) AS t0, k = k AS r0, toString(b) AS s0,
        b AS d0, b + 1 AS e0 FROM $1"
    for i in {1..12}; do
        local j=$((i - 1))
        query="SELECT k, b,
            x$j + x$j + x$j + x$j AS x$i,
            y$j + y$j + y$j + y$j AS y$i,
            (p$j OR q$j) AND q$j AND p$j AS p$i,
            (q$j AND p$j) OR p$j OR q$j AS q$i,
            t$j AND t$j AND t$j AND t$j AS t$i,
            r$j AND r$j AND r$j AND r$j AND r$j AND r$j AND r$j AND r$j AS r$i,
            arrayStringConcat(arrayMap(v -> concat(v, s$j, s$j, s$j, s$j, s$j, s$j, s$j, s$j), [''])) AS s$i,
            d$j + d$j AS d$i,
            e$j + e$j AS e$i
            FROM ($query) $2"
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

steps=$(multiplying_steps "t1" "WHERE rowNumberInAllBlocks() != 0")
echo "-- a condition on a column used many times stays unknown"
check_estimate "$steps" "x12 > 42" "rows BETWEEN 10000 AND 40000"
echo "-- the condition next to it is estimated"
check_estimate "$steps" "x12 > 42 AND b < 1000" "rows BETWEEN 100 AND 400"
echo "-- also next to several costly conditions"
check_estimate "$steps" "d12 > 42 AND e12 > 42 AND d12 != 100 AND e12 != 100 AND b < 1000" "rows BETWEEN 50 AND 200"
echo "-- the same for nested AND and OR"
check_estimate "$steps" "p12" "rows BETWEEN 1 AND 40000"
check_estimate "$steps" "p12 AND b < 1000" "rows BETWEEN 1 AND 400"
echo "-- the same for a lambda that uses a captured column many times"
check_estimate "$steps" "s12 > 'a'" "rows BETWEEN 10000 AND 40000"
check_estimate "$steps" "s12 > 'a' AND b < 1000" "rows BETWEEN 100 AND 400"
echo "-- a condition that is always true passes every row"
check_estimate "$steps" "t12 AND b < 1000" "rows BETWEEN 500 AND 1000"
check_estimate "$steps" "x12 = y12 AND b < 1000" "rows BETWEEN 500 AND 1000"

echo "-- filters that pass every row over another join"
steps=$(multiplying_steps "t1 INNER JOIN t2 USING (k)" "WHERE k = k LIMIT 99999")
check_estimate "$steps" "r12" "rows = 0"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE t1;
    DROP TABLE t2;
"
