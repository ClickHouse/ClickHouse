#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An argument of a SQL user defined function is resolved where the function is called, and under `group_by_use_nulls`
# a GROUP BY key is Nullable there. Inside an aggregate function of the body it has to be the key before the aggregation.
# SQL user defined functions are global, so the names contain the database name.
f_sum="${CLICKHOUSE_DATABASE}_sum"
f_both="${CLICKHOUSE_DATABASE}_both"
f_nested="${CLICKHOUSE_DATABASE}_nested"
f_array="${CLICKHOUSE_DATABASE}_array"

$CLICKHOUSE_CLIENT -q "
CREATE FUNCTION ${f_sum} AS x -> sum(x);
CREATE FUNCTION ${f_both} AS x -> (x, sum(x), grouping(x));
CREATE FUNCTION ${f_nested} AS x -> ${f_sum}(x) + 1;
CREATE FUNCTION ${f_array} AS x -> arraySort(groupArray(arrayMap(y -> y + 1, x)));
"

$CLICKHOUSE_CLIENT -q "
SET group_by_use_nulls = 1;

SELECT 'rollup';
SELECT ${f_sum}(number) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
SELECT 'cube';
SELECT ${f_sum}(number) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH CUBE ORDER BY ALL;
SELECT 'grouping sets';
SELECT ${f_sum}(number) AS s, toTypeName(s) FROM numbers(3) GROUP BY GROUPING SETS ((number), ()) ORDER BY ALL;

SELECT 'inside and outside of the aggregate function';
SELECT ${f_both}(number) AS r, toTypeName(r) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'nested';
SELECT ${f_nested}(number) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'higher-order function';
SELECT ${f_array}([number]) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'matcher';
SELECT * APPLY ${f_sum} FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
"

$CLICKHOUSE_CLIENT -q "
DROP FUNCTION ${f_array};
DROP FUNCTION ${f_nested};
DROP FUNCTION ${f_both};
DROP FUNCTION ${f_sum};
"
