#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# With `group_by_use_nulls`, the matchers of the projection are expanded before `GROUP BY`, and the rest is resolved after it.
# The SQL user defined functions are global, so their names are made unique for the database of the test.
WIN_UDF="win_udf_${CLICKHOUSE_DATABASE}"
KEY_UDF="key_udf_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT --multiquery <<SQL
SET enable_analyzer = 1;

SELECT '-- a window function in the body of a lambda argument does not see the REPLACE of a later matcher';
WITH (() -> count() OVER w) AS f
SELECT t.c, arrayMap(x -> f(), [1]) AS cnt, max(* REPLACE (intDiv(c, 2) AS c))
FROM (SELECT number AS c FROM numbers(4)) AS t
GROUP BY t.c WITH ROLLUP
WINDOW w AS (PARTITION BY c)
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

SELECT t.c, arrayMap(x -> count() OVER w, [1]) AS cnt, max(* REPLACE (intDiv(c, 2) AS c))
FROM (SELECT number AS c FROM numbers(4)) AS t
GROUP BY t.c WITH ROLLUP
WINDOW w AS (PARTITION BY c)
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

SELECT '-- the same for a SQL user defined function';
CREATE FUNCTION ${WIN_UDF} AS () -> count() OVER w;
SELECT t.c, ${WIN_UDF}() AS cnt, max(* REPLACE (intDiv(c, 2) AS c))
FROM (SELECT number AS c FROM numbers(4)) AS t
GROUP BY t.c WITH ROLLUP
WINDOW w AS (PARTITION BY c)
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;
DROP FUNCTION ${WIN_UDF};

SELECT '-- a condition calling a SQL user defined function over a GROUP BY key is not folded before GROUP BY';
CREATE FUNCTION ${KEY_UDF} AS () -> getSubcolumn(number, 'null');
SELECT if(${KEY_UDF}(), 7, 8)
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;
DROP FUNCTION ${KEY_UDF};

SELECT '-- a lambda named untuple produces a single column for the positional arguments';
WITH (x -> x) AS untuple
SELECT untuple(tuple(sum(c), sum(c))), count(), c % 2
FROM (SELECT number AS c FROM numbers(3))
GROUP BY 3 WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;
SQL
