#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# With `group_by_use_nulls`, the matchers of the projection are expanded before `GROUP BY`, and the rest is resolved after it.
# The SQL user defined functions are global, so their names are made unique for the database of the test.
WIN_UDF="win_udf_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT --multiquery <<SQL
SET enable_analyzer = 1;

SELECT '-- a deeply nested body that does not use its input does not consume a nullable-only intermediate';
SELECT * APPLY (x -> getSubcolumn(x, 'null')) APPLY (x -> abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(0))))))))))))))))))))))))))))))))) APPLY sum
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SELECT * APPLY (x -> getSubcolumn(x, 'null')) APPLY (x -> abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(0)))))))))))))))))))))))))))))))))) APPLY sum
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SELECT '-- ... while a deeply nested body that uses it still does';
SELECT * APPLY (x -> getSubcolumn(x, 'null')) APPLY (x -> abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(x)))))))))))))))))))))))))))))))))) APPLY sum
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL SETTINGS group_by_use_nulls = 1; -- { serverError ILLEGAL_COLUMN }

SELECT '-- an untuple before the positional key with prefer_column_name_to_alias and no competing column';
WITH tuple(getSubcolumn(c, 'null')) AS v
SELECT untuple(v), c FROM (SELECT number AS c FROM numbers(3)) GROUP BY 2 WITH ROLLUP ORDER BY ALL
SETTINGS group_by_use_nulls = 1, prefer_column_name_to_alias = 1;

SELECT '-- a REPLACE inside an APPLY lambda does not rewrite GROUP BY';
SELECT t.* APPLY (x -> getSubcolumn(x, 'null')), t.* APPLY (x -> identity(COLUMNS('c') REPLACE (1 AS c)))
FROM (SELECT number AS c FROM numbers(3)) AS t GROUP BY c WITH ROLLUP ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SQL

echo '-- a bare SQL user defined function passed to arrayMap keeps the named window as of the projection'
$CLICKHOUSE_CLIENT --multiquery <<SQL
SET enable_analyzer = 1;
DROP FUNCTION IF EXISTS ${WIN_UDF};
CREATE FUNCTION ${WIN_UDF} AS x -> count() OVER w;
SELECT t.c, arrayMap(${WIN_UDF}, [1]) AS cnt, max(* REPLACE (intDiv(c, 2) AS c))
FROM (SELECT number AS c FROM numbers(4)) AS t GROUP BY GROUPING SETS ((t.c)) WINDOW w AS (PARTITION BY c) ORDER BY ALL
SETTINGS group_by_use_nulls = 1;
SELECT t.c, arrayMap(${WIN_UDF}, [1]) AS cnt, max(* REPLACE (intDiv(c, 2) AS c))
FROM (SELECT number AS c FROM numbers(4)) AS t GROUP BY GROUPING SETS ((t.c)) WINDOW w AS (PARTITION BY c) ORDER BY ALL
SETTINGS group_by_use_nulls = 0;
DROP FUNCTION ${WIN_UDF};
SQL
