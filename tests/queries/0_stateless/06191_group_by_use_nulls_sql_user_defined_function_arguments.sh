#!/usr/bin/env bash

# With `group_by_use_nulls`, an argument of a lambda that the body uses before the aggregation is resolved again, as it is
# before the aggregation. This covers a SQL user defined function: as the lambda itself, whose arguments are expanded from
# `untuple`, and as an element of `untuple`. SQL user defined functions are global, so their names include the database
# name of the test, to let several copies of the test run at the same time.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

F="f_${CLICKHOUSE_DATABASE}"
IDENTITY="identity_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
SET enable_analyzer = 1;
SET group_by_use_nulls = 1;

DROP FUNCTION IF EXISTS ${F};
DROP FUNCTION IF EXISTS ${IDENTITY};
CREATE FUNCTION ${F} AS (x, y) -> sum(x) + y;
CREATE FUNCTION ${IDENTITY} AS x -> x;

SELECT 'a SQL user defined function as the lambda';
SELECT ${F}(untuple((number, toUInt64(if(isNullable(number), '1', 'invalid'))))) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'a call of a SQL user defined function as an element of untuple';
WITH ((x, y) -> sum(x) + y) AS f
SELECT f(untuple((${IDENTITY}(number), toUInt64(if(isNullable(number), '1', 'invalid'))))) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH ((x, y) -> sum(x) + y) AS f
SELECT f(untuple((${IDENTITY}(number), toUInt64(if(isNullable(number), '1', 'invalid'))))) AS r
FROM numbers(3) GROUP BY GROUPING SETS ((number), ()) ORDER BY ALL SETTINGS enable_identifier_resolve_cache = 0;

DROP FUNCTION ${F};
DROP FUNCTION ${IDENTITY};
"
