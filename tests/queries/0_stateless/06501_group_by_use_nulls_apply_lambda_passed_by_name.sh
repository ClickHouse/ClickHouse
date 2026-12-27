#!/usr/bin/env bash

# With `group_by_use_nulls`, a column transformer `APPLY` with a lambda that uses its argument must be applied
# to the column before the aggregation. The argument can be used by a lambda passed by its name, which is an argument
# of an enclosing lambda or a SQL user defined function. SQL user defined functions are global, so their names include
# the database name of the test, to let several copies of the test run at the same time.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

F="f_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
SET enable_analyzer = 1;
SET group_by_use_nulls = 1;

DROP FUNCTION IF EXISTS ${F};
CREATE FUNCTION ${F} AS y -> x;

SELECT 'an argument of an enclosing lambda';
WITH (h -> (* APPLY (x -> arrayMap(h, [toUInt64(1)])[1]) APPLY sum)) AS g
SELECT g(y -> x) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (h -> (* APPLY (x -> arrayMap(h, [toUInt64(1)])[1]) APPLY sum)) AS g
SELECT g(y -> x) FROM numbers(3) GROUP BY number WITH CUBE ORDER BY ALL;
WITH (h -> (* APPLY (x -> arrayMap(h, [toUInt64(1)])[1]) APPLY sum)) AS g
SELECT g(y -> x) FROM numbers(3) GROUP BY GROUPING SETS ((number), ()) ORDER BY ALL SETTINGS enable_identifier_resolve_cache = 0;

SELECT 'a SQL user defined function';
SELECT * APPLY (x -> arrayMap(${F}, [toUInt64(1)])[1]) APPLY sum FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

DROP FUNCTION ${F};
"
