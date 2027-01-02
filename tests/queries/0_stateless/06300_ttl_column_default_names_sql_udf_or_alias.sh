#!/usr/bin/env bash
# A column TTL resets an expired value to its DEFAULT, which can pass a SQL UDF by its name to a higher-order function:
# the stored default keeps the name, and the body of the UDF reads a column that no identifier of the default names.
# It can also name an alias of its own, which a column of that name wins over under prefer_column_name_to_alias.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    CREATE FUNCTION ${CLICKHOUSE_DATABASE}_f AS x -> concat(x, q);
    CREATE TABLE t_udf (d Date, k UInt32, q String, w String DEFAULT arrayMap(${CLICKHOUSE_DATABASE}_f, ['u'])[1] TTL d + INTERVAL 1 DAY)
        ENGINE = MergeTree ORDER BY k SETTINGS min_bytes_for_wide_part = '1G', min_rows_for_wide_part = 1000000000;
    INSERT INTO t_udf (d, k, q, w) SELECT if(number % 2 = 0, '2000-01-01', '2100-01-01'), number, toString(number), 'stored' FROM numbers(100);
    OPTIMIZE TABLE t_udf FINAL;
    SELECT 'udf', d < '2050-01-01' AS expired, countIf(w = concat('u', q)), countIf(w = 'stored'), count()
        FROM t_udf GROUP BY expired ORDER BY expired;
    DROP TABLE t_udf;
    DROP FUNCTION ${CLICKHOUSE_DATABASE}_f;
"

# The merge analyzes the default with the server's settings: clickhouse-local applies its command-line settings there.
$CLICKHOUSE_LOCAL --prefer_column_name_to_alias=1 -q "
    CREATE TABLE t_alias (d Date, k UInt32, w String DEFAULT concat(('A' AS _dummy), _dummy) TTL d + INTERVAL 1 DAY)
        ENGINE = MergeTree ORDER BY k SETTINGS min_bytes_for_wide_part = '1G', min_rows_for_wide_part = 1000000000;
    INSERT INTO t_alias (d, k, w) SELECT if(number % 2 = 0, '2000-01-01', '2100-01-01'), number, 'stored' FROM numbers(100);
    OPTIMIZE TABLE t_alias FINAL;
    SELECT 'alias', d < '2050-01-01' AS expired, countIf(w = 'AA'), countIf(w = 'stored'), count()
        FROM t_alias GROUP BY expired ORDER BY expired;
"
