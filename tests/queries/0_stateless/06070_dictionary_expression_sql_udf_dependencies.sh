#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A SQL function that does not use its first argument.
f="${CLICKHOUSE_DATABASE}_second"

$CLICKHOUSE_CLIENT -q "
    CREATE FUNCTION $f AS (x, y) -> y;
    CREATE TABLE src (k UInt64, v String) ENGINE = MergeTree ORDER BY k;
    INSERT INTO src VALUES (1, 'a');
    CREATE DICTIONARY d_udf (k UInt64, v String DEFAULT '' EXPRESSION $f(dictGetString('${CLICKHOUSE_DATABASE}.d_query', 'v', k), v))
        PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'src')) LAYOUT(FLAT()) LIFETIME(0);
    CREATE DICTIONARY d_query (k UInt64, v String)
        PRIMARY KEY k SOURCE(CLICKHOUSE(QUERY 'SELECT k, dictGetString(''${CLICKHOUSE_DATABASE}.d_udf'', ''v'', k) AS v FROM ${CLICKHOUSE_DATABASE}.src'))
        LAYOUT(FLAT()) LIFETIME(0);
    SHOW CREATE DICTIONARY d_udf;
"
# Reads the stored definition, as a server start does.
$CLICKHOUSE_CLIENT -q "ALTER TABLE d_udf MODIFY COMMENT 'c'"
$CLICKHOUSE_CLIENT -q "SELECT comment FROM system.tables WHERE database = currentDatabase() AND name = 'd_udf'"
$CLICKHOUSE_CLIENT -q "SELECT dictGet('d_udf', 'v', toUInt64(1))"

$CLICKHOUSE_CLIENT --param_e='upper(v)' -q "CREATE DICTIONARY d_param (k UInt64, v String DEFAULT '' EXPRESSION {e:String}) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'src')) LAYOUT(FLAT()) LIFETIME(0)"
$CLICKHOUSE_CLIENT -q "SHOW CREATE DICTIONARY d_param"
$CLICKHOUSE_CLIENT -q "SELECT dictGet('d_param', 'v', toUInt64(1))"

$CLICKHOUSE_CLIENT -q "
    DROP DICTIONARY d_param;
    DROP DICTIONARY d_query;
    DROP DICTIONARY d_udf;
    DROP TABLE src;
    DROP FUNCTION $f;
"
