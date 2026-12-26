#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A SQL function that does not use its first argument.
f="${CLICKHOUSE_DATABASE}_second"
# A SQL function that returns a string literal.
c="${CLICKHOUSE_DATABASE}_constant"
# A SQL function that reads a dictionary.
g="${CLICKHOUSE_DATABASE}_get"

$CLICKHOUSE_CLIENT -q "
    CREATE FUNCTION $f AS (x, y) -> y;
    CREATE FUNCTION $c AS x -> 'v';
    CREATE TABLE src (k UInt64, v String) ENGINE = MergeTree ORDER BY k;
    INSERT INTO src VALUES (1, 'a');
    CREATE DICTIONARY d_udf (k UInt64, v String DEFAULT '' EXPRESSION $f(dictGetString('${CLICKHOUSE_DATABASE}.d_query', 'v', k), v))
        PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'src')) LAYOUT(FLAT()) LIFETIME(0);
    SHOW CREATE DICTIONARY d_udf;
"
# The stored d_udf depends on d_query, so d_query cannot depend on d_udf.
$CLICKHOUSE_CLIENT -q "
    CREATE DICTIONARY d_query (k UInt64, v String)
        PRIMARY KEY k SOURCE(CLICKHOUSE(QUERY 'SELECT k, dictGetString(''${CLICKHOUSE_DATABASE}.d_udf'', ''v'', k) AS v FROM ${CLICKHOUSE_DATABASE}.src'))
        LAYOUT(FLAT()) LIFETIME(0)
" 2>&1 | grep -o -m1 'INFINITE_LOOP'
# Reads the stored definition, as a server start does.
$CLICKHOUSE_CLIENT -q "ALTER TABLE d_udf MODIFY COMMENT 'c'"
$CLICKHOUSE_CLIENT -q "SELECT comment FROM system.tables WHERE database = currentDatabase() AND name = 'd_udf'"
$CLICKHOUSE_CLIENT -q "SELECT dictGet('d_udf', 'v', toUInt64(1))"

# A string literal in EXPRESSION is SQL text, a function that returns one is not.
$CLICKHOUSE_CLIENT -q "CREATE DICTIONARY d_const (k UInt64, v String EXPRESSION $c(v)) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'src')) LAYOUT(FLAT()) LIFETIME(0)"
$CLICKHOUSE_CLIENT -q "SELECT dictGet('d_const', 'v', toUInt64(1))"

# A call below the root of EXPRESSION is replaced by the body, so d_nested depends on d_cycle and d_cycle cannot depend on d_nested.
$CLICKHOUSE_CLIENT -q "CREATE FUNCTION $g AS k -> dictGetString('${CLICKHOUSE_DATABASE}.d_cycle', 'v', k)"
$CLICKHOUSE_CLIENT -q "CREATE DICTIONARY d_nested (k UInt64, v String EXPRESSION concat($g(k), '!')) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'src')) LAYOUT(FLAT()) LIFETIME(0)"
$CLICKHOUSE_CLIENT -q "SHOW CREATE DICTIONARY d_nested"
$CLICKHOUSE_CLIENT -q "SELECT arraySort(loading_dependencies_table) FROM system.tables WHERE database = currentDatabase() AND name = 'd_nested'"
$CLICKHOUSE_CLIENT -q "
    CREATE DICTIONARY d_cycle (k UInt64, v String)
        PRIMARY KEY k SOURCE(CLICKHOUSE(QUERY 'SELECT k, dictGetString(''${CLICKHOUSE_DATABASE}.d_nested'', ''v'', k) AS v FROM ${CLICKHOUSE_DATABASE}.src'))
        LAYOUT(FLAT()) LIFETIME(0)
" 2>&1 | grep -o -m1 'INFINITE_LOOP'
# A string literal below the root is not SQL text.
$CLICKHOUSE_CLIENT -q "CREATE DICTIONARY d_const_nested (k UInt64, v String EXPRESSION concat($c(v), '!')) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'src')) LAYOUT(FLAT()) LIFETIME(0)"
$CLICKHOUSE_CLIENT -q "SELECT dictGet('d_const_nested', 'v', toUInt64(1))"
# The stored body does not follow a new definition of the function.
$CLICKHOUSE_CLIENT -q "CREATE OR REPLACE FUNCTION $c AS x -> 'w'"
$CLICKHOUSE_CLIENT -q "SYSTEM RELOAD DICTIONARY d_const_nested"
$CLICKHOUSE_CLIENT -q "SELECT dictGet('d_const_nested', 'v', toUInt64(1))"
$CLICKHOUSE_CLIENT -q "
    DROP DICTIONARY d_const_nested;
    DROP DICTIONARY IF EXISTS d_cycle;
    DROP DICTIONARY d_nested;
    DROP FUNCTION $g;
"

$CLICKHOUSE_CLIENT -q "
    DROP DICTIONARY d_const;
    DROP DICTIONARY IF EXISTS d_query;
    DROP DICTIONARY d_udf;
    DROP TABLE src;
    DROP FUNCTION $c;
    DROP FUNCTION $f;
"
