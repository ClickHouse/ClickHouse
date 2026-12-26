#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# With an older `compatibility` the check is off, and `t_sql_tf` would stay behind without the function that it calls.
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --allow_nondeterministic_engine_arguments 0"

# A SQL function is not in a database, so its name has the name of the test database.
F=${CLICKHOUSE_DATABASE}_setting
C=${CLICKHOUSE_DATABASE}_constant_setting
G=${CLICKHOUSE_DATABASE}_composes_setting
R=${CLICKHOUSE_DATABASE}_composes_itself
D=${CLICKHOUSE_DATABASE}_deterministic

$CLICKHOUSE_CLIENT -q "
    CREATE FUNCTION $F AS x -> toString(getSetting(x));
    CREATE FUNCTION $C AS x -> toString(getSetting('max_threads'));
    CREATE FUNCTION $G AS x -> arrayElement(arrayMap((y -> 'max_threads') | $F, [x]), 1);
    CREATE FUNCTION $R AS x -> arrayMap((y -> y) | $R, [x]);
    CREATE FUNCTION $D AS x -> concat(x, 'a');
"

# `f | g` and `arrayMap(f, ...)` call a SQL function `f` by name, also in the body of another SQL function.
$CLICKHOUSE_CLIENT -q "CREATE TABLE t_sql (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', arrayElement(arrayMap((x -> 'max_threads') | $F, [1]), 1)), CSV)" 2>&1 | grep -m1 -o 'calls the non-deterministic function getSetting'
$CLICKHOUSE_CLIENT -q "CREATE TABLE t_sql_nested (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', arrayElement(arrayMap((x -> 1) | $G, [1]), 1)), CSV)" 2>&1 | grep -m1 -o 'calls the non-deterministic function getSetting'
$CLICKHOUSE_CLIENT -q "CREATE TABLE t_sql_reference (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', arrayElement(arrayMap($C, [1]), 1)), CSV)" 2>&1 | grep -m1 -o 'calls the non-deterministic function getSetting'
$CLICKHOUSE_CLIENT -q "CREATE TABLE t_sql_tf AS url(concat('http://127.0.0.1:1/', arrayElement(arrayMap((x -> 'max_threads') | $F, [1]), 1)), CSV, 'x UInt8')" 2>&1 | grep -m1 -o 'calls the non-deterministic function getSetting'

# A function that composes itself is checked once, then the analyzer rejects the recursion.
$CLICKHOUSE_CLIENT -q "CREATE TABLE t_sql_itself (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', toString(arrayMap((y -> y) | $R, [1]))), CSV)" 2>&1 | grep -m1 -o 'Recursive lambda'

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_sql_deterministic (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', arrayElement(arrayMap((x -> 'b') | $D, [1]), 1)), CSV);
    CREATE TABLE t_sql_reference_deterministic (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', arrayElement(arrayMap($D, ['c']), 1)), CSV);
    -- A lambda alias named like a SQL function is what the analyzer calls by that name.
    CREATE TABLE t_sql_shadowed (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', arrayElement(arrayMap((x -> concat(x, 'a')) AS $C, ['d']), 1), arrayElement(arrayMap($C, ['e']), 1)), CSV);
    CREATE TABLE t_sql_shadowed_composition (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', arrayElement(arrayMap((x -> 'f') AS $F, [1]), 1), arrayElement(arrayMap((x -> 'max_threads') | $F, [1]), 1)), CSV);
    CREATE TABLE t_tf_sql_shadowed AS url(concat('http://127.0.0.1:1/', arrayElement(arrayMap((x -> concat(x, 'a')) AS $C, ['g']), 1), arrayElement(arrayMap($C, ['h']), 1)), CSV, 'x UInt8');
    SELECT engine_full FROM system.tables WHERE database = currentDatabase() AND name LIKE 't_sql_%' ORDER BY name;
    DROP TABLE t_sql_deterministic, t_sql_reference_deterministic, t_sql_shadowed, t_sql_shadowed_composition, t_tf_sql_shadowed;
    DROP FUNCTION $F;
    DROP FUNCTION $C;
    DROP FUNCTION $G;
    DROP FUNCTION $R;
    DROP FUNCTION $D;
"
