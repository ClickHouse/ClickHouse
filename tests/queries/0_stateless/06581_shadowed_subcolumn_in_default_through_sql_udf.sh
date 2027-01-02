#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `DEFAULT` in the structure of a table function reads the same subcolumn through a SQL function as directly: next to a
# `Map` column `a` and a `Tuple` column `a.key_x`, the subcolumn `a.key_x.y` is the element `y` of `a.key_x`.
# The functions are global, so their names have the name of the test database.

F="f_06581_${CLICKHOUSE_DATABASE}"
COLUMNS="a Map(String, UInt64), \`a.key_x\` Tuple(y UInt8)"
OMITTED_COLUMNS="a Map(String, UInt64) DEFAULT map(\\'x.y\\', 13), \`a.key_x\` Tuple(y UInt8) DEFAULT tuple(46)"
SUPPLIED='{"a":{"x.y":11},"a.key_x":{"y":44}}'

$CLICKHOUSE_CLIENT -q "
CREATE FUNCTION ${F}_quoted AS () -> \`a.key_x.y\`;
CREATE FUNCTION ${F}_dotted AS () -> a.key_x.y;
CREATE FUNCTION ${F}_nested AS () -> ${F}_dotted() + 1;
CREATE FUNCTION ${F}_higher_order AS (z) -> z + a.key_x.y;
CREATE FUNCTION ${F}_lambda AS () -> arrayMap(z -> z + a.key_x.y, [1])[1];
CREATE FUNCTION ${F}_alias AS () -> arrayMap((z -> 1) AS \`a.key_x.y\`, [1])[1] + \`a.key_x.y\`;
CREATE FUNCTION ${F}_parameter AS (p) -> p.x + p.y;
CREATE FUNCTION ${F}_column AS () -> b + 1;

SELECT 'direct', d FROM format(JSONEachRow, '${COLUMNS}, d UInt64 DEFAULT a.key_x.y', '${SUPPLIED}');
SELECT 'quoted name', d FROM format(JSONEachRow, '${COLUMNS}, d UInt64 DEFAULT ${F}_quoted()', '${SUPPLIED}');
SELECT 'dotted name', d FROM format(JSONEachRow, '${COLUMNS}, d UInt64 DEFAULT ${F}_dotted()', '${SUPPLIED}');
SELECT 'function in a function', d FROM format(JSONEachRow, '${COLUMNS}, d UInt64 DEFAULT ${F}_nested()', '${SUPPLIED}');
SELECT 'function passed by name', d FROM format(JSONEachRow, '${COLUMNS}, d UInt64 DEFAULT arrayMap(${F}_higher_order, [1])[1]', '${SUPPLIED}');
SELECT 'in a lambda', d FROM format(JSONEachRow, '${COLUMNS}, d UInt64 DEFAULT ${F}_lambda()', '${SUPPLIED}');
SELECT 'callable alias with the name of the subcolumn', d FROM format(JSONEachRow, '${COLUMNS}, d UInt64 DEFAULT ${F}_alias()', '${SUPPLIED}');

SELECT 'omitted columns without a default', d FROM format(JSONEachRow, '${COLUMNS}, d UInt64 DEFAULT ${F}_dotted()', '{}');
SELECT 'omitted in some rows', d, a, \`a.key_x\` FROM format(JSONEachRow, '${OMITTED_COLUMNS}, d UInt64 DEFAULT ${F}_dotted()',
    '${SUPPLIED} {\"a\":{\"x.y\":12}} {\"a.key_x\":{\"y\":45}} {} {\"d\":5}');
SELECT 'the column of the Map reads the default', d, a
FROM format(JSONEachRow, 'a Map(String, UInt64) DEFAULT map(\\'x.y\\', d), \`a.key_x\` Tuple(y UInt8), d UInt64 DEFAULT ${F}_quoted()',
    '{\"a.key_x\":{\"y\":44}} {\"a.key_x\":{\"y\":44},\"d\":7}');

-- The parameter \`p\` is not the column \`p\`, which reads \`c\`.
SELECT 'parameter with the name of a column', c, p
FROM format(JSONEachRow, 't Tuple(x UInt64, y UInt64), c UInt64 DEFAULT ${F}_parameter(t), p Tuple(x UInt64, y UInt64) DEFAULT (c, c)',
    '{\"t\":{\"x\":1,\"y\":2}} {\"t\":{\"x\":6,\"y\":8},\"c\":100}');
SELECT 'column omitted in some rows', d FROM format(JSONEachRow, 'b UInt64 DEFAULT 7, d UInt64 DEFAULT ${F}_column()', '{\"b\":10} {}');

-- A column, an alias and a parameter with the name of a function are not the function, which reads \`b\`.
SELECT 'column with the name of a function', d, b
FROM format(JSONEachRow, '${F}_column UInt64, d UInt64 DEFAULT ${F}_column + 1, b UInt64 DEFAULT d', '{\"${F}_column\":3,\"d\":7} {\"${F}_column\":3}');
SELECT 'alias with the name of a function', d, b
FROM format(JSONEachRow, 'x UInt64, d UInt64 DEFAULT (x AS ${F}_column) + ${F}_column - 2, b UInt64 DEFAULT d', '{\"x\":3,\"d\":7} {\"x\":3}');
SELECT 'parameter with the name of a function', d, b
FROM format(JSONEachRow, 'x UInt64, d UInt64 DEFAULT arrayMap(${F}_column -> ${F}_column + 1, [x])[1], b UInt64 DEFAULT d', '{\"x\":3,\"d\":7} {\"x\":3}');
SELECT 'lambda with the name of a function', d, b
FROM format(JSONEachRow, 'x UInt64, d UInt64 DEFAULT length(arrayMap((z -> z + 1) AS ${F}_column, [x])) + ${F}_column(x) - 1, b UInt64 DEFAULT d', '{\"x\":3,\"d\":7} {\"x\":3}');
SELECT 'alias of a lambda with the name of a function', d, b
FROM format(JSONEachRow, 'x UInt64, d UInt64 DEFAULT length(arrayMap((z -> z + 1) AS f, [x])) + length(arrayMap(f AS ${F}_column, [x])) + ${F}_column(x) - 2, b UInt64 DEFAULT d', '{\"x\":3,\"d\":7} {\"x\":3}');

-- A table keeps a function passed by name.
CREATE TABLE t (id UInt64, a Map(String, UInt64) DEFAULT map('x.y', 13), \`a.key_x\` Tuple(y UInt8) DEFAULT tuple(46),
    d UInt64 DEFAULT arrayMap(${F}_higher_order, [1])[1], e UInt64 DEFAULT a['x.y']) ENGINE = Memory;
INSERT INTO t (id, a, \`a.key_x\`) VALUES (1, map('x.y', 11), tuple(44));
INSERT INTO t (id, \`a.key_x\`) VALUES (2, tuple(44));
INSERT INTO t (id) SELECT 3;
SELECT 'table', id, d, e FROM t ORDER BY id;
DROP TABLE t;

-- \`d\` reads the random \`p\`, both are missing in the part, so \`d\` is not read lazily.
CREATE FUNCTION ${F}_reads_random AS (z) -> z + p.x;
CREATE FUNCTION ${F}_is_random AS (z) -> z + rand64();
CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0;
INSERT INTO t SELECT number FROM numbers(1000);
ALTER TABLE t ADD COLUMN p Tuple(x UInt64) DEFAULT tuple(rand64()), ADD COLUMN d UInt64 DEFAULT arrayMap(${F}_reads_random, [toUInt64(0)])[1],
    ADD COLUMN r UInt64 DEFAULT arrayMap(${F}_is_random, [toUInt64(0)])[1], ADD COLUMN lazy UInt64 DEFAULT id + 1;
SET query_plan_optimize_lazy_materialization = 1, query_plan_max_limit_for_lazy_materialization = 100;
SELECT 'random value', countIf(d = x) FROM (SELECT p.x AS x, d FROM t ORDER BY x LIMIT 20);
SELECT trimLeft(explain) FROM (EXPLAIN actions = 1 SELECT p.x AS x, d, r, lazy FROM t ORDER BY x LIMIT 20) WHERE explain ILIKE '%lazily read columns%';
DROP TABLE t;

DROP FUNCTION ${F}_quoted;
DROP FUNCTION ${F}_dotted;
DROP FUNCTION ${F}_nested;
DROP FUNCTION ${F}_higher_order;
DROP FUNCTION ${F}_lambda;
DROP FUNCTION ${F}_alias;
DROP FUNCTION ${F}_parameter;
DROP FUNCTION ${F}_column;
DROP FUNCTION ${F}_reads_random;
DROP FUNCTION ${F}_is_random;
"

# A default is filled with the settings of the server: the alias in `d` is not the random `p.x`, whatever the query has.
$CLICKHOUSE_LOCAL --prefer_column_name_to_alias=1 -q "
CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0;
INSERT INTO t SELECT number FROM numbers(1000);
ALTER TABLE t ADD COLUMN p Tuple(x UInt64) DEFAULT tuple(rand64()), ADD COLUMN d UInt64 DEFAULT (42 AS \`p.x\`) + \`p.x\`,
    ADD COLUMN lazy UInt64 DEFAULT id + 1;
SELECT 'random value with a setting of the server', countIf(d = x + 42) FROM (SELECT p.x AS x, d FROM t ORDER BY x LIMIT 20)
SETTINGS prefer_column_name_to_alias = 0, query_plan_optimize_lazy_materialization = 1, query_plan_max_limit_for_lazy_materialization = 100;
SELECT trimLeft(explain) FROM (EXPLAIN actions = 1 SELECT p.x AS x, d, lazy FROM t ORDER BY x LIMIT 20) WHERE explain ILIKE '%lazily read columns%'
SETTINGS prefer_column_name_to_alias = 0, query_plan_optimize_lazy_materialization = 1, query_plan_max_limit_for_lazy_materialization = 100;
"
