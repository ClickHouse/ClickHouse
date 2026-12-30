-- A `DEFAULT`, `MATERIALIZED` or `TTL` default expression that reads a subcolumn takes it from the column that the table
-- gives the name, also when that column is supplied: next to a `Map` column `a` and a `Tuple` column `a.key_x`, the
-- subcolumn `a.key_x.y` is the element `y` of `a.key_x`, not the value of the key `x.y` of `a`.

SELECT '-- a stored column, the element has another type than the values of the Map';
DROP TABLE IF EXISTS t_shadow_stored;
CREATE TABLE t_shadow_stored
(
    id UInt64,
    a Map(String, UInt64),
    `a.key_x` Tuple(y UInt8),
    d UInt64 DEFAULT `a.key_x.y`,
    m UInt64 MATERIALIZED `a.key_x.y`
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_stored (id, a, `a.key_x`) VALUES (1, map('x.y', 11), tuple(44));
INSERT INTO t_shadow_stored (id, a, `a.key_x`) SELECT 2, map('x.y', 12), tuple(45);
SELECT id, a, `a.key_x`, d, m FROM t_shadow_stored ORDER BY id;
DROP TABLE t_shadow_stored;

SELECT '-- an EPHEMERAL column, the element has another type than the values of the Map';
DROP TABLE IF EXISTS t_shadow_ephemeral_narrow;
CREATE TABLE t_shadow_ephemeral_narrow
(
    id UInt64,
    a Map(String, UInt64),
    `a.key_x` Tuple(y UInt8) EPHEMERAL,
    d UInt64 DEFAULT `a.key_x.y`
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_ephemeral_narrow (id, a, `a.key_x`) VALUES (1, map('x.y', 11), tuple(44));
INSERT INTO t_shadow_ephemeral_narrow (id, a, `a.key_x`) SELECT 2, map('x.y', 12), tuple(45);
SELECT id, a, d FROM t_shadow_ephemeral_narrow ORDER BY id;
DROP TABLE t_shadow_ephemeral_narrow;

SELECT '-- an EPHEMERAL column, the inserted column is Nullable';
DROP TABLE IF EXISTS t_shadow_ephemeral_nullable;
CREATE TABLE t_shadow_ephemeral_nullable
(
    id UInt64,
    a Map(String, UInt64),
    `a.key_x` Tuple(y UInt64) EPHEMERAL,
    d UInt64 DEFAULT `a.key_x.y`,
    m UInt64 MATERIALIZED `a.key_x.y`
)
ENGINE = MergeTree ORDER BY id;
-- A scalar subquery of a `Tuple` is `Nullable`: `insert_null_as_default` makes the inserted `a.key_x` `Nullable` too.
INSERT INTO t_shadow_ephemeral_nullable (id, a, `a.key_x`) SELECT 1, map('x.y', 11), (SELECT tuple(44));
SELECT id, a, d, m FROM t_shadow_ephemeral_nullable ORDER BY id;
DROP TABLE t_shadow_ephemeral_nullable;

SELECT '-- a stored column next to a JSON column, the inserted column is Nullable';
DROP TABLE IF EXISTS t_shadow_json_nullable;
CREATE TABLE t_shadow_json_nullable
(
    id UInt64,
    a JSON,
    `a.x` Tuple(y UInt64),
    d UInt64 DEFAULT toUInt64(`a.x.y`),
    m UInt64 MATERIALIZED toUInt64(`a.x.y`)
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_json_nullable (id, a, `a.x`) SELECT 1, '{"x" : {"y" : 11}}', (SELECT tuple(88));
INSERT INTO t_shadow_json_nullable (id, a, `a.x`) SELECT 2, '{"x" : {"y" : 12}}', (SELECT tuple(99) FROM numbers(0));
SELECT id, `a.x.y`, d, m FROM t_shadow_json_nullable ORDER BY id;
DROP TABLE t_shadow_json_nullable;

SELECT '-- the value of an expired column TTL';
DROP TABLE IF EXISTS t_shadow_ttl;
CREATE TABLE t_shadow_ttl
(
    id UInt64,
    a Map(String, UInt64),
    `a.key_x` Tuple(y UInt64),
    d UInt64 DEFAULT `a.key_x.y` TTL if(id = 1, toDateTime('2000-01-01'), toDateTime('2100-01-01'))
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_ttl VALUES (1, map('x.y', 11), tuple(44), 100), (2, map('x.y', 12), tuple(45), 200);
OPTIMIZE TABLE t_shadow_ttl FINAL;
SELECT id, a, d FROM t_shadow_ttl ORDER BY id;
DROP TABLE t_shadow_ttl;

SELECT '-- an alias with the name of the supplied column';
DROP TABLE IF EXISTS t_shadow_alias;
CREATE TABLE t_shadow_alias
(
    id UInt64,
    p Array(UInt64),
    t Tuple(x UInt64),
    d UInt64 DEFAULT length([1, 2, 3] AS p) + `p.size0` * 10,
    m UInt64 MATERIALIZED tupleElement((1, 2) AS t, 1) + `t.x` * 10
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_alias (id, p, t) VALUES (1, [7], tuple(8));
SELECT id, d, m FROM t_shadow_alias ORDER BY id;
DROP TABLE t_shadow_alias;

SELECT '-- an alias with the name of the supplied column in another default';
DROP TABLE IF EXISTS t_shadow_alias_sibling;
CREATE TABLE t_shadow_alias_sibling
(
    id UInt64,
    p Array(UInt64),
    d1 UInt64 DEFAULT length([1, 2, 3] AS p),
    d2 UInt64 DEFAULT `p.size0`
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_alias_sibling (id, p) VALUES (1, [7]);
SELECT id, d1, d2 FROM t_shadow_alias_sibling ORDER BY id;
DROP TABLE t_shadow_alias_sibling;

SELECT '-- a lambda with the alias getSubcolumn in another default';
DROP TABLE IF EXISTS t_shadow_alias_function;
CREATE TABLE t_shadow_alias_function
(
    id UInt64,
    a Map(String, UInt64),
    `a.key_x` Tuple(y UInt64),
    d1 UInt64 DEFAULT arrayMap(((x, y) -> 42) AS getSubcolumn, [1], [2])[1],
    d2 UInt64 DEFAULT `a.key_x.y`
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_alias_function (id, a, `a.key_x`) VALUES (1, map('x.y', 11), tuple(44));
SELECT id, d1, d2 FROM t_shadow_alias_function ORDER BY id;
DROP TABLE t_shadow_alias_function;

SELECT '-- a lambda with the alias getSubcolumn and a reading of a subcolumn in one default, calls of getSubcolumn in others';
DROP TABLE IF EXISTS t_shadow_alias_function_call;
CREATE TABLE t_shadow_alias_function_call
(
    id UInt64,
    p Array(UInt64),
    d1 UInt64 DEFAULT arrayMap(((x, y) -> 42) AS getSubcolumn, [1], [2])[1] + `p.size0`,
    d2 UInt64 DEFAULT getSubcolumn(p, 'size0'),
    d3 Array(UInt64) DEFAULT arrayMap(getSubcolumn, [1], [2])
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_alias_function_call (id, p) VALUES (1, [7]);
SELECT id, d1, d2, d3 FROM t_shadow_alias_function_call ORDER BY id;
DROP TABLE t_shadow_alias_function_call;

SELECT '-- a lambda with the alias getSubcolumn and a column getSubcolumn';
DROP TABLE IF EXISTS t_shadow_column_function_name;
CREATE TABLE t_shadow_column_function_name
(
    id UInt64,
    p Array(UInt64),
    `getSubcolumn` UInt64,
    d1 UInt64 DEFAULT arrayMap(((x, y) -> 42) AS getSubcolumn, [1], [2])[1],
    d2 UInt64 DEFAULT `p.size0` + `getSubcolumn`
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_column_function_name (id, p, `getSubcolumn`) VALUES (1, [7], 10);
SELECT id, d1, d2 FROM t_shadow_column_function_name ORDER BY id;
DROP TABLE t_shadow_column_function_name;

SELECT '-- a lambda with the alias getSubcolumn and a column with the name it is renamed to';
DROP TABLE IF EXISTS t_shadow_column_renamed_alias;
CREATE TABLE t_shadow_column_renamed_alias
(
    id UInt64,
    p Array(UInt64),
    `__alias_getSubcolumn` UInt64,
    d UInt64 DEFAULT arrayMap(((x, y) -> 42) AS getSubcolumn, [1], [2])[1] + arrayMap(getSubcolumn, [1], [2])[1] + `p.size0`
)
ENGINE = MergeTree ORDER BY id;
SET prefer_column_name_to_alias = 0;
INSERT INTO t_shadow_column_renamed_alias (id, p, `__alias_getSubcolumn`) VALUES (1, [7], 10);
SET prefer_column_name_to_alias = 1;
INSERT INTO t_shadow_column_renamed_alias (id, p, `__alias_getSubcolumn`) VALUES (2, [7], 10);
SET prefer_column_name_to_alias = 0;
SELECT id, d FROM t_shadow_column_renamed_alias ORDER BY id;
DROP TABLE t_shadow_column_renamed_alias;

SELECT '-- a lambda with the alias getSubcolumn in the body of another lambda and a column with the name it is renamed to';
DROP TABLE IF EXISTS t_shadow_column_renamed_lambda_alias;
CREATE TABLE t_shadow_column_renamed_lambda_alias
(
    id UInt64,
    p Array(UInt64),
    `__lambda_parameter_getSubcolumn` UInt64,
    d UInt64 DEFAULT arrayMap(z -> (arrayMap(((u, v) -> 42) AS getSubcolumn, [1], [2])[1] + arrayMap(getSubcolumn, [1], [2])[1] + `p.size0`), [1])[1]
)
ENGINE = MergeTree ORDER BY id;
SET prefer_column_name_to_alias = 0;
INSERT INTO t_shadow_column_renamed_lambda_alias (id, p, `__lambda_parameter_getSubcolumn`) VALUES (1, [7], 10);
SET prefer_column_name_to_alias = 1;
INSERT INTO t_shadow_column_renamed_lambda_alias (id, p, `__lambda_parameter_getSubcolumn`) VALUES (2, [7], 10);
SET prefer_column_name_to_alias = 0;
SELECT id, d FROM t_shadow_column_renamed_lambda_alias ORDER BY id;
DROP TABLE t_shadow_column_renamed_lambda_alias;

SELECT '-- a lambda with the alias getSubcolumn in the body of another lambda and a column getSubcolumn';
DROP TABLE IF EXISTS t_shadow_column_lambda_alias;
CREATE TABLE t_shadow_column_lambda_alias
(
    id UInt64,
    p Array(UInt64),
    `getSubcolumn` UInt64,
    d UInt64 DEFAULT arrayMap(z -> arrayMap(((u, v) -> 42) AS getSubcolumn, [1], [2])[1] + getSubcolumn + `p.size0`, [1])[1]
)
ENGINE = MergeTree ORDER BY id;
SET prefer_column_name_to_alias = 0;
INSERT INTO t_shadow_column_lambda_alias (id, p, `getSubcolumn`) VALUES (1, [7], 10);
SET prefer_column_name_to_alias = 1;
INSERT INTO t_shadow_column_lambda_alias (id, p, `getSubcolumn`) VALUES (2, [7], 10);
SET prefer_column_name_to_alias = 0;
SELECT id, d FROM t_shadow_column_lambda_alias ORDER BY id;
DROP TABLE t_shadow_column_lambda_alias;

SELECT '-- a lambda with the alias getSubcolumn in the body of a lambda with the parameter getSubcolumn';
DROP TABLE IF EXISTS t_shadow_parameter_lambda_alias;
CREATE TABLE t_shadow_parameter_lambda_alias
(
    id UInt64,
    p Array(UInt64),
    d UInt64 DEFAULT arrayMap(getSubcolumn -> arrayMap(z -> arrayMap(((u, v) -> 42) AS getSubcolumn, [1], [2])[1] + getSubcolumn + `p.size0`, [1])[1], [5])[1]
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_parameter_lambda_alias (id, p) VALUES (1, [7]);
SELECT id, d FROM t_shadow_parameter_lambda_alias ORDER BY id;
DROP TABLE t_shadow_parameter_lambda_alias;

SELECT '-- a lambda with the alias getSubcolumn and an alias getSubcolumn of a value around it';
DROP TABLE IF EXISTS t_shadow_value_alias_lambda_alias;
CREATE TABLE t_shadow_value_alias_lambda_alias
(
    id UInt64,
    p Array(UInt64),
    d UInt64 DEFAULT (5 AS getSubcolumn) + arrayMap(z -> arrayMap(((u, v) -> 42) AS getSubcolumn, [1], [2])[1] + getSubcolumn + `p.size0`, [1])[1]
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_value_alias_lambda_alias (id, p) VALUES (1, [7]);
SELECT id, d FROM t_shadow_value_alias_lambda_alias ORDER BY id;
DROP TABLE t_shadow_value_alias_lambda_alias;

SELECT '-- a lambda with the alias of the name of the column in the body of another lambda';
DROP TABLE IF EXISTS t_shadow_column_name_lambda_alias;
CREATE TABLE t_shadow_column_name_lambda_alias
(
    id UInt64,
    p Array(UInt64),
    d UInt64 DEFAULT arrayMap(z -> arrayMap((u -> 1) AS p, [1])[1] + length(p) + `p.size0`, [1])[1]
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_column_name_lambda_alias (id, p) VALUES (1, [7]);
SELECT id, d FROM t_shadow_column_name_lambda_alias ORDER BY id;
DROP TABLE t_shadow_column_name_lambda_alias;

SELECT '-- an alias getSubcolumn of a callable identifier in the body of another lambda and a column getSubcolumn';
DROP TABLE IF EXISTS t_shadow_column_identifier_alias;
CREATE TABLE t_shadow_column_identifier_alias
(
    id UInt64,
    p Array(UInt64),
    `getSubcolumn` UInt64,
    d UInt64 DEFAULT arrayMap(z -> arrayMap(((u, v) -> 42) AS f, [1], [2])[1] + arrayMap(f AS getSubcolumn, [1], [2])[1] + getSubcolumn + `p.size0`, [1])[1]
)
ENGINE = MergeTree ORDER BY id;
SET prefer_column_name_to_alias = 0;
INSERT INTO t_shadow_column_identifier_alias (id, p, `getSubcolumn`) VALUES (1, [7], 5);
SET prefer_column_name_to_alias = 1;
INSERT INTO t_shadow_column_identifier_alias (id, p, `getSubcolumn`) VALUES (2, [7], 5);
SET prefer_column_name_to_alias = 0;
SELECT id, d FROM t_shadow_column_identifier_alias ORDER BY id;
DROP TABLE t_shadow_column_identifier_alias;

SELECT '-- a lambda parameter with the name of the supplied column qualified with the alias of the table';
DROP TABLE IF EXISTS t_shadow_qualified_parameter;
CREATE TABLE t_shadow_qualified_parameter
(
    id UInt64,
    p Array(UInt64),
    d UInt64 DEFAULT arrayMap(`__columns.p` -> `p.size0`, [[1, 2, 3]])[1]
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_qualified_parameter (id, p) VALUES (1, [7]);
SELECT id, p, d FROM t_shadow_qualified_parameter ORDER BY id;
DROP TABLE t_shadow_qualified_parameter;

SELECT '-- an alias getSubcolumn in the body of a lambda of a callable alias of another default';
DROP TABLE IF EXISTS t_shadow_sibling_callable;
CREATE TABLE t_shadow_sibling_callable
(
    id UInt64,
    p Array(UInt64),
    q Array(UInt64) DEFAULT [7, 8],
    d1 UInt64 DEFAULT arrayMap(((u, v) -> 42) AS f, [1], [2])[1],
    d2 UInt64 DEFAULT arrayMap(z -> arrayMap(f AS getSubcolumn, [1], [2])[1] + `p.size0`, [1])[1],
    d3 UInt64 DEFAULT arrayMap(z -> arrayMap(f AS getSubcolumn, [1], [2])[1] + `q.size0`, [1])[1]
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_sibling_callable (id, p) VALUES (1, [7]);
SELECT id, d1, d2, d3 FROM t_shadow_sibling_callable ORDER BY id;
DROP TABLE t_shadow_sibling_callable;

SELECT '-- a callable alias getSubcolumn of a column read as a value in the scope of a parameter getSubcolumn';
-- As a value, `getSubcolumn` in the inner lambda is the column `f` through the alias, not the parameter of the outer
-- lambda. The rewrite renames only the alias, so it refuses instead of reading the parameter.
DROP TABLE IF EXISTS t_shadow_dual_alias;
CREATE TABLE t_shadow_dual_alias
(
    p Array(UInt64),
    f UInt64,
    d UInt64 DEFAULT arrayMap(getSubcolumn ->
        arrayMap(z -> arrayMap((u -> 42) AS f, [1])[1] + (f AS getSubcolumn) + getSubcolumn + `p.size0`, [1])[1], [5])[1],
    e UInt64 DEFAULT arrayMap(getSubcolumn ->
        arrayMap(z -> arrayMap((u -> 42) AS f, [1])[1] + (f AS getSubcolumn) + `p.size0`, [1])[1], [5])[1]
)
ENGINE = Memory;
INSERT INTO t_shadow_dual_alias (p, f) VALUES ([7], 10); -- { serverError NOT_IMPLEMENTED }
INSERT INTO t_shadow_dual_alias (p, f, d) VALUES ([7], 10, 0);
SELECT p, f, d, e FROM t_shadow_dual_alias;
DROP TABLE t_shadow_dual_alias;
