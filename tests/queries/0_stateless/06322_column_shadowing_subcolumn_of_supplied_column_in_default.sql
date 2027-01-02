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

SELECT '-- an EPHEMERAL column, the element is LowCardinality';
SET allow_suspicious_low_cardinality_types = 1;
DROP TABLE IF EXISTS t_shadow_ephemeral_low_cardinality;
CREATE TABLE t_shadow_ephemeral_low_cardinality
(
    id UInt64,
    a Map(String, UInt64),
    `a.key_x` Tuple(y LowCardinality(UInt64)) EPHEMERAL,
    d UInt64 DEFAULT `a.key_x.y`
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_ephemeral_low_cardinality (id, a, `a.key_x`) VALUES (1, map('x.y', 11), tuple(44));
SELECT id, a, d FROM t_shadow_ephemeral_low_cardinality ORDER BY id;
DROP TABLE t_shadow_ephemeral_low_cardinality;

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

SELECT '-- a column that the part lacks, without a default';
DROP TABLE IF EXISTS t_shadow_alter;
CREATE TABLE t_shadow_alter (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_alter VALUES (1);
ALTER TABLE t_shadow_alter ADD COLUMN t Tuple(x UInt64), ADD COLUMN d UInt64 DEFAULT t.x + 1;
SELECT d FROM t_shadow_alter;
SELECT t, d FROM t_shadow_alter;
DROP TABLE t_shadow_alter;

SELECT '-- defaults that read each other through a subcolumn';
DROP TABLE IF EXISTS t_shadow_cycle;
CREATE TABLE t_shadow_cycle
(
    id UInt64,
    a Map(String, UInt64),
    `a.key_x` Tuple(y UInt64) DEFAULT tuple(d),
    d UInt64 DEFAULT `a.key_x.y`
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_cycle (id, a) VALUES (1, map('x.y', 11)); -- { serverError UNKNOWN_IDENTIFIER }
INSERT INTO t_shadow_cycle (id, a, d) VALUES (2, map('x.y', 11), 44);
SELECT id, `a.key_x`, d FROM t_shadow_cycle ORDER BY id;
DROP TABLE t_shadow_cycle;

-- The aliases and the parameters of lambdas in the defaults have the names of the read column and of the functions and
-- the columns that the calculation adds. The subcolumns of the supplied `p` and of the calculated `q` do not depend on them.
SELECT '-- the same names in the defaults';
DROP TABLE IF EXISTS t_shadow_names;
CREATE TABLE t_shadow_names
(
    id UInt64,
    p Array(UInt64),
    q Array(UInt64) DEFAULT [7],
    `__subcolumn_0` UInt64,
    value_alias UInt64 DEFAULT length([1, 2, 3] AS p) * 10 + `p.size0`,
    value_alias_in_another_default UInt64 DEFAULT `p.size0`,
    callable_alias UInt64 DEFAULT arrayMap(((x, y) -> 42) AS getSubcolumn, [1], [2])[1] + `p.size0` + `q.size0`,
    call_in_another_default UInt64 DEFAULT getSubcolumn(1, 2) + `p.size0`,
    parameter UInt64 DEFAULT arrayMap((p, q, `getSubcolumn`, `__subcolumn_1`) -> p + q + `getSubcolumn` + `__subcolumn_1` + `p.size0` + `q.size0`,
        [100], [200], [300], [400])[1] + `__subcolumn_0`
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_names (id, p, `__subcolumn_0`) VALUES (1, [7], 1000);
SELECT * FROM t_shadow_names ORDER BY id FORMAT Vertical;
DROP TABLE t_shadow_names;

SELECT '-- the alias getSubcolumn of an identifier that is a lambda and a column, in a lambda with the parameter getSubcolumn';
DROP TABLE IF EXISTS t_shadow_dual_alias;
CREATE TABLE t_shadow_dual_alias
(
    id UInt64,
    p Array(UInt64) DEFAULT [7],
    f UInt64,
    g Tuple(x UInt64),
    direct UInt64 DEFAULT arrayMap(getSubcolumn -> arrayMap(z -> arrayMap((u -> 42) AS f, [1])[1]
        + (f AS getSubcolumn) + getSubcolumn + `p.size0`, [1])[1], [5])[1],
    chain UInt64 DEFAULT arrayMap(getSubcolumn -> arrayMap(z -> arrayMap((u -> 42) AS f, [1])[1]
        + (f AS h) + (h AS getSubcolumn) + getSubcolumn + `p.size0`, [1])[1], [5])[1],
    compound UInt64 DEFAULT arrayMap(getSubcolumn -> arrayMap(z -> arrayMap((u -> 42) AS g, [1])[1]
        + tupleElement(g AS getSubcolumn, 'x') + getSubcolumn.x + `p.size0`, [1])[1], [CAST(tuple(5), 'Tuple(x UInt64)')])[1]
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_dual_alias (id, p, f, g) VALUES (1, [7], 10, tuple(10));
INSERT INTO t_shadow_dual_alias (id, f, g) VALUES (2, 10, tuple(10));
SELECT id, direct, chain, compound FROM t_shadow_dual_alias ORDER BY id;
DROP TABLE t_shadow_dual_alias;

SELECT '-- an alias in the default has the name of the subcolumn';
DROP TABLE IF EXISTS t_shadow_alias;
CREATE TABLE t_shadow_alias
(
    id UInt64,
    a Map(String, UInt64) DEFAULT map('x.y', 13),
    `a.key_x` Tuple(y UInt8) DEFAULT tuple(46),
    callable UInt64 DEFAULT `a.key_x.y` + arrayMap((x -> 42) AS `a.key_x.y`, [1])[1],
    callable_in_lambda UInt64 DEFAULT arrayMap(z -> arrayMap((x -> 42) AS `a.key_x.y`, [1])[1] + `a.key_x.y`, [1])[1],
    itself UInt64 DEFAULT arrayMap(z -> (`a.key_x.y` AS `a.key_x.y`) + `a.key_x.y`, [1])[1],
    value UInt64 DEFAULT arrayMap(z -> (1000 AS `a.key_x.y`) + `a.key_x.y`, [1])[1],
    -- A compound name is not an alias: `a` is looked up first.
    value_and_compound_name UInt64 DEFAULT arrayMap(z -> (1000 AS `a.key_x.y`) + a.key_x.y, [1])[1]
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_alias (id, a, `a.key_x`) VALUES (1, map('x.y', 11), tuple(44));
INSERT INTO t_shadow_alias (id, `a.key_x`) VALUES (2, tuple(45));
INSERT INTO t_shadow_alias (id) VALUES (3);
SELECT id, callable, callable_in_lambda, itself, value, value_and_compound_name FROM t_shadow_alias ORDER BY id;
DROP TABLE t_shadow_alias;

SELECT '-- an alias in another default has the name of the subcolumn, that default is calculated or not';
DROP TABLE IF EXISTS t_shadow_alias_in_another_default;
CREATE TABLE t_shadow_alias_in_another_default
(
    id UInt64,
    a Map(String, UInt64),
    `a.key_x` Tuple(y UInt8),
    value UInt64 DEFAULT (1000 AS `a.key_x.y`) + `a.key_x.y`,
    d UInt64 DEFAULT `a.key_x.y`
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_alias_in_another_default (id, a, `a.key_x`) VALUES (1, map('x.y', 11), tuple(44));
INSERT INTO t_shadow_alias_in_another_default (id, a, `a.key_x`, value) VALUES (2, map('x.y', 11), tuple(44), 0);
SET prefer_column_name_to_alias = 1;
INSERT INTO t_shadow_alias_in_another_default (id, a, `a.key_x`) VALUES (3, map('x.y', 11), tuple(44));
SET prefer_column_name_to_alias = 0;
SELECT id, value, d FROM t_shadow_alias_in_another_default ORDER BY id;
DROP TABLE t_shadow_alias_in_another_default;

SELECT '-- an alias in the default has the name of the subcolumn of an omitted EPHEMERAL column';
DROP TABLE IF EXISTS t_shadow_alias_ephemeral;
CREATE TABLE t_shadow_alias_ephemeral
(
    id UInt64,
    a Map(String, UInt64),
    `a.key_x` Tuple(y UInt8) EPHEMERAL tuple(44),
    callable UInt64 DEFAULT arrayMap(z -> arrayMap((x -> 42) AS `a.key_x.y`, [1])[1] + `a.key_x.y`, [1])[1]
        TTL if(id = 4, toDateTime('2000-01-01'), toDateTime('2100-01-01')),
    value UInt64 DEFAULT (toUInt64(1000) AS `a.key_x.y`) + `a.key_x.y`
)
-- Compact parts: a wide part does not store an expired column, and then its default is calculated on read, not by the TTL.
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = '10G';
INSERT INTO t_shadow_alias_ephemeral (id, a, `a.key_x`) VALUES (1, map('x.y', 11), tuple(44));
INSERT INTO t_shadow_alias_ephemeral (id, a) VALUES (2, map('x.y', 11));
SET prefer_column_name_to_alias = 1;
INSERT INTO t_shadow_alias_ephemeral (id, a) VALUES (3, map('x.y', 11));
SET prefer_column_name_to_alias = 0;
INSERT INTO t_shadow_alias_ephemeral (id, a, callable) VALUES (4, map('x.y', 11), 100);
-- The parent is supplied only for the first of the two rows.
INSERT INTO t_shadow_alias_ephemeral (id, a, `a.key_x`, callable) VALUES (5, map('x.y', 11), tuple(7), DEFAULT), (6, map('x.y', 11), DEFAULT, DEFAULT);
SET prefer_column_name_to_alias = 1;
INSERT INTO t_shadow_alias_ephemeral (id, a, `a.key_x`, value) VALUES (7, map('x.y', 11), tuple(7), DEFAULT), (8, map('x.y', 11), DEFAULT, DEFAULT);
SET prefer_column_name_to_alias = 0;
OPTIMIZE TABLE t_shadow_alias_ephemeral FINAL;
SELECT id, callable, value FROM t_shadow_alias_ephemeral ORDER BY id;
DROP TABLE t_shadow_alias_ephemeral;

SELECT '-- such an alias next to a subcolumn of a column with a non-deterministic default, both missing in the part';
DROP TABLE IF EXISTS t_shadow_alias_random;
CREATE TABLE t_shadow_alias_random (id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0;
INSERT INTO t_shadow_alias_random SELECT number FROM numbers(1000);
ALTER TABLE t_shadow_alias_random ADD COLUMN p Tuple(x UInt64) DEFAULT tuple(rand64()), ADD COLUMN d UInt64 DEFAULT arrayMap((x -> 42) AS `p.x`, [1])[1] + `p.x`, ADD COLUMN lazy UInt64 DEFAULT id + 1;
SET query_plan_optimize_lazy_materialization = 1, query_plan_max_limit_for_lazy_materialization = 100;
SELECT countIf(d = x + 42), countIf(lazy = id + 1) FROM (SELECT p.x AS x, id, d, lazy FROM t_shadow_alias_random ORDER BY x LIMIT 20);
-- `d` is not read lazily, and the optimization is applied.
SELECT trimLeft(explain) FROM (EXPLAIN actions = 1 SELECT p.x AS x, d, lazy FROM t_shadow_alias_random ORDER BY x LIMIT 20) WHERE explain ILIKE '%lazily read columns%';
DROP TABLE t_shadow_alias_random;

SELECT '-- an alias of a value binds the name, so the parent can read the column';
DROP TABLE IF EXISTS t_shadow_alias_no_cycle;
CREATE TABLE t_shadow_alias_no_cycle (id UInt64, p Tuple(x UInt64) DEFAULT tuple(d), d UInt64 DEFAULT (toUInt64(42) AS `p.x`) + `p.x`) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_alias_no_cycle VALUES (1, DEFAULT, 77), (2, DEFAULT, DEFAULT);
SELECT id, p.x, d FROM t_shadow_alias_no_cycle ORDER BY id;
DROP TABLE t_shadow_alias_no_cycle;

SELECT '-- an alias of a value has the name of the subcolumn, so the omitted EPHEMERAL column with the alias s is not calculated';
DROP TABLE IF EXISTS t_shadow_alias_unused_ephemeral;
CREATE TABLE t_shadow_alias_unused_ephemeral
(
    id UInt64,
    s UInt64,
    p Tuple(x UInt64) EPHEMERAL tuple((99 AS s) + throwIf(id = 4)),
    function UInt64 DEFAULT (toUInt64(42) AS `p.x`) + `p.x` + s,
    literal_in_lambda UInt64 DEFAULT arrayMap(z -> `p.x` + (42 AS `p.x`), [1])[1] + s,
    outer_alias UInt64 DEFAULT arrayMap(y -> (toUInt64(42) AS `p.x`) + arrayMap(z -> (`p.x` + 1 AS `p.x`), [1])[1], [1])[1] + s
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_alias_unused_ephemeral (id, s, p) VALUES (1, 7, tuple(1));
INSERT INTO t_shadow_alias_unused_ephemeral (id, s) VALUES (2, 7);
SET prefer_column_name_to_alias = 1;
-- Only the alias in the body of a lambda is preferred to the column.
INSERT INTO t_shadow_alias_unused_ephemeral (id, s, function) VALUES (3, 7, 0);
SET prefer_column_name_to_alias = 0;
INSERT INTO t_shadow_alias_unused_ephemeral (id, s, function, literal_in_lambda, outer_alias) VALUES (4, 7, DEFAULT, DEFAULT, DEFAULT);
SELECT id, function, literal_in_lambda, outer_alias FROM t_shadow_alias_unused_ephemeral ORDER BY id;
DROP TABLE t_shadow_alias_unused_ephemeral;

SELECT '-- the expression of such an alias reads the subcolumn of the omitted EPHEMERAL column';
DROP TABLE IF EXISTS t_shadow_alias_itself;
CREATE TABLE t_shadow_alias_itself (id UInt64, p Tuple(x UInt64) EPHEMERAL tuple(44), d UInt64 DEFAULT (`p.x` + 1 AS `p.x`) + `p.x`) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_alias_itself (id, p) VALUES (1, tuple(44));
INSERT INTO t_shadow_alias_itself (id) VALUES (2);
INSERT INTO t_shadow_alias_itself (id, p, d) VALUES (3, tuple(45), DEFAULT), (4, DEFAULT, DEFAULT);
SELECT id, d FROM t_shadow_alias_itself ORDER BY id;
DROP TABLE t_shadow_alias_itself;

SELECT '-- the alias of an identifier that is a lambda does not bind the name';
DROP TABLE IF EXISTS t_shadow_alias_of_lambda_identifier;
CREATE TABLE t_shadow_alias_of_lambda_identifier
(
    id UInt64,
    p Tuple(x UInt64) EPHEMERAL tuple(44),
    d UInt64 DEFAULT arrayMap((x -> 1) AS f, [1])[1] + arrayMap(f AS g, [1])[1] + arrayMap(g AS `p.x`, [1])[1] + `p.x`
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_alias_of_lambda_identifier (id) VALUES (1);
INSERT INTO t_shadow_alias_of_lambda_identifier (id, p, d) VALUES (2, tuple(7), DEFAULT), (3, DEFAULT, DEFAULT);
SELECT id, d FROM t_shadow_alias_of_lambda_identifier ORDER BY id;
DROP TABLE t_shadow_alias_of_lambda_identifier;

SELECT '-- the lambda is in another default';
DROP TABLE IF EXISTS t_shadow_alias_of_lambda_in_another_default;
CREATE TABLE t_shadow_alias_of_lambda_in_another_default
(
    id UInt64,
    a Map(String, UInt64),
    `a.key_x` Tuple(y UInt8) EPHEMERAL tuple(44),
    p Tuple(y UInt8) EPHEMERAL tuple(7),
    lambda UInt64 DEFAULT arrayMap((x -> 1) AS f, [1])[1],
    shadowed UInt64 DEFAULT arrayMap(f AS `a.key_x.y`, [1])[1] + `a.key_x.y`,
    not_shadowed UInt64 DEFAULT arrayMap(f AS `p.y`, [1])[1] + `p.y`
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_alias_of_lambda_in_another_default (id, a, `a.key_x`, p) VALUES (1, map('x.y', 11), tuple(45), tuple(8));
INSERT INTO t_shadow_alias_of_lambda_in_another_default (id, a) VALUES (2, map('x.y', 11));
SELECT id, lambda, shadowed, not_shadowed FROM t_shadow_alias_of_lambda_in_another_default ORDER BY id;
DROP TABLE t_shadow_alias_of_lambda_in_another_default;

SELECT '-- the alias of a parameter with the name of a lambda binds the name, so the parent can read the column';
DROP TABLE IF EXISTS t_shadow_alias_of_parameter;
CREATE TABLE t_shadow_alias_of_parameter
(
    id UInt64,
    p Tuple(x UInt64) DEFAULT tuple(d),
    d UInt64 DEFAULT arrayMap((x -> 1) AS f, [1])[1] + arrayMap(f -> (f AS `p.x`) + `p.x`, [toUInt64(42)])[1]
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_alias_of_parameter VALUES (1, DEFAULT, 77), (2, DEFAULT, DEFAULT);
SELECT id, p.x, d FROM t_shadow_alias_of_parameter ORDER BY id;
DROP TABLE t_shadow_alias_of_parameter;

SELECT '-- the sizes of a Nested column with prefer_column_name_to_alias';
DROP TABLE IF EXISTS t_shadow_alias_nested_sizes;
CREATE TABLE t_shadow_alias_nested_sizes (id UInt64, `n.a` Array(UInt64) DEFAULT range((toUInt64(0) AS `n.b.size0`) + `n.b.size0`), `n.b` Array(UInt64)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_alias_nested_sizes (id) VALUES (1);
SET prefer_column_name_to_alias = 1;
INSERT INTO t_shadow_alias_nested_sizes (id) VALUES (2);
INSERT INTO t_shadow_alias_nested_sizes (id, `n.b`) VALUES (3, [5, 6]);
SET prefer_column_name_to_alias = 0;
SELECT * FROM t_shadow_alias_nested_sizes ORDER BY id;
DROP TABLE t_shadow_alias_nested_sizes;
