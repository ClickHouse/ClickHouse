-- A default that reads a subcolumn of a calculated column is rewritten with `getSubcolumn`, which renames a callable
-- alias `getSubcolumn` of the expression. An alias of a value `getSubcolumn` (a lambda parameter) refers to the renamed
-- callable alias when it is called, so the alias is not renamed then, also when it is called through another alias,
-- and the reference is left as it is written.

-- The inner `g` is an alias of another callable `f`: `g(1)` does not call the outer alias of the value.
DROP TABLE IF EXISTS t_value_alias_call;
CREATE TABLE t_value_alias_call
(
    source Tuple(a UInt8),
    d Int16 DEFAULT arraySum(arrayMap((x -> x) AS getSubcolumn, [1]))
        + arraySum(arrayMap((x -> x) AS f, [1]))
        + arraySum(arrayMap(getSubcolumn ->
            (getSubcolumn AS g)
            + arraySum(arrayMap(x -> arraySum(arrayMap((f AS g), [x])) + g(1), [1]))
            + source.a, [5]))
) ENGINE = Memory;
INSERT INTO t_value_alias_call (source) VALUES (tuple(3));
SELECT d FROM t_value_alias_call;
DROP TABLE t_value_alias_call;

-- The alias `g` of the value is called through the alias `abs`: it must keep calling the lambda, not the built-in `abs`.
CREATE TABLE t_value_alias_call
(
    source Tuple(a UInt8),
    d Int16 DEFAULT arraySum(arrayMap((x -> x) AS getSubcolumn, [1]))
        + arraySum(arrayMap(getSubcolumn -> (getSubcolumn AS g) + (g AS abs) + abs(-2) + `source.a`, [5]))
) ENGINE = Memory;
INSERT INTO t_value_alias_call (source) VALUES (tuple(3));
SELECT d FROM t_value_alias_call;
DROP TABLE t_value_alias_call;

-- An alias of a value `getSubcolumn` in the default of another column does not capture the call of `getSubcolumn`.
CREATE TABLE t_value_alias_call
(
    id UInt8,
    a UInt8 DEFAULT (1 AS getSubcolumn),
    `source.x` Tuple(y UInt8) DEFAULT tuple(7),
    d UInt8 DEFAULT `source.x.y`
) ENGINE = Memory;
INSERT INTO t_value_alias_call (id) VALUES (1);
SELECT a, `source.x`, d FROM t_value_alias_call;
DROP TABLE t_value_alias_call;

-- A callable alias `getSubcolumn` in the default of another column is renamed, so it does not capture the call either.
CREATE TABLE t_value_alias_call
(
    id UInt8,
    a UInt8 DEFAULT arraySum(arrayMap((x -> x) AS getSubcolumn, [1])),
    `source.x` Tuple(y UInt8) DEFAULT tuple(7),
    d UInt8 DEFAULT `source.x.y`
) ENGINE = Memory;
INSERT INTO t_value_alias_call (id) VALUES (1);
INSERT INTO t_value_alias_call (id, a) VALUES (2, 5);
SELECT id, a, `source.x`, d FROM t_value_alias_call ORDER BY id;
DROP TABLE t_value_alias_call;
