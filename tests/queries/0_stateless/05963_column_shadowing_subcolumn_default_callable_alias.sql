-- A `DEFAULT` expression that reads a subcolumn of an omitted column takes it from the value that the column gets.
-- A callable alias is the alias of a lambda or of a short identifier (`f AS abs`).
-- An alias with the name of that column is renamed, so it does not capture it, and its calls keep calling the lambda.
-- The replacement calls `getSubcolumn`: a callable alias with this name must not capture that call.
-- The default must be the same whether the column is supplied or omitted.

DROP TABLE IF EXISTS t_shadow_callable_alias;
CREATE TABLE t_shadow_callable_alias
(
    id UInt64,
    abs Array(UInt64) DEFAULT [7],
    -- The alias of an identifier that refers to a lambda.
    d1 UInt64 DEFAULT arraySum(arrayMap(x -> arraySum(arrayMap((y -> y + 1) AS f, [0])) + arraySum(arrayMap(f AS abs, [0])) + abs(-2) + `abs.size0`, [99])),
    -- An alias `getSubcolumn` of a lambda around the subcolumn.
    d2 UInt64 DEFAULT arraySum(arrayMap(x -> arraySum(arrayMap(((a, b) -> toUInt64(42)) AS getSubcolumn, [0], [0])) + `abs.size0`, [99])),
    -- An alias `getSubcolumn` outside of the lambdas.
    d3 UInt64 DEFAULT arraySum(arrayMap(((a, b) -> toUInt64(42)) AS getSubcolumn, [0], [0])) + `abs.size0`,
    -- An alias `getSubcolumn` of an identifier that refers to a lambda.
    d4 UInt64 DEFAULT arraySum(arrayMap(x -> arraySum(arrayMap(((a, b) -> toUInt64(42)) AS g, [0], [0])) + arraySum(arrayMap(g AS getSubcolumn, [0], [0])) + `abs.size0`, [99])),
    m UInt64 MATERIALIZED arraySum(arrayMap(x -> arraySum(arrayMap(((a, b) -> toUInt64(42)) AS getSubcolumn, [0], [0])) + `abs.size0`, [99]))
)
ENGINE = MergeTree ORDER BY id;

INSERT INTO t_shadow_callable_alias (id, abs) VALUES (1, [7]);
INSERT INTO t_shadow_callable_alias (id) VALUES (2);
INSERT INTO t_shadow_callable_alias (id) SELECT 3;

SELECT id, abs, d1, d2, d3, d4, m FROM t_shadow_callable_alias ORDER BY id;

OPTIMIZE TABLE t_shadow_callable_alias FINAL;
SELECT id, abs, d1, d2, d3, d4, m FROM t_shadow_callable_alias ORDER BY id;

DROP TABLE t_shadow_callable_alias;
