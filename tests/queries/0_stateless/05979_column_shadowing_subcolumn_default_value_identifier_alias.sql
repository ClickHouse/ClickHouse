-- A `DEFAULT` expression that reads a subcolumn of an omitted column takes it from the value that the column gets.
-- The alias of a short identifier is callable only if the identifier refers to a callable alias: `v AS abs` with
-- a lambda parameter `v` is a value, so it does not hide a callable alias `abs` of an outer lambda, nor the built-in
-- function `abs`. When the alias with the name of the column is renamed, the calls keep calling what they called.
-- The default must be the same whether the column is supplied or omitted.

DROP TABLE IF EXISTS t_shadow_value_alias;
CREATE TABLE t_shadow_value_alias
(
    id UInt64,
    abs Array(UInt64) DEFAULT [7],
    -- `abs(-2)` calls the outer lambda alias `abs`.
    d1 Int64 DEFAULT arraySum(arrayMap(x ->
        arraySum(arrayMap((y -> y + 1) AS abs, [0]))
        + arraySum(arrayMap(v -> (v AS abs) + abs(-2), [0]))
        + `abs.size0`, [99])),
    -- `abs(-2)` calls the built-in function.
    d2 Int64 DEFAULT arraySum(arrayMap(v -> (v AS abs) + abs(-2) + `abs.size0`, [0])),
    -- `getSubcolumn(...)` calls the built-in function.
    d3 Int64 DEFAULT arraySum(arrayMap(v -> (v AS getSubcolumn) + toInt64(getSubcolumn(abs, 'size0')) + `abs.size0`, [0]))
)
ENGINE = MergeTree ORDER BY id;

INSERT INTO t_shadow_value_alias (id, abs) VALUES (1, [7]);
INSERT INTO t_shadow_value_alias (id) VALUES (2);
INSERT INTO t_shadow_value_alias (id) SELECT 3;

SELECT id, abs, d1, d2, d3 FROM t_shadow_value_alias ORDER BY id;

OPTIMIZE TABLE t_shadow_value_alias FINAL;
SELECT id, abs, d1, d2, d3 FROM t_shadow_value_alias ORDER BY id;

DROP TABLE t_shadow_value_alias;
