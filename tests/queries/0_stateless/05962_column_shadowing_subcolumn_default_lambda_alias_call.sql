-- A `DEFAULT` expression that reads a subcolumn of an omitted column takes it from the value that the column gets.
-- An alias of a lambda with the name of that column is renamed, so it does not capture it.
-- A call of that alias as a function must keep calling the lambda, not a function with the same name.
-- The default must be the same whether the column is supplied or omitted.

DROP TABLE IF EXISTS t_shadow_lambda_alias_call;
CREATE TABLE t_shadow_lambda_alias_call
(
    id UInt64,
    abs Array(UInt64) DEFAULT [7],
    -- The alias has the name of a function.
    d1 UInt64 DEFAULT arraySum(arrayMap(x -> arraySum(arrayMap((y -> y + 1) AS abs, [0])) + abs(-2) + `abs.size0`, [99])),
    -- The call is in a nested lambda.
    d2 UInt64 DEFAULT arraySum(arrayMap(x -> arraySum(arrayMap((y -> y + 1) AS abs, [0])) + arraySum(arrayMap(z -> abs(z), [-2])) + `abs.size0`, [99])),
    -- A parameter of a nested lambda with this name does not hide the alias from a call.
    d3 UInt64 DEFAULT arraySum(arrayMap(x -> arraySum(arrayMap((y -> y + 1) AS abs, [0])) + arraySum(arrayMap(abs -> abs(abs), [-2])) + `abs.size0`, [99])),
    m UInt64 MATERIALIZED arraySum(arrayMap(x -> arraySum(arrayMap((y -> y + 1) AS abs, [0])) + abs(-2) + `abs.size0`, [99]))
)
ENGINE = MergeTree ORDER BY id;

INSERT INTO t_shadow_lambda_alias_call (id, abs) VALUES (1, [7]);
INSERT INTO t_shadow_lambda_alias_call (id) VALUES (2);
INSERT INTO t_shadow_lambda_alias_call (id) SELECT 3;

SELECT id, abs, d1, d2, d3, m FROM t_shadow_lambda_alias_call ORDER BY id;

OPTIMIZE TABLE t_shadow_lambda_alias_call FINAL;
SELECT id, abs, d1, d2, d3, m FROM t_shadow_lambda_alias_call ORDER BY id;

DROP TABLE t_shadow_lambda_alias_call;
