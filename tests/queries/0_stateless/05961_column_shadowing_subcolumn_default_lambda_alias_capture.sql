-- A `DEFAULT` expression that reads a subcolumn of an omitted column takes it from the value that the column gets.
-- The name of that column must refer to the column, not to an alias with this name in the body of a lambda.
-- The default must be the same whether the column is supplied or omitted.

DROP TABLE IF EXISTS t_shadow_lambda_alias_capture;
CREATE TABLE t_shadow_lambda_alias_capture
(
    id UInt64,
    p Array(UInt64) DEFAULT [7],
    -- The alias is before the subcolumn.
    d1 UInt64 DEFAULT arraySum(arrayMap(x -> length(([1, 2, 3] AS p)) + `p.size0`, [99])),
    -- The alias is after the subcolumn.
    d2 UInt64 DEFAULT arraySum(arrayMap(x -> `p.size0` * 10 + length(([1, 2, 3] AS p)), [99])),
    -- The unquoted `p.size0` is a subcolumn of the alias.
    d3 UInt64 DEFAULT arraySum(arrayMap(x -> length(([1, 2, 3] AS p)) + p.size0 * 10, [99])),
    -- The alias in a nested lambda is not visible in the outer one.
    d4 UInt64 DEFAULT arraySum(arrayMap(x -> `p.size0` * 10 + arraySum(arrayMap(y -> length(([1, 2, 3] AS p)), [1])), [99])),
    -- The alias in the outer lambda is visible in a nested one.
    d5 UInt64 DEFAULT arraySum(arrayMap(x -> length(([1, 2, 3] AS p)) + arraySum(arrayMap(y -> `p.size0` * 10, [1])), [99])),
    -- The alias is on the subcolumn itself.
    d6 UInt64 DEFAULT arraySum(arrayMap(x -> (`p.size0` AS p) * 10 + p, [99])),
    m UInt64 MATERIALIZED arraySum(arrayMap(x -> length(([1, 2, 3] AS p)) + `p.size0`, [99]))
)
ENGINE = MergeTree ORDER BY id;

SELECT '-- the column `p` is supplied';
INSERT INTO t_shadow_lambda_alias_capture (id, p) VALUES (1, [7]);
SELECT '-- the column `p` is omitted';
INSERT INTO t_shadow_lambda_alias_capture (id) VALUES (2);
SELECT '-- the column `p` is omitted in INSERT SELECT';
INSERT INTO t_shadow_lambda_alias_capture (id) SELECT 3;

SELECT id, p, d1, d2, d3, d4, d5, d6, m FROM t_shadow_lambda_alias_capture ORDER BY id;

OPTIMIZE TABLE t_shadow_lambda_alias_capture FINAL;
SELECT id, p, d1, d2, d3, d4, d5, d6, m FROM t_shadow_lambda_alias_capture ORDER BY id;

DROP TABLE t_shadow_lambda_alias_capture;
