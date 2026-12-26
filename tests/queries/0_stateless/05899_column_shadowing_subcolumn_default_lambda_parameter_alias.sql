-- A `DEFAULT` expression that reads a subcolumn of an omitted column takes it from the value that the column gets.
-- A lambda parameter with the name of that column is renamed, and the new name must not collide with an alias.

DROP TABLE IF EXISTS t_shadow_lambda_alias;
CREATE TABLE t_shadow_lambda_alias
(
    id UInt64,
    p Array(UInt64) DEFAULT [7],
    d UInt64 DEFAULT arraySum(arrayMap(p -> `p.size0` + (1 AS __lambda_parameter_p), [99]))
)
ENGINE = MergeTree ORDER BY id;

SELECT '-- the column `p` is supplied';
INSERT INTO t_shadow_lambda_alias (id, p) VALUES (1, [7]);
SELECT '-- the column `p` is omitted';
INSERT INTO t_shadow_lambda_alias (id) VALUES (2);

SELECT id, p, d FROM t_shadow_lambda_alias ORDER BY id;

DROP TABLE t_shadow_lambda_alias;
