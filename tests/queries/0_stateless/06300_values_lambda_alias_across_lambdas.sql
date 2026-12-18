-- An alias defined in the body of a lambda is seen in another lambda of an expression in `VALUES`, as it was with `TreeRewriter`.
DROP TABLE IF EXISTS t_values_lambda_alias;
CREATE TABLE t_values_lambda_alias (x Array(UInt64)) ENGINE = Memory;
SET input_format_values_deduce_templates_of_expressions = 1;
INSERT INTO t_values_lambda_alias VALUES (arrayMap(x -> c, arrayMap(x -> (toUInt64(7) AS c), [1]))), (arrayMap(x -> c, arrayMap(x -> (toUInt64(7) AS c), [1, 2])));
-- A chain of aliases.
INSERT INTO t_values_lambda_alias VALUES (arrayMap(x -> z, arrayMap(x -> (toUInt64(3) AS c) + (c AS z), [1])));
SELECT x FROM t_values_lambda_alias ORDER BY length(x), x;
DROP TABLE t_values_lambda_alias;
