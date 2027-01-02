-- The expression of an alias defined in the body of a lambda may refer to an alias defined outside lambdas. When it is
-- substituted into another lambda, a parameter of that lambda with the same name must not capture the reference.
SET input_format_values_deduce_templates_of_expressions = 1;

DROP TABLE IF EXISTS t_values_lambda_outer_alias;
CREATE TABLE t_values_lambda_outer_alias (a Tuple(Array(UInt64), Array(UInt64))) ENGINE = Memory;
INSERT INTO t_values_lambda_outer_alias VALUES (tuple(arrayMap(x -> (a AS c) + 1, [toUInt64(7) AS a]), arrayMap(a -> c, [8])));
-- A chain: the outer alias refers to another outer alias, also captured by the receiving lambda.
INSERT INTO t_values_lambda_outer_alias VALUES (tuple(arrayMap(x -> (a AS c) + 1, [(toUInt64(5) AS b) + 1 AS a]), arrayMap(b -> arrayMap(a -> c, [b]), [8])[1]));
-- The outer alias is not captured: it is not substituted.
INSERT INTO t_values_lambda_outer_alias VALUES (tuple(arrayMap(x -> (a AS c) + 1, [toUInt64(7) AS a]), arrayMap(y -> c + y, [8])));
SELECT a FROM t_values_lambda_outer_alias ORDER BY a;
DROP TABLE t_values_lambda_outer_alias;

