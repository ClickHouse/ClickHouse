-- `formatRow` in an expression template of `VALUES` names the fields by its arguments as `SELECT` and the insertion
-- without a template do, also when the aliased arguments of `tuple` are inserted by position under
-- `enable_named_columns_in_function_tuple`: the arguments of `formatRow` are not wrapped into `identity`.
DROP TABLE IF EXISTS t_values_format_row;
CREATE TABLE t_values_format_row (id UInt64, x Array(String)) ENGINE = Memory;
SET enable_named_columns_in_function_tuple = 1;
INSERT INTO t_values_format_row VALUES
    (1, JSONExtractKeys(formatRow('JSONEachRow', tuple(toUInt8(true) AS b, toUInt8(false) AS a)))),
    (2, JSONExtractKeys(formatRow('JSONEachRow', tuple(toUInt8(true) AS b, toUInt8(false) AS a))));
SELECT id, x FROM t_values_format_row ORDER BY id;
DROP TABLE t_values_format_row;
SET enable_named_columns_in_function_tuple = 0;

-- An `if` with a constant condition in the body of a lambda is replaced by its branch, so a condition of type `Int8` is accepted.
DROP TABLE IF EXISTS t_values_lambda_if;
CREATE TABLE t_values_lambda_if (id UInt64, x Array(UInt64)) ENGINE = Memory;
INSERT INTO t_values_lambda_if VALUES (1, arrayMap(x -> if(toInt8(1), x, x + 1), [1])), (2, arrayMap(x -> if(toInt8(1), x, x + 1), [2]));
SELECT id, x FROM t_values_lambda_if ORDER BY id;
DROP TABLE t_values_lambda_if;

-- A column named like the action of a lambda in a TTL is renamed, so the lambda is not taken for the column.
DROP TABLE IF EXISTS t_ttl_lambda_name;
CREATE TABLE t_ttl_lambda_name
(
    a Int64,
    `x Int64 -> plus(x, 1_UInt8)` Int64,
    d DateTime
)
ENGINE = MergeTree ORDER BY a
TTL d + toIntervalDay(`x Int64 -> plus(x, 1_UInt8)` + arraySum(arrayMap(x -> x + 1, [a])));
INSERT INTO t_ttl_lambda_name VALUES (1, 1, now() - INTERVAL 2 DAY);
OPTIMIZE TABLE t_ttl_lambda_name FINAL;
SELECT a, `x Int64 -> plus(x, 1_UInt8)` FROM t_ttl_lambda_name;
DETACH TABLE t_ttl_lambda_name;
ATTACH TABLE t_ttl_lambda_name;
SELECT a, `x Int64 -> plus(x, 1_UInt8)` FROM t_ttl_lambda_name;
DROP TABLE t_ttl_lambda_name;
