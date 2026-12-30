-- A filter copied so that a rewrite does not change the other clauses keeps its subqueries; a subquery inside a lambda
-- that reads the lambda argument must still find that argument's source after the copy.

DROP TABLE IF EXISTS t_lambda_arg_subquery;
CREATE TABLE t_lambda_arg_subquery (k UInt64, tp Tuple(a UInt64, b UInt64)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_lambda_arg_subquery SELECT number, (number, number) FROM numbers(10);

-- GROUP BY a function key: WHERE shares `k` with GROUP BY.
SELECT countIf(explain LIKE '%column_name: x,%source_id: %'), countIf(explain LIKE '%column_name: x,%')
FROM (EXPLAIN QUERY TREE SELECT count() FROM t_lambda_arg_subquery WHERE arrayExists(x -> (SELECT k < x), [k]) GROUP BY arrayExists(x -> k > x, [k]));

-- A WHERE-only subcolumn read: WHERE shares `k` with SELECT.
SELECT countIf(explain LIKE '%column_name: x,%source_id: %'), countIf(explain LIKE '%column_name: x,%')
FROM (EXPLAIN QUERY TREE SELECT k, tp FROM t_lambda_arg_subquery WHERE tupleElement(tp, 'a') > 0 AND arrayExists(x -> (SELECT k < x), [k]) SETTINGS optimize_functions_to_subcolumns = 1);

-- Nested lambdas: the subquery reads the arguments of both.
SELECT countIf(match(explain, 'column_name: [xy],.*source_id: ')), countIf(match(explain, 'column_name: [xy],'))
FROM (EXPLAIN QUERY TREE SELECT count() FROM t_lambda_arg_subquery WHERE arrayExists(x -> arrayExists(y -> (SELECT k < x + y), [1]), [k]) GROUP BY arrayExists(x -> k > x, [k]));

-- A lambda shared through an alias by WHERE and the other clauses.
SELECT arrayExists(x -> x > 3, [k]) AS f, count() FROM t_lambda_arg_subquery WHERE f GROUP BY f, k % 2 ORDER BY ALL;
SELECT arrayExists(x -> x IN (SELECT number FROM numbers(5)), [k]) AS f, tupleElement(tp, 'b') FROM t_lambda_arg_subquery WHERE f AND tupleElement(tp, 'a') > 2 ORDER BY ALL SETTINGS optimize_functions_to_subcolumns = 1;

DROP TABLE t_lambda_arg_subquery;
