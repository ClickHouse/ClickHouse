-- `avg` returns `Float64`, so `plus`, `minus` and `multiply` with a constant of an integer type wider than 64 bits stay inside it.

SET optimize_arithmetic_operations_in_aggregate_functions = 1;

SELECT avg(toInt256(number) * toInt256(2)) FROM numbers(5);

SELECT 'Int128', avg(number * toInt128(2)), avg(toInt128(2) * number), avg(number + toInt128(2)), avg(toInt128(2) + number), avg(number - toInt128(2)), avg(toInt128(2) - number) FROM numbers(5);
SELECT 'UInt128', avg(number * toUInt128(2)), avg(toUInt128(2) * number), avg(number + toUInt128(2)), avg(toUInt128(2) + number), avg(number - toUInt128(2)), avg(toUInt128(2) - number) FROM numbers(5);
SELECT 'Int256', avg(number * toInt256(2)), avg(toInt256(2) * number), avg(number + toInt256(2)), avg(toInt256(2) + number), avg(number - toInt256(2)), avg(toInt256(2) - number) FROM numbers(5);
SELECT 'UInt256', avg(number * toUInt256(2)), avg(toUInt256(2) * number), avg(number + toUInt256(2)), avg(toUInt256(2) + number), avg(number - toUInt256(2)), avg(toUInt256(2) - number) FROM numbers(5);
SELECT 'Int512', avg(number * toInt512(2)), avg(toInt512(2) * number), avg(number + toInt512(2)), avg(toInt512(2) + number), avg(number - toInt512(2)), avg(toInt512(2) - number) FROM numbers(5);
SELECT 'UInt512', avg(number * toUInt512(2)), avg(toUInt512(2) * number), avg(number + toUInt512(2)), avg(toUInt512(2) + number), avg(number - toUInt512(2)), avg(toUInt512(2) - number) FROM numbers(5);

SELECT avg(toNullable(number) * toInt256(2)), avg(number * toNullable(toInt256(2))), avg(number * toLowCardinality(toInt256(2))), AVG(number * toInt128(2)) FROM numbers(5);

-- Nor an operation that would be moved out of `avg` before one of them.
WITH 1000000000000000000 AS c SELECT avg((number + toInt128(c)) - c) FROM numbers(3);
WITH 1000000000000000000 AS c SELECT avg((number + toUInt256(c)) - c) FROM numbers(3);
WITH bitShiftLeft(toInt128(1), 126) AS c SELECT avg((number + c) / c) FROM numbers(2);
WITH bitShiftLeft(toUInt256(1), 255) AS c SELECT avg((number + c) / c) FROM numbers(2);
WITH bitShiftLeft(toInt512(1), 510) AS c SELECT avg((number + c) / c) FROM numbers(2);
WITH 9007199254740992 AS c SELECT avg((number * 4 + toInt128(2 * c)) / 2 - c) FROM numbers(2);
WITH 9007199254740992 AS c SELECT avg((number * 4 + toUInt256(2 * c)) / 2 - c) FROM numbers(2);
WITH 9007199254740992 AS c SELECT avg((number * 4 + toInt512(2 * c)) / 2 - c) FROM numbers(2);

-- Nor an operation with a float result on an integer out of `sum` or `avg`: they would add up the integer, which can overflow.
SELECT avg(number / toInt256(2)) FROM numbers(9223372036854775808, 2);
SELECT avg(number / toInt256(2)) FROM numbers(9223372036854775808, 2) SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;
SELECT sum(x / 1e10) FROM (SELECT toUInt64(-1) AS x FROM numbers(5));
SELECT sum(x / 1e10) FROM (SELECT toUInt64(-1) AS x FROM numbers(5)) SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;
SELECT avg(x / 2), sum(toNullable(x) / 2), sum(x / toUInt256(2)) FROM (SELECT toUInt64(-1) AS x FROM numbers(5));
SELECT avg(x / 2), sum(toNullable(x) / 2), sum(x / toUInt256(2)) FROM (SELECT toUInt64(-1) AS x FROM numbers(5)) SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;
SELECT sum(number * 0.5), sum(number / 2.), avg(number + 0.5), sum(0.5 * number), avg(0.5 - number) FROM numbers(9223372036854775808, 2);
SELECT sum(number * 0.5), sum(number / 2.), avg(number + 0.5), sum(0.5 * number), avg(0.5 - number) FROM numbers(9223372036854775808, 2) SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;

-- Nor an operation that would be moved out before such one.
SELECT avg((number % 2 + 1e15) - 1e15) FROM numbers(1000);
SELECT avg((number % 2 + 1e15) - 1e15) FROM numbers(1000) SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;
SELECT sum((x * 1e308) / 1e308) FROM values('x Int64', 1, 1, -1, -1);
SELECT sum((x * 1e308) / 1e308) FROM values('x Int64', 1, 1, -1, -1) SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;

-- The rewrite is kept where the hoisted operation has a result.
SELECT avg(toInt64(x) * 2) FROM values('x Int128', 2305843009213693952, 2305843009213693953);
SELECT avg(x * 2) FROM (SELECT bitShiftLeft(toInt128(1), 125) + number AS x FROM numbers(2));
WITH bitShiftLeft(toInt128(1), 126) AS c SELECT avg(divideExact(number + c, 2) * 2) FROM numbers(2);
SELECT avg((number * toUInt128(0) + toUInt64(-1)) * toUInt64(-1)) FROM numbers(2);
SELECT count() FROM (EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT avg(toInt256(number) * 2) FROM numbers(5)) WHERE explain ILIKE 'SELECT multiply(avg(%';
SELECT count() FROM (EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT sum(toFloat64(number) / 2) FROM numbers(5)) WHERE explain ILIKE 'SELECT divide(sum(%';
SELECT count() FROM (EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT avg(toFloat64(number) * 0.5) FROM numbers(5)) WHERE explain ILIKE 'SELECT multiply(avg(%';
SELECT count() FROM (EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT sum((toFloat64(number) * 2) / 4) FROM numbers(5)) WHERE explain ILIKE 'SELECT divide(multiply(sum(%';
SELECT count() FROM (EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT sum(toInt256(number) * 2) FROM numbers(5)) WHERE explain ILIKE 'SELECT multiply(sum(%';
SELECT count() FROM (EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT avg(number * toInt256(2)) FROM numbers(5)) WHERE explain ILIKE 'SELECT avg(multiply(%';
