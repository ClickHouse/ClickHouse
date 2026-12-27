-- The initiator folds the condition after resolving the enclosing function. When a shard analyzes
-- the resulting query, the whole `GROUP BY` key can become constant next to an aggregate.
SET enable_analyzer = 1, serialize_query_plan = 0, prefer_localhost_replica = 1;
SET optimize_if_transform_const_strings_to_lowcardinality = 1, optimize_if_transform_strings_to_enum = 0;

SET optimize_redundant_logical_operands = 0;
SELECT count() FROM remote('127.0.0.{1,2}', numbers(3)) GROUP BY if(number AND NOT number, 1, 2);
SELECT NOT (number AND NOT number) AS k, count() FROM remote('127.0.0.{1,2}', numbers(3)) GROUP BY k;
SELECT plus(number OR NOT number, 1) AS k, count() FROM remote('127.0.0.{1,2}', numbers(3)) GROUP BY k SETTINGS prefer_localhost_replica = 0;
SELECT if(number AND NOT number, number, 2) AS k, number % 2 AS b, count()
FROM remote('127.0.0.{1,2}', numbers(3)) GROUP BY k, b ORDER BY b;
SELECT if(number AND NOT number, 'x', 'a') IN ('a', 'b') AS k, count()
FROM remote('127.0.0.{1,2}', numbers(3)) GROUP BY k;

SET optimize_redundant_logical_operands = 1;
SELECT count() FROM remote('127.0.0.{1,2}', numbers(3)) GROUP BY if(number AND NOT number, 1, 2);
SELECT NOT (number AND NOT number) AS k, count() FROM remote('127.0.0.{1,2}', numbers(3)) GROUP BY k;
SELECT plus(number OR NOT number, 1) AS k, count() FROM remote('127.0.0.{1,2}', numbers(3)) GROUP BY k SETTINGS prefer_localhost_replica = 0;
SELECT if(number AND NOT number, number, 2) AS k, number % 2 AS b, count()
FROM remote('127.0.0.{1,2}', numbers(3)) GROUP BY k, b ORDER BY b;
SELECT if(number AND NOT number, 'x', 'a') IN ('a', 'b') AS k, count()
FROM remote('127.0.0.{1,2}', numbers(3)) GROUP BY k;
