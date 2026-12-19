-- `numbers`-like sources took the outer `LIMIT` as a row budget from the query AST, which does not show the joins the
-- planner adds: for a correlated subquery, and for `IN (subquery)` with `rewrite_in_to_join`. The `LIMIT` then counts
-- joined rows, and the `LIMIT` of a correlated subquery applies per outer row. Every query below returned too few rows.

SET enable_analyzer = 1;
SET allow_correlated_subqueries = 1;

SELECT '-- correlated subquery in WHERE';
SELECT number FROM numbers(100) AS n WHERE EXISTS (SELECT 1 FROM (SELECT 50 AS x) AS t WHERE t.x = n.number) LIMIT 1;
SELECT count() FROM (SELECT number FROM numbers(100) AS n WHERE NOT EXISTS (SELECT 1 FROM numbers(50) AS t WHERE t.number = n.number) LIMIT 5);
SELECT count() FROM (SELECT number FROM numbers(100) AS n WHERE (SELECT count() FROM numbers(50, 50) AS t WHERE t.number = n.number) = 1 LIMIT 5);
SELECT generate_series FROM generate_series(0, 99) AS n WHERE EXISTS (SELECT 1 FROM (SELECT 50 AS x) AS t WHERE t.x = n.generate_series) LIMIT 1;
SELECT prime FROM primes(100) AS n WHERE EXISTS (SELECT 1 FROM (SELECT 97 AS x) AS t WHERE t.x = n.prime) LIMIT 1;

SELECT '-- LIMIT of a correlated subquery';
SELECT count() FROM numbers(100) AS n WHERE EXISTS (SELECT 1 FROM numbers(100) AS t WHERE t.number + n.number = 50 LIMIT 1);
SELECT count() FROM numbers(100) AS n WHERE NOT EXISTS (SELECT 1 FROM numbers(100) AS t WHERE t.number + n.number = 150 LIMIT 1);
SELECT n.number, (SELECT t.number FROM numbers(100) AS t WHERE t.number - n.number = 10 LIMIT 1) FROM numbers(3) AS n ORDER BY n.number;

SELECT '-- rewrite_in_to_join';
SET rewrite_in_to_join = 1;
SELECT count() FROM (SELECT number FROM numbers(100) WHERE number IN (SELECT number * 2 FROM numbers(50)) LIMIT 5);
SELECT count() FROM (SELECT number FROM numbers(100) WHERE number IN (SELECT toUInt8(number * 2) FROM numbers(50)) LIMIT 5);
SELECT count() FROM (SELECT number FROM numbers(100) WHERE toNullable(number) IN (SELECT number * 2 FROM numbers(50)) LIMIT 5);
SELECT count() FROM (SELECT number FROM numbers(100) WHERE number NOT IN (SELECT number FROM numbers(50)) LIMIT 5);
SELECT count() FROM (SELECT generate_series FROM generate_series(0, 99) WHERE generate_series IN (SELECT number * 2 FROM numbers(50)) LIMIT 5);
SELECT count() FROM (SELECT prime FROM primes(100) WHERE prime IN (SELECT number FROM numbers(100, 100)) LIMIT 5);

SELECT '-- a copy of the read keeps the pushed LIMIT and filter';
SET rewrite_in_to_join = 0;
SET correlated_subqueries_use_in_memory_buffer = 0;
SELECT n.number, (SELECT count() FROM numbers(5) AS t WHERE t.number + n.number = 4) FROM (SELECT number FROM numbers(100) LIMIT 3) AS n ORDER BY n.number SETTINGS max_rows_to_read = 20;
SELECT n.prime, (SELECT count() FROM numbers(6) AS t WHERE t.number + n.prime = 5) FROM (SELECT prime FROM primes(100) LIMIT 3) AS n ORDER BY n.prime SETTINGS max_rows_to_read = 20;
SELECT n.generate_series, (SELECT count() FROM numbers(5) AS t WHERE t.number + n.generate_series = 4) FROM (SELECT generate_series FROM generate_series(0, 99) LIMIT 3) AS n ORDER BY n.generate_series SETTINGS max_rows_to_read = 20;
SELECT n.number, (SELECT count() FROM numbers(5) AS t WHERE t.number + n.number = 4) FROM (SELECT number FROM system.numbers WHERE number < 3) AS n ORDER BY n.number SETTINGS max_rows_to_read = 1000, max_block_size = 10;
