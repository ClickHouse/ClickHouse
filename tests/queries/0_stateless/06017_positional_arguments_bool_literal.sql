-- A `Bool` literal in `GROUP BY` / `ORDER BY` / `LIMIT BY` is a constant key, not a positional argument.

SET enable_positional_arguments = 1;

SELECT '-- GROUP BY';
SELECT sum(number) FROM numbers(10) GROUP BY true;
SELECT sum(number) FROM numbers(10) GROUP BY false;
SELECT sum(number) FROM numbers(10) GROUP BY GROUPING SETS ((true));
SELECT sum(number) FROM numbers(10) GROUP BY true WITH TOTALS;

SELECT '-- ORDER BY';
-- As position 1 it would sort by `k` first.
SELECT number % 3 AS k, number FROM numbers(6) ORDER BY true, number DESC;
SELECT number % 3 AS k, number FROM numbers(6) ORDER BY true DESC, number;
SELECT number % 3 AS k, number FROM numbers(6) ORDER BY false, number DESC;

SELECT '-- LIMIT BY';
-- As position 1 it would return one row per `k`.
SELECT number % 3 AS k, number FROM numbers(6) ORDER BY number LIMIT 1 BY true;
SELECT number % 3 AS k, number FROM numbers(6) ORDER BY number LIMIT 2 BY false;

SELECT '-- Distributed';
SELECT sum(number) FROM remote('127.0.0.{1,2}', numbers(10)) GROUP BY true;
SELECT sum(number) FROM remote('127.0.0.{1,2}', numbers(10)) GROUP BY false;
SELECT number % 3 AS k, number FROM remote('127.0.0.{1,2}', numbers(10)) ORDER BY true, number DESC LIMIT 4;
SELECT number % 3 AS k, number FROM remote('127.0.0.{1,2}', numbers(10)) ORDER BY number LIMIT 1 BY true;

SELECT '-- Integer positions still work';
SELECT number % 2 AS k, count() FROM numbers(10) GROUP BY 1 ORDER BY 1;
SELECT number % 3 AS k, number FROM numbers(6) ORDER BY 1 DESC, 2;
SELECT number % 3 AS k, number FROM numbers(6) ORDER BY number LIMIT 1 BY 1;
SELECT number % 3 AS k, number FROM numbers(6) ORDER BY -1 DESC LIMIT 2;
-- A position next to a `Bool` constant.
SELECT number % 2 AS k, count() FROM numbers(10) GROUP BY 1, true ORDER BY 1, true;
