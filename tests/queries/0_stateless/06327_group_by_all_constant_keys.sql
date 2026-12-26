-- GROUP BY ALL keeps constant SELECT expressions as keys, like the explicit GROUP BY: https://github.com/ClickHouse/ClickHouse/issues/145284

SELECT '-- only constants';
SELECT count() FROM (SELECT 'a' FROM numbers(10) GROUP BY ALL);
SELECT count() FROM (SELECT 'a' FROM numbers(10) GROUP BY 'a');
SELECT count() FROM (SELECT 'a', 1, NULL FROM numbers(10) GROUP BY ALL);

SELECT '-- constant and aggregate';
SELECT 'a', count() FROM numbers(0) GROUP BY ALL;
SELECT 'a', count() FROM numbers(0) GROUP BY 'a';
SELECT (SELECT 1) AS s, count() FROM numbers(0) GROUP BY ALL;
SELECT 'a', count() FROM numbers(0) GROUP BY ALL SETTINGS empty_result_for_aggregation_by_constant_keys_on_empty_set = 0;
SELECT 'a', count() FROM numbers(10) GROUP BY ALL;

SELECT '-- a constant argument is not a key';
SELECT count() + 1 FROM numbers(0) GROUP BY ALL;
SELECT concat('x', toString(count())) FROM numbers(0) GROUP BY ALL;

SELECT '-- scalar subquery with an offset';
SELECT (SELECT 'x' FROM numbers(1000) GROUP BY ALL LIMIT 970, 1);
SELECT (SELECT materialize('x') FROM numbers(1000) GROUP BY ALL LIMIT 970, 1);

SELECT '-- ROLLUP and CUBE';
SELECT 'a' AS c, number % 2 AS k, count() FROM numbers(4) GROUP BY ALL WITH ROLLUP ORDER BY ALL;
SELECT 'a' AS c, number % 2 AS k, count() FROM numbers(4) GROUP BY c, k WITH ROLLUP ORDER BY ALL;
SELECT 2 AS c, number % 2 AS k, count() FROM numbers(4) GROUP BY ALL WITH ROLLUP ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SELECT 2 AS c, number % 2 AS k, count() FROM numbers(4) GROUP BY c, k WITH ROLLUP ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SELECT 7, count() FROM numbers(3) GROUP BY ALL WITH CUBE ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SELECT 7 AS c, count() FROM numbers(3) GROUP BY c WITH CUBE ORDER BY ALL SETTINGS group_by_use_nulls = 1;

SELECT '-- distributed';
SELECT 'a', count() FROM remote('127.0.0.{1,2}', numbers(0)) GROUP BY ALL;
SELECT count() FROM (SELECT 'a' FROM remote('127.0.0.{1,2}', numbers(10)) GROUP BY ALL);
SELECT 3, number FROM remote('127.0.0.{1,2}', numbers(2)) GROUP BY ALL ORDER BY number;
