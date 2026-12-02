-- With `group_by_use_nulls`, an expression equal to a `GROUP BY` key is the key after the aggregation.
-- A key has another form after the aggregation, where the keys inside of it are Nullable, and an expression is found by this form.
-- A constant of a key that is calculated from another key (`x + isNull(x)`, `x + length(toTypeName(x))`, where `x` is a key
-- that is not Nullable) is another constant after the aggregation, or not a constant. If there is such a key,
-- a function is compared with the keys as both are before the aggregation, where the constants are the same.

SET group_by_use_nulls = 1;

SELECT 'the value that the constant has after the aggregation: not the key';
SELECT x + toUInt64(16) AS s, x + length(toTypeName(x)) AS k, count() FROM (SELECT number AS x FROM numbers(2)) GROUP BY ROLLUP(k, x) ORDER BY ALL;
SELECT x + toUInt64(16) AS s, count() FROM (SELECT number AS x FROM numbers(2)) GROUP BY ROLLUP(x + length(toTypeName(x)), x) ORDER BY ALL;
SELECT x + toUInt8(1) AS s, x + isNullable(x) AS k, count() FROM (SELECT number AS x FROM numbers(2)) GROUP BY ROLLUP(k, x) ORDER BY ALL;
SELECT concat(toString(x), 'Nullable(UInt64)') AS s, concat(toString(x), toTypeName(x)) AS k, count() FROM (SELECT number AS x FROM numbers(2)) GROUP BY CUBE(k, x) ORDER BY ALL;

SELECT 'the value that the constant has before the aggregation: the key';
SELECT x + toUInt64(6) AS s, toTypeName(s), x + length(toTypeName(x)) AS k, count() FROM (SELECT number AS x FROM numbers(2)) GROUP BY ROLLUP(k, x) ORDER BY ALL;
SELECT x + toUInt8(0) AS s, x + isNullable(x) AS k, count() FROM (SELECT number AS x FROM numbers(2)) GROUP BY ROLLUP(k, x) ORDER BY ALL;
SELECT x + 0 AS s, x + isNull(x) AS k, toTypeName(s), count() FROM (SELECT number AS x FROM numbers(2)) GROUP BY ROLLUP(k, x) ORDER BY ALL;
SELECT x + isNull(x + 0) AS s, toTypeName(s), count() FROM (SELECT number AS x FROM numbers(2)) GROUP BY ROLLUP(x + isNull(x), x) ORDER BY ALL;
SELECT x + 0 AS s, x + isNull(x) AS k, count() FROM (SELECT number AS x FROM numbers(2)) GROUP BY GROUPING SETS ((k, x), (k), ()) ORDER BY ALL;

SELECT 'the type of the expression is the type of the key';
SELECT ifNull(x, 5) + toUInt64(6) AS s, toTypeName(s), count() FROM (SELECT number AS x FROM numbers(2)) GROUP BY ROLLUP(ifNull(x, 5) + length(toTypeName(x)), x) ORDER BY ALL;
SELECT ifNull(x, 5) + toUInt8(0) AS s, toTypeName(s), count() FROM (SELECT number AS x FROM numbers(2)) GROUP BY ROLLUP(ifNull(x, 5) + isNull(x), x) ORDER BY ALL;
SELECT assumeNotNull(x) + toUInt64(6) AS s, toTypeName(s), count() FROM (SELECT number AS x FROM numbers(2)) GROUP BY CUBE(assumeNotNull(x) + length(toTypeName(x)), x) ORDER BY ALL;

SELECT 'a key that is a constant after the aggregation';
SELECT x, if(isNullable(x), 1, x) AS k, toTypeName(k), count() FROM (SELECT number % 2 AS x FROM numbers(4)) GROUP BY ROLLUP(k, x) ORDER BY ALL;

SELECT 'the key inside of other expressions';
SELECT (x + isNull(x)) * 2 AS m, m + 1 AS n, toTypeName(m), count() FROM (SELECT number AS x FROM numbers(2)) GROUP BY ROLLUP(x + isNull(x), x) ORDER BY ALL;
SELECT x + isNull(x) AS k, sum(x + isNull(x)), max(k), count() FROM (SELECT number AS x FROM numbers(3)) GROUP BY ROLLUP(k, x) HAVING k IS NOT NULL OR x IS NULL ORDER BY ALL;
SELECT x + isNull(x) AS k, arrayMap(a -> a + k, [1, 2]), arrayMap(a -> a + isNull(a), [x]), count() FROM (SELECT number AS x FROM numbers(2)) GROUP BY ROLLUP(k, x) ORDER BY ALL;
SELECT x + isNull(x) AS k, row_number() OVER (PARTITION BY k ORDER BY x), count() FROM (SELECT number AS x FROM numbers(3)) GROUP BY ROLLUP(k, x) ORDER BY ALL;
SELECT x + isNull(x) AS k, k IN (SELECT number FROM numbers(2)), count() FROM (SELECT number AS x FROM numbers(3)) GROUP BY ROLLUP(k, x) ORDER BY ALL;
WITH (a -> a + isNull(a)) AS f SELECT f(x) AS k, f(x) + 1, toTypeName(f(x)), count() FROM (SELECT number AS x FROM numbers(2)) GROUP BY ROLLUP(f(x), x) ORDER BY ALL;

SELECT 'the names of the subqueries';
SELECT (SELECT 1), x + isNull(x) AS k, (SELECT 2) + x, (SELECT 3) + (x + isNull(x)), count() FROM (SELECT number AS x FROM numbers(2)) GROUP BY ROLLUP(k, x) ORDER BY ALL FORMAT TSVWithNames;

SELECT 'an expression that depends on the type after the aggregation';
SELECT x + isNull(x) AS k, toTypeName(x), isNullable(x), x IS NULL, throwIf(NOT isNullable(x)), count() FROM (SELECT number AS x FROM numbers(2)) GROUP BY ROLLUP(k, x) ORDER BY ALL;

-- The copy of a key is not made with the functions instead of the constants: the functions share their arguments,
-- so it would have 2^16 nodes.
SELECT 'the functions that the constants are calculated from share their arguments';
WITH isNull(number) AS a0, a0 + a0 AS a1, a1 + a1 AS a2, a2 + a2 AS a3, a3 + a3 AS a4, a4 + a4 AS a5, a5 + a5 AS a6, a6 + a6 AS a7, a7 + a7 AS a8, a8 + a8 AS a9, a9 + a9 AS a10, a10 + a10 AS a11, a11 + a11 AS a12, a12 + a12 AS a13, a13 + a13 AS a14, a14 + a14 AS a15 SELECT count() FROM numbers(1) GROUP BY number + a15 WITH ROLLUP SETTINGS max_memory_usage = '64M';
WITH isNull(number) AS a0, a0 + a0 AS a1, a1 + a1 AS a2, a2 + a2 AS a3, a3 + a3 AS a4, a4 + a4 AS a5, a5 + a5 AS a6, a6 + a6 AS a7, a7 + a7 AS a8, a8 + a8 AS a9, a9 + a9 AS a10, a10 + a10 AS a11, a11 + a11 AS a12, a12 + a12 AS a13, a13 + a13 AS a14, a14 + a14 AS a15 SELECT count() FROM numbers(1) GROUP BY number + a15 WITH CUBE SETTINGS max_memory_usage = '64M';
WITH isNull(number) AS a0, a0 + a0 AS a1, a1 + a1 AS a2, a2 + a2 AS a3, a3 + a3 AS a4, a4 + a4 AS a5, a5 + a5 AS a6, a6 + a6 AS a7, a7 + a7 AS a8, a8 + a8 AS a9, a9 + a9 AS a10, a10 + a10 AS a11, a11 + a11 AS a12, a12 + a12 AS a13, a13 + a13 AS a14, a14 + a14 AS a15 SELECT count() FROM numbers(1) GROUP BY GROUPING SETS ((number + a15), ()) SETTINGS max_memory_usage = '64M';
WITH isNull(number) AS a0, a0 + a0 AS a1, a1 + a1 AS a2, a2 + a2 AS a3, a3 + a3 AS a4, a4 + a4 AS a5, a5 + a5 AS a6, a6 + a6 AS a7, a7 + a7 AS a8, a8 + a8 AS a9, a9 + a9 AS a10, a10 + a10 AS a11, a11 + a11 AS a12, a12 + a12 AS a13, a13 + a13 AS a14, a14 + a14 AS a15 SELECT count() FROM numbers(1) GROUP BY ROLLUP(number + a15, number) SETTINGS max_memory_usage = '64M';
WITH isNull(number) AS a0, a0 + a0 AS a1, a1 + a1 AS a2, a2 + a2 AS a3, a3 + a3 AS a4, a4 + a4 AS a5, a5 + a5 AS a6, a6 + a6 AS a7, a7 + a7 AS a8, a8 + a8 AS a9, a9 + a9 AS a10, a10 + a10 AS a11, a11 + a11 AS a12, a12 + a12 AS a13, a13 + a13 AS a14, a14 + a14 AS a15 SELECT number + a15 AS k, grouping(k), count() FROM numbers(1) GROUP BY ROLLUP(k, number) ORDER BY ALL SETTINGS max_memory_usage = '64M';
WITH length(toTypeName(number)) AS a0, a0 + a0 AS a1, a1 + a1 AS a2, a2 + a2 AS a3, a3 + a3 AS a4, a4 + a4 AS a5, a5 + a5 AS a6, a6 + a6 AS a7, a7 + a7 AS a8, a8 + a8 AS a9, a9 + a9 AS a10, a10 + a10 AS a11, a11 + a11 AS a12, a12 + a12 AS a13, a13 + a13 AS a14, a14 + a14 AS a15 SELECT number + a15 AS k, count() FROM numbers(1) GROUP BY ROLLUP(k, number) ORDER BY ALL SETTINGS max_memory_usage = '64M';

SELECT 'without the setting';
SELECT x + toUInt64(6) AS s, toTypeName(s), x + length(toTypeName(x)) AS k, count() FROM (SELECT number AS x FROM numbers(2)) GROUP BY ROLLUP(k, x) ORDER BY ALL SETTINGS group_by_use_nulls = 0;
