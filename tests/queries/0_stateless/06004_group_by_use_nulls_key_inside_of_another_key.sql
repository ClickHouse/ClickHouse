-- With `group_by_use_nulls`, an expression equal to a `GROUP BY` key is the key after the aggregation.
-- The form that a key has after the aggregation depends on the forms of the keys inside of it,
-- so these have to be known first, whatever the order of the keys is. The key inside is not always in the tree of the key:
-- it can be inside of a function that is a constant before the aggregation (`y + isNull(a)`, where `a` is a key
-- that is not Nullable), and it can be written in another way there (`x + toUInt8(1 + 1)` as a key and `x + 2` inside of another key).
-- Otherwise the key is not found, and the expression is calculated again from the Nullable keys.

SET group_by_use_nulls = 1;

SELECT 'ROLLUP';
WITH x + isNull(x) AS a, y + isNull(a) AS b SELECT b, grouping(b), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY ROLLUP(b, a, x, y) ORDER BY ALL;
WITH x + isNull(x) AS a, y + isNull(a) AS b SELECT b, grouping(b), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY ROLLUP(b, a, x, y) ORDER BY ALL SETTINGS enable_identifier_resolve_cache = 0;

SELECT 'CUBE';
WITH x + isNull(x) AS a, y + isNull(a) AS b SELECT b, grouping(b), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY CUBE(b, a, x, y) ORDER BY ALL;

SELECT 'GROUPING SETS';
WITH x + isNull(x) AS a, y + isNull(a) AS b SELECT b, grouping(b), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY GROUPING SETS ((b), (a, x, y)) ORDER BY ALL;
WITH x + isNull(x) AS a, y + isNull(a) AS b SELECT b, grouping(b), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY GROUPING SETS ((b, a, x, y), (b, a, x), (b, a), (b), ()) ORDER BY ALL;

SELECT 'GROUP BY ALL';
WITH x + isNull(x) AS a SELECT y + isNull(a) AS b, a, x, y, count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY ALL WITH ROLLUP ORDER BY ALL;

SELECT 'the key inside is larger, in both orders';
WITH x + 1 + 2 + 3 + isNull(x) AS a, y + isNull(a) AS b SELECT b, grouping(b), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY ROLLUP(b, a, x, y) ORDER BY ALL;
WITH x + 1 + 2 + 3 + isNull(x) AS a, y + isNull(a) AS b SELECT b, grouping(b), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY ROLLUP(a, b, x, y) ORDER BY ALL;

SELECT 'a key inside of a constant of a key inside of a constant of a key, in both orders';
WITH x + isNull(x) AS a, y + isNull(a) AS b, y + x + isNull(b) AS c SELECT c, grouping(c), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY ROLLUP(c, b, a, x, y) ORDER BY ALL;
WITH x + isNull(x) AS a, y + isNull(a) AS b, y + x + isNull(b) AS c SELECT c, grouping(c), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY ROLLUP(c, y, x, a, b) ORDER BY ALL;

SELECT 'the key inside is written in another way';
WITH x + toUInt8(1 + 1) AS a, (x + 2) * y AS b SELECT b, grouping(b), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY ROLLUP(b, a, x, y) ORDER BY ALL;
WITH x + toUInt8(1 + 1) AS a, (x + 2) * y AS b SELECT b, grouping(b), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY ROLLUP(b, x, y, a) ORDER BY ALL;
WITH x + 2 AS a, (x + toUInt8(1 + 1)) * y AS b SELECT b, grouping(b), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY ROLLUP(b, a, x, y) ORDER BY ALL;

SELECT 'a key inside of a key inside of a key, each of them is written in another way';
WITH x + toUInt8(1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 - 6) AS a, (x + 2) * toUInt8(1 + 1 + 1 + 1 - 1) AS b, (x + 2) * 3 + y AS c SELECT c, grouping(c), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY ROLLUP(c, b, a, x, y) ORDER BY ALL;
WITH x + toUInt8(1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 - 6) AS a, (x + 2) * toUInt8(1 + 1 + 1 + 1 - 1) AS b, (x + 2) * 3 + y AS c SELECT a, b, c, grouping(a, b, c), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY CUBE(c, b, a) ORDER BY ALL;

SELECT 'the key inside of a constant is written in another way';
WITH x + toUInt8(1 + 1 + 1 + 1 + 1 + 1 - 4) AS a, y + isNull(x + toUInt8(3 - 1)) AS b SELECT b, grouping(b), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY ROLLUP(b, a, x, y) ORDER BY ALL;
WITH x + toUInt8(1 + 1 + 1 + 1 + 1 + 1 - 4) AS a, y + isNull(x + 2) AS b SELECT b, grouping(b), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY ROLLUP(b, a, x, y) ORDER BY ALL;
WITH x + 2 AS a, y + isNull(x + toUInt8(3 - 1)) AS b SELECT b, grouping(b), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY ROLLUP(b, a, x, y) ORDER BY ALL;

SELECT 'a constant with another value after the aggregation';
WITH x + isNull(x) AS a, concat(toTypeName(a), ' ', toString(y)) AS b SELECT b, grouping(b), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY ROLLUP(b, a, x, y) ORDER BY ALL;
WITH x + isNull(x) AS a, [toString(y), toString(isNullable(a)), toTypeName(a)] AS b SELECT b, grouping(b), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY ROLLUP(b, a, x, y) ORDER BY ALL;

SELECT 'the constant is in a lambda';
WITH x + isNull(x) AS a, arrayMap(v -> (v, isNull(a), toTypeName(a)), [y]) AS b SELECT b, grouping(b), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY ROLLUP(b, a, x, y) ORDER BY ALL;
WITH arrayMap(v -> v + isNull(v), [x]) AS a, y + isNull(a) AS b SELECT b, grouping(b), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY ROLLUP(b, a, x, y) ORDER BY ALL;

SELECT 'the values and the types of both keys';
WITH x + isNull(x) AS a, y + isNull(a) AS b SELECT a, b, toTypeName(a), toTypeName(b), grouping(a, b), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(2)) GROUP BY ROLLUP(b, a, x, y) ORDER BY ALL;

SELECT 'the key is used in an aggregate function and in HAVING';
WITH x + isNull(x) AS a, y + isNull(a) AS b SELECT b, grouping(b), sum(b), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(2)) GROUP BY ROLLUP(b, a, x, y) HAVING b IS NOT NULL OR grouping(b) = 1 ORDER BY ALL;

SELECT 'without the setting';
WITH x + isNull(x) AS a, y + isNull(a) AS b SELECT b, grouping(b), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY ROLLUP(b, a, x, y) ORDER BY ALL SETTINGS group_by_use_nulls = 0;
