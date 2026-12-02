-- With `group_by_use_nulls`, an expression equal to a `GROUP BY` key is the key after the aggregation.
-- The form that a key has after the aggregation depends on the forms of the keys inside of it,
-- so these have to be known first, whatever the order of the keys is and however the key inside is written
-- (`x + toUInt8(1 + 1)` as a key and `x + 2` inside of another key).
-- Otherwise the key is not found, and the expression is calculated again from the Nullable keys.

SET group_by_use_nulls = 1;

SELECT 'a key inside of a key inside of a key, in every order';
WITH x + 1 AS a, a * 2 AS b, b + y AS c SELECT a, b, c, grouping(a, b, c), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY ROLLUP(c, b, a, x, y) ORDER BY ALL;
WITH x + 1 AS a, a * 2 AS b, b + y AS c SELECT a, b, c, grouping(a, b, c), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY ROLLUP(a, b, c, x, y) ORDER BY ALL;
WITH x + 1 AS a, a * 2 AS b, b + y AS c SELECT a, b, c, grouping(a, b, c), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY ROLLUP(b, c, y, a, x) ORDER BY ALL;
WITH x + 1 AS a, a * 2 AS b, b + y AS c SELECT a, b, c, grouping(a, b, c), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY CUBE(c, b, a) ORDER BY ALL;
WITH x + 1 AS a, a * 2 AS b, b + y AS c SELECT a, b, c, grouping(a, b, c), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY GROUPING SETS ((c, b), (a, x), (b), ()) ORDER BY ALL;

SELECT 'the key inside is written in another way';
WITH x + toUInt8(1 + 1) AS a, (x + 2) * y AS b SELECT b, grouping(b), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY ROLLUP(b, a, x, y) ORDER BY ALL;
WITH x + toUInt8(1 + 1) AS a, (x + 2) * y AS b SELECT b, grouping(b), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY ROLLUP(b, x, y, a) ORDER BY ALL;
WITH x + 2 AS a, (x + toUInt8(1 + 1)) * y AS b SELECT b, grouping(b), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY ROLLUP(b, a, x, y) ORDER BY ALL;

SELECT 'a key inside of a key inside of a key, each of them is written in another way';
WITH x + toUInt8(1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 - 6) AS a, (x + 2) * toUInt8(1 + 1 + 1 + 1 - 1) AS b, (x + 2) * 3 + y AS c SELECT c, grouping(c), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY ROLLUP(c, b, a, x, y) ORDER BY ALL;
WITH x + toUInt8(1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 - 6) AS a, (x + 2) * toUInt8(1 + 1 + 1 + 1 - 1) AS b, (x + 2) * 3 + y AS c SELECT a, b, c, grouping(a, b, c), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY CUBE(c, b, a) ORDER BY ALL;

SELECT 'a constant inside of a key';
SELECT x, x + (1 + 1) AS e, toTypeName(e), count() FROM (SELECT number % 3 AS x FROM numbers(6)) GROUP BY ROLLUP(e, x) ORDER BY ALL;
SELECT x, x + ((SELECT 1) + 1) AS e, toTypeName(e), count() FROM (SELECT number % 3 AS x FROM numbers(6)) GROUP BY ROLLUP(e, x) ORDER BY ALL;
SELECT x, x + (1 IN (SELECT 1)) AS e, toTypeName(e), count() FROM (SELECT number % 3 AS x FROM numbers(6)) GROUP BY ROLLUP(e, x) ORDER BY ALL;
SELECT x, CAST(x, 'UInt' || '16') AS e, toTypeName(e), count() FROM (SELECT number % 3 AS x FROM numbers(6)) GROUP BY ROLLUP(e, x) ORDER BY ALL;

SELECT 'a Nullable key inside of a key';
SELECT x, if(x IS NULL, 'n/a', toString(x)) AS e, count() FROM (SELECT if(number % 3 = 0, NULL, number % 3) AS x FROM numbers(6)) GROUP BY ROLLUP(e, x) ORDER BY ALL;

SELECT 'without the setting';
WITH x + 1 AS a, a * 2 AS b, b + y AS c SELECT a, b, c, grouping(a, b, c), count() FROM (SELECT number AS x, number + 10 AS y FROM numbers(1)) GROUP BY ROLLUP(c, b, a, x, y) ORDER BY ALL SETTINGS group_by_use_nulls = 0;
