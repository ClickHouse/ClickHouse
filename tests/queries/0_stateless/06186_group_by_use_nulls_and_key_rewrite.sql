-- with group_by_use_nulls a GROUP BY key is read after aggregation through a Nullable copy, which must keep NULL on the rolled-up rows: https://github.com/ClickHouse/ClickHouse/issues/131623

SET optimize_and_compare_chain = 1;
SET optimize_redundant_comparisons = 1;

SELECT (x < y) AND (y < 5) AS e, count() FROM (SELECT number % 4 AS x, number % 6 AS y FROM numbers(12)) GROUP BY ROLLUP((x < y) AND (y < 5)) ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SELECT (x < y) AND (y < 5) AS e, count() FROM (SELECT number % 4 AS x, number % 6 AS y FROM numbers(12)) GROUP BY CUBE((x < y) AND (y < 5)) ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SELECT (x < y) AND (y < 5) AS e, count() FROM (SELECT number % 4 AS x, number % 6 AS y FROM numbers(12)) GROUP BY GROUPING SETS (((x < y) AND (y < 5)), ()) ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SELECT countIf(e IS NULL), countIf(e), count() FROM (SELECT x, y, (x < y) AND (y < 5) AS e FROM (SELECT number % 4 AS x, number % 6 AS y FROM numbers(12)) GROUP BY ROLLUP(x, y, (x < y) AND (y < 5))) SETTINGS group_by_use_nulls = 1;
SELECT (x != 1) AND (x != 2) AND (x != 3) AS e, count() FROM (SELECT number % 4 AS x FROM numbers(8)) GROUP BY ROLLUP((x != 1) AND (x != 2) AND (x != 3)) ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SELECT countIf(e IS NULL), countIf(e), count() FROM (SELECT x, (x != 1) AND (x != 2) AND (x != 3) AS e FROM (SELECT number % 4 AS x FROM numbers(8)) GROUP BY ROLLUP(x, (x != 1) AND (x != 2) AND (x != 3))) SETTINGS group_by_use_nulls = 1;
SELECT (x > 1) AND (x > 2) AS e, count() FROM (SELECT number % 4 AS x FROM numbers(8)) GROUP BY ROLLUP((x > 1) AND (x > 2)) ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SELECT countIf(e IS NULL), countIf(e), count() FROM (SELECT x, (x > 1) AND (x > 2) AS e FROM (SELECT number % 4 AS x FROM numbers(8)) GROUP BY ROLLUP(x, (x > 1) AND (x > 2))) SETTINGS group_by_use_nulls = 1;
-- a key that cannot hold is still NULL on the rolled-up row
SELECT (x = 1) AND (x = 2) AS e, count() FROM (SELECT number % 4 AS x FROM numbers(8)) GROUP BY ROLLUP((x = 1) AND (x = 2)) ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SELECT (number > 1 AND number > 3) AS r, count() FROM numbers(6) GROUP BY r WITH ROLLUP ORDER BY r SETTINGS group_by_use_nulls = 1;
SELECT x AND (u < 300) AS e, count() FROM (SELECT number AS x, toUInt8(number) AS u FROM numbers(8)) GROUP BY ROLLUP(x AND (u < 300)) ORDER BY ALL SETTINGS group_by_use_nulls = 1;
