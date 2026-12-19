-- with group_by_use_nulls a GROUP BY key is read after aggregation through a Nullable copy, which is rewritten like the key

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
-- the key folds to a constant, which stays on the rolled-up row like a literal constant key: https://github.com/ClickHouse/ClickHouse/issues/120835
SELECT (x = 1) AND (x = 2) AS e, count() FROM (SELECT number % 4 AS x FROM numbers(8)) GROUP BY ROLLUP((x = 1) AND (x = 2)) ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SELECT (number > 1 AND number > 3) AS r, count() FROM numbers(6) GROUP BY r WITH ROLLUP ORDER BY r SETTINGS group_by_use_nulls = 1;
SELECT x AND (u < 300) AS e, count() FROM (SELECT number AS x, toUInt8(number) AS u FROM numbers(8)) GROUP BY ROLLUP(x AND (u < 300)) ORDER BY ALL SETTINGS group_by_use_nulls = 1;
-- the copy is rewritten too; an and with a Nullable operand is not
SELECT countIf(explain ILIKE '%function_name: indexHint%') FROM (EXPLAIN QUERY TREE SELECT (x < y) AND (y < 5) AS e, count() FROM (SELECT number % 4 AS x, number % 6 AS y FROM numbers(12)) GROUP BY ROLLUP((x < y) AND (y < 5)) SETTINGS group_by_use_nulls = 1);
SELECT countIf(explain ILIKE '%function_name: notIn,%') FROM (EXPLAIN QUERY TREE SELECT (x != 1) AND (x != 2) AND (x != 3) AS e, count() FROM (SELECT number % 4 AS x FROM numbers(8)) GROUP BY ROLLUP((x != 1) AND (x != 2) AND (x != 3)) SETTINGS group_by_use_nulls = 1);
SELECT countIf(explain ILIKE '%function_name: greater,%' AND explain ILIKE '%result_type: Nullable(UInt8)%') FROM (EXPLAIN QUERY TREE SELECT (x > 1) AND (x > 2) AS e, count() FROM (SELECT number % 4 AS x FROM numbers(8)) GROUP BY ROLLUP((x > 1) AND (x > 2)) SETTINGS group_by_use_nulls = 1);
SELECT countIf(explain ILIKE '%function_name: _CAST,%' AND explain ILIKE '%result_type: Nullable(UInt8)%') FROM (EXPLAIN QUERY TREE SELECT (x > 1) AND (x > 2) AS e, count() FROM (SELECT toLowCardinality(number % 4) AS x FROM numbers(8)) GROUP BY ROLLUP((x > 1) AND (x > 2)) SETTINGS group_by_use_nulls = 1, allow_suspicious_low_cardinality_types = 1);
SELECT countIf(explain ILIKE '%function_name: notEquals,%' AND explain ILIKE '%result_type: Nullable(UInt8)%') FROM (EXPLAIN QUERY TREE SELECT x AND (u < 300) AS e, count() FROM (SELECT number AS x, toUInt8(number) AS u FROM numbers(8)) GROUP BY ROLLUP(x AND (u < 300)) SETTINGS group_by_use_nulls = 1);
SELECT countIf(explain ILIKE '%function_name: indexHint%') FROM (EXPLAIN QUERY TREE SELECT (x < y) AND (y < 5) AND n FROM (SELECT number % 4 AS x, number % 6 AS y, toNullable(toUInt8(number % 2)) AS n FROM numbers(12)));
SELECT countIf(explain ILIKE '%function_name: notIn,%') FROM (EXPLAIN QUERY TREE SELECT (x != 1) AND (x != 2) AND (x != 3) AND n FROM (SELECT number % 4 AS x, toNullable(toUInt8(number % 2)) AS n FROM numbers(8)));
