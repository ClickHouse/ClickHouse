-- A single tuple GROUP BY key must stay one key in the query sent to the shards.

SELECT (number % 2, number % 3) AS k, count() FROM remote('127.0.0.1,localhost', numbers(6)) GROUP BY tuple(k) ORDER BY k SETTINGS optimize_injective_functions_in_group_by = 0;

SELECT (number % 2, number % 3) AS k, count() FROM remote('127.0.0.1,localhost', numbers(6)) GROUP BY tuple(k) WITH TOTALS ORDER BY k;

SELECT (number % 2, number % 3) AS bc, number % 4 AS m, count() FROM remote('127.0.0.1,localhost', numbers(6)) GROUP BY (bc, m) WITH ROLLUP ORDER BY ALL SETTINGS group_by_use_nulls = 0;

SELECT (number % 2, number % 3) AS k, count() FROM remote('127.0.0.1,localhost', numbers(6)) GROUP BY GROUPING SETS ((tuple(k)), ()) ORDER BY ALL SETTINGS group_by_use_nulls = 0;

SELECT if(1, tuple(a), tuple(0)) AS k, count() FROM remote('127.0.0.1,localhost', view(SELECT number % 3 AS a FROM numbers(10))) GROUP BY k ORDER BY k;

SELECT ((number % 2, 'x'), number % 3) AS k, count() FROM remote('127.0.0.1,localhost', numbers(4)) GROUP BY k WITH TOTALS ORDER BY k;

-- `group_by_unwrap_nested_tuples = 0` keeps `bc` as one key, as before 26.12.
SELECT (number % 2, number % 3) AS bc, number % 4 AS m, count() FROM remote('127.0.0.1,localhost', numbers(6)) GROUP BY (bc, m) WITH ROLLUP ORDER BY ALL SETTINGS group_by_use_nulls = 0, group_by_unwrap_nested_tuples = 0;
SELECT DISTINCT toTypeName(k) FROM (SELECT ((number % 2, number % 3), number % 4) AS k FROM remote('127.0.0.1,localhost', numbers(6)) GROUP BY GROUPING SETS ((k), ()) SETTINGS group_by_use_nulls = 1, group_by_unwrap_nested_tuples = 1);
SELECT DISTINCT toTypeName(k) FROM (SELECT ((number % 2, number % 3), number % 4) AS k FROM remote('127.0.0.1,localhost', numbers(6)) GROUP BY GROUPING SETS ((k), ()) SETTINGS group_by_use_nulls = 1, group_by_unwrap_nested_tuples = 0);
