-- The shards must get the same GROUP BY keys as the initiator: every `tuple` level of a key is unwrapped.

SELECT (number % 2, number % 3) AS k, count() FROM remote('127.0.0.1,localhost', numbers(6)) GROUP BY tuple(k) ORDER BY k SETTINGS optimize_injective_functions_in_group_by = 0;

SELECT (number % 2, number % 3) AS k, count() FROM remote('127.0.0.1,localhost', numbers(6)) GROUP BY tuple(k) WITH TOTALS ORDER BY k;

SELECT (number % 2, number % 3) AS bc, number % 4 AS m, count() FROM remote('127.0.0.1,localhost', numbers(6)) GROUP BY (bc, m) WITH ROLLUP ORDER BY ALL;

SELECT (number % 2, number % 3) AS k, count() FROM remote('127.0.0.1,localhost', numbers(6)) GROUP BY GROUPING SETS ((tuple(k)), ()) ORDER BY ALL;

SELECT if(1, tuple(a), tuple(0)) AS k, count() FROM remote('127.0.0.1,localhost', view(SELECT number % 3 AS a FROM numbers(10))) GROUP BY k ORDER BY k;

SELECT (number % 2, number % 3) AS bc, count() FROM remote('127.0.0.1,localhost', numbers(6)) GROUP BY tuple(bc) WITH CUBE ORDER BY ALL;

SELECT ((number % 2, number % 3), number % 4) AS x, count() FROM remote('127.0.0.1,localhost', numbers(12)) GROUP BY tuple(x) WITH ROLLUP ORDER BY ALL;

SELECT if(1, tuple(a), tuple(0)) AS k, count() FROM remote('127.0.0.1,localhost', view(SELECT number % 3 AS a FROM numbers(10))) GROUP BY k WITH ROLLUP ORDER BY ALL;
