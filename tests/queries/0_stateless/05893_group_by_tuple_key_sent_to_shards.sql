-- The shards must get the same GROUP BY keys as the initiator: every `tuple` level of a key is unwrapped.

SELECT (number % 2, number % 3) AS k, count() FROM remote('127.0.0.1,localhost', numbers(6)) GROUP BY tuple(k) ORDER BY k SETTINGS optimize_injective_functions_in_group_by = 0;

SELECT (number % 2, number % 3) AS k, count() FROM remote('127.0.0.1,localhost', numbers(6)) GROUP BY tuple(k) WITH TOTALS ORDER BY k;

SELECT (number % 2, number % 3) AS bc, number % 4 AS m, count() FROM remote('127.0.0.1,localhost', numbers(6)) GROUP BY (bc, m) WITH ROLLUP ORDER BY ALL;

SELECT (number % 2, number % 3) AS k, count() FROM remote('127.0.0.1,localhost', numbers(6)) GROUP BY GROUPING SETS ((tuple(k)), ()) ORDER BY ALL;

SELECT if(1, tuple(a), tuple(0)) AS k, count() FROM remote('127.0.0.1,localhost', view(SELECT number % 3 AS a FROM numbers(10))) GROUP BY k ORDER BY k;

SELECT (number % 2, number % 3) AS bc, count() FROM remote('127.0.0.1,localhost', numbers(6)) GROUP BY tuple(bc) WITH CUBE ORDER BY ALL;

SELECT ((number % 2, number % 3), number % 4) AS x, count() FROM remote('127.0.0.1,localhost', numbers(12)) GROUP BY tuple(x) WITH ROLLUP ORDER BY ALL;

SELECT if(1, tuple(a), tuple(0)) AS k, count() FROM remote('127.0.0.1,localhost', view(SELECT number % 3 AS a FROM numbers(10))) GROUP BY k WITH ROLLUP ORDER BY ALL;

SELECT if(1, tuple(a), tuple(0)) AS k, grouping(k), count() FROM remote('127.0.0.1,localhost', view(SELECT number % 3 AS a FROM numbers(10))) GROUP BY k ORDER BY k;

-- Such a ROLLUP key stays unfolded, but FROM, PREWHERE and WHERE are still folded.
CREATE TABLE t_05893 (a UInt64, p String) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_05893 SELECT number, toString(number) FROM numbers(10);

SELECT if(1, tuple(a), tuple(0)) AS k, count() FROM remote('127.0.0.1,localhost', currentDatabase(), t_05893) WHERE if(1, a < 3, a < 2) GROUP BY k ORDER BY k SETTINGS force_primary_key = 1;

SELECT if(1, tuple(a), tuple(0)) AS k, count() FROM remote('127.0.0.1,localhost', currentDatabase(), t_05893) WHERE if(1, a < 3, a < 2) GROUP BY k WITH ROLLUP ORDER BY ALL SETTINGS force_primary_key = 1;

SELECT if(1, tuple(a), tuple(0)) AS k, count() FROM t_05893 PREWHERE if(1, a < 3, a < 2) GROUP BY k WITH ROLLUP ORDER BY ALL SETTINGS force_primary_key = 1;

SELECT count() FROM (EXPLAIN actions = 1 SELECT if(1, tuple(l.a), tuple(0)) AS k, count() FROM t_05893 AS l JOIN t_05893 AS r ON if(1, l.a = r.a, 0) GROUP BY k WITH ROLLUP) WHERE explain ILIKE '%Type: cross%';

-- A plain GROUP BY folds it, so the discarded branch is neither evaluated nor read.
SELECT if(1, tuple(a), tuple(arrayElement([a], 0))) AS k, count() FROM remote('127.0.0.1,localhost', currentDatabase(), t_05893) GROUP BY k ORDER BY k;

SELECT a % 2 AS g, if(1, tuple(a), tuple(arrayElement([a], 0))) AS k, grouping(g), count() FROM remote('127.0.0.1,localhost', currentDatabase(), t_05893) GROUP BY g, k ORDER BY k;

SELECT sum(if(1, a, cityHash64(p))) AS s FROM remote('127.0.0.1,localhost', currentDatabase(), t_05893) GROUP BY if(1, tuple(a), tuple(0)) ORDER BY s SETTINGS max_columns_to_read = 1;

DROP TABLE t_05893;
