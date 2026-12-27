-- The name of a set that is built from a subquery is made of the hash of the subquery, and the initiator of
-- a distributed query finds the result of an aggregate function over `IN` in the block of a shard by this name.
-- A pass that runs after `RemoveUnusedProjectionColumnsPass` can remove the only expression that uses a column
-- of a nested subquery: here it is the argument of `if` that is not chosen. The shard removes this column
-- from the subquery in the query that it receives, and the initiator still has it, so the names differed
-- and the query failed with THERE_IS_NO_COLUMN or NOT_FOUND_COLUMN_IN_BLOCK.
-- Now a shard takes the name of the set from the subquery of `IN` as the initiator made it,
-- and it builds the set from the subquery without the columns that are not used, as before.

DROP TABLE IF EXISTS t_unused_column;
CREATE TABLE t_unused_column (k UInt32, a UInt16, g Int8) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_unused_column SELECT number, number, number % 3 FROM numbers(1000);

SELECT 'distributed';
SELECT g, countIf(k IN (SELECT a FROM (SELECT a, a + 1 AS b FROM t_unused_column WHERE k < 3) WHERE if(1, a > 0, b > 0))) AS c
FROM remote('127.0.0.{1,2}', currentDatabase(), t_unused_column) GROUP BY g ORDER BY g;

SELECT 'distributed, no local replica';
SELECT g, countIf(k IN (SELECT a FROM (SELECT a, a + 1 AS b FROM t_unused_column WHERE k < 3) WHERE if(1, a > 0, b > 0))) AS c
FROM remote('127.0.0.{1,2}', currentDatabase(), t_unused_column) GROUP BY g ORDER BY g
SETTINGS prefer_localhost_replica = 0;

SELECT 'the argument that is chosen is the second one';
SELECT g, countIf(k IN (SELECT a FROM (SELECT a, a + 1 AS b FROM t_unused_column WHERE k < 3) WHERE if(0, b > 0, a > 1))) AS c
FROM remote('127.0.0.{1,2}', currentDatabase(), t_unused_column) GROUP BY g ORDER BY g;

SELECT 'parallel replicas';
SELECT g, countIf(k IN (SELECT a FROM (SELECT a, a + 1 AS b FROM t_unused_column WHERE k < 3) WHERE if(1, a > 0, b > 0))) AS c
FROM t_unused_column GROUP BY g ORDER BY g
SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_plan_based = 0, parallel_replicas_local_plan = 0;

SELECT 'NOT IN';
SELECT g, countIf(k NOT IN (SELECT a FROM (SELECT a, a + 1 AS b FROM t_unused_column WHERE k < 3) WHERE if(1, a > 0, b > 0))) AS c
FROM remote('127.0.0.{1,2}', currentDatabase(), t_unused_column) GROUP BY g ORDER BY g;

SELECT 'a tuple';
SELECT g, countIf((k, k) IN (SELECT a, a FROM (SELECT a, a + 1 AS b FROM t_unused_column WHERE k < 3) WHERE if(1, a > 0, b > 0))) AS c
FROM remote('127.0.0.{1,2}', currentDatabase(), t_unused_column) GROUP BY g ORDER BY g;

SELECT 'a union';
SELECT g, countIf(k IN (SELECT a FROM (SELECT a, a + 1 AS b FROM t_unused_column WHERE k < 3) WHERE if(1, a > 0, b > 0) UNION ALL SELECT 5)) AS c
FROM remote('127.0.0.{1,2}', currentDatabase(), t_unused_column) GROUP BY g ORDER BY g;

SELECT 'the subquery is inside another IN';
SELECT g, countIf(k IN (SELECT a FROM t_unused_column WHERE a IN (SELECT a FROM (SELECT a, a + 1 AS b FROM t_unused_column WHERE k < 3) WHERE if(1, a > 0, b > 0)))) AS c
FROM remote('127.0.0.{1,2}', currentDatabase(), t_unused_column) GROUP BY g ORDER BY g;

SELECT 'two levels of subqueries';
SELECT g, countIf(k IN (SELECT a FROM (SELECT a, b FROM (SELECT a, a + 1 AS b, a + 2 AS c FROM t_unused_column WHERE k < 3) WHERE if(1, a > 0, c > 0)) WHERE if(1, a > 0, b > 0))) AS c
FROM remote('127.0.0.{1,2}', currentDatabase(), t_unused_column) GROUP BY g ORDER BY g;

SELECT 'IN is a key';
SELECT k IN (SELECT a FROM (SELECT a, a + 1 AS b FROM t_unused_column WHERE k < 3) WHERE if(1, a > 0, b > 0)) AS x, count()
FROM remote('127.0.0.{1,2}', currentDatabase(), t_unused_column) GROUP BY x ORDER BY x;

SELECT 'IN is inside a lambda';
SELECT g, countIf(arrayExists(x -> x IN (SELECT a FROM (SELECT a, a + 1 AS b FROM t_unused_column WHERE k < 3) WHERE if(1, a > 0, b > 0)), [k])) AS c
FROM remote('127.0.0.{1,2}', currentDatabase(), t_unused_column) GROUP BY g ORDER BY g;

SELECT 'the unused column is an aggregate function';
SELECT g, countIf(k IN (SELECT a FROM (SELECT a, count() AS b FROM t_unused_column WHERE k < 3 GROUP BY a) WHERE if(1, a > 0, b > 0))) AS c
FROM remote('127.0.0.{1,2}', currentDatabase(), t_unused_column) GROUP BY g ORDER BY g;

SELECT 'WITH TOTALS';
SELECT g, countIf(k IN (SELECT a FROM (SELECT a, a + 1 AS b FROM t_unused_column WHERE k < 3) WHERE if(1, a > 0, b > 0))) AS c
FROM remote('127.0.0.{1,2}', currentDatabase(), t_unused_column) GROUP BY g WITH TOTALS ORDER BY g;

SELECT 'the outer query is a subquery';
SELECT sum(c) FROM (SELECT g, countIf(k IN (SELECT a FROM (SELECT a, a + 1 AS b FROM t_unused_column WHERE k < 3) WHERE if(1, a > 0, b > 0))) AS c
FROM remote('127.0.0.{1,2}', currentDatabase(), t_unused_column) GROUP BY g);

SELECT 'a shard does not calculate the column that is not used';
SELECT g, countIf(k IN (SELECT a FROM (SELECT a, sum(intDiv(1, k)) AS b FROM t_unused_column WHERE k < 3 GROUP BY a) WHERE if(1, a > 0, b > 0))) AS c
FROM remote('127.0.0.{1,2}', currentDatabase(), t_unused_column) GROUP BY g ORDER BY g;

SELECT 'a shard does not calculate the column that is not used, IN is only in WHERE';
SELECT count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_unused_column)
WHERE k IN (SELECT a FROM (SELECT a, sum(intDiv(1, k)) AS b FROM t_unused_column WHERE k < 3 GROUP BY a) WHERE if(1, a > 0, b > 0));

DROP TABLE IF EXISTS t_unused_column_dist;
CREATE TABLE t_unused_column_dist AS t_unused_column ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), t_unused_column);

SELECT 'a shard reads a Distributed table';
SELECT g, countIf(k IN (SELECT a FROM (SELECT a, sum(intDiv(1, k)) AS b FROM t_unused_column WHERE k < 3 GROUP BY a) WHERE if(1, a > 0, b > 0))) AS c
FROM remote('127.0.0.2', currentDatabase(), t_unused_column_dist) GROUP BY g ORDER BY g;

SELECT 'two shards read a Distributed table';
SELECT g, countIf(k IN (SELECT a FROM (SELECT a, sum(intDiv(1, k)) AS b FROM t_unused_column WHERE k < 3 GROUP BY a) WHERE if(1, a > 0, b > 0))) AS c
FROM remote('127.0.0.{1,2}', currentDatabase(), t_unused_column_dist) GROUP BY g ORDER BY g;

SELECT 'a Merge table over a Distributed table';
SELECT g, countIf(k IN (SELECT a FROM (SELECT a, sum(intDiv(1, k)) AS b FROM t_unused_column WHERE k < 3 GROUP BY a) WHERE if(1, a > 0, b > 0))) AS c
FROM merge(currentDatabase(), '^t_unused_column_dist$') GROUP BY g ORDER BY g;

DROP TABLE t_unused_column_dist;
DROP TABLE t_unused_column;
