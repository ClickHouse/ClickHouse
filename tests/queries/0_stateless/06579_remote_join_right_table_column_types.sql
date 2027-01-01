-- Tags: shard, distributed

-- A remote table in a distributed JOIN is read through a subquery. `join_use_nulls` and `group_by_use_nulls`
-- make the uses of its columns `Nullable`, but not the columns that the subquery reads.
-- https://github.com/ClickHouse/ClickHouse/issues/149017

CREATE TABLE t_l (k UInt16) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_r (k UInt16, p Tuple(x UInt8)) ENGINE = MergeTree ORDER BY k;
CREATE TABLE d_r AS t_r ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_r);
INSERT INTO t_l VALUES (1), (2);
INSERT INTO t_r VALUES (1, tuple(1)), (2, tuple(2));

SELECT 'totals, local tables';
SELECT b.k, count() FROM t_l AS a INNER JOIN t_r AS b ON a.k = b.k
GROUP BY b.k WITH ROLLUP WITH TOTALS ORDER BY ALL
SETTINGS group_by_use_nulls = 1, group_by_use_nulls_with_totals = 0;

SELECT 'totals, ROLLUP';
SELECT b.k, count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_l) AS a INNER JOIN remote('127.0.0.1', currentDatabase(), t_r) AS b ON a.k = b.k
GROUP BY b.k WITH ROLLUP WITH TOTALS ORDER BY ALL
SETTINGS group_by_use_nulls = 1, group_by_use_nulls_with_totals = 0;

SELECT 'totals, CUBE';
SELECT b.p.x, b.k + 1, count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_l) AS a INNER JOIN remote('127.0.0.1', currentDatabase(), t_r) AS b ON a.k = b.k
GROUP BY b.p.x, b.k + 1 WITH CUBE WITH TOTALS ORDER BY ALL
SETTINGS group_by_use_nulls = 1, group_by_use_nulls_with_totals = 0;

SELECT 'totals, GLOBAL JOIN';
SELECT b.k, count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_l) AS a GLOBAL INNER JOIN remote('127.0.0.1', currentDatabase(), t_r) AS b ON a.k = b.k
GROUP BY b.k WITH ROLLUP WITH TOTALS ORDER BY ALL
SETTINGS group_by_use_nulls = 1, group_by_use_nulls_with_totals = 0;

SELECT 'map in WHERE';
SELECT b.k, count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_l) AS a INNER JOIN remote('127.0.0.1', currentDatabase(), t_r) AS b ON a.k = b.k
WHERE map(b.k, 1)[b.k] = 1
GROUP BY b.k WITH ROLLUP ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

SELECT 'lambda that captures the key';
SELECT b.k, arrayMap(x -> x + b.k, [1, 2]) AS m, count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_l) AS a INNER JOIN remote('127.0.0.1', currentDatabase(), t_r) AS b ON a.k = b.k
GROUP BY b.k, m WITH ROLLUP ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

SELECT 'map in ON, LEFT JOIN';
SELECT b.k FROM remote('127.0.0.{1,2}', currentDatabase(), t_l) AS a LEFT JOIN remote('127.0.0.1', currentDatabase(), t_r) AS b ON a.k = b.k AND map(b.k, 1)[b.k] = 1
ORDER BY ALL
SETTINGS join_use_nulls = 1;

SELECT 'map in ON, Distributed right table';
SELECT b.k FROM remote('127.0.0.{1,2}', currentDatabase(), t_l) AS a LEFT JOIN d_r AS b ON a.k = b.k AND map(b.k, 1)[b.k] = 1
ORDER BY ALL
SETTINGS join_use_nulls = 1;

SELECT 'map in ON, GLOBAL RIGHT JOIN, the left table is read through a subquery';
SELECT a.k, b.k FROM remote('127.0.0.{1,2}', currentDatabase(), t_l) AS a GLOBAL RIGHT JOIN remote('127.0.0.1', currentDatabase(), t_r) AS b ON a.k = b.k AND map(a.k, 1)[a.k] = 1
ORDER BY ALL
SETTINGS join_use_nulls = 1;

DROP TABLE d_r, t_l, t_r;
