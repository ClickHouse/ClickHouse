-- Tags: no-parallel-replicas
-- no-parallel-replicas: EXPLAIN indexes = 1 shows the key condition of a local read only

SET query_plan_filter_push_down = 1;
-- a separate filter is not pushed through the filter of HAVING
SET query_plan_merge_filters = 1;

DROP TABLE IF EXISTS t_rollup_filter;
CREATE TABLE t_rollup_filter (id UInt32, k UInt32, f Nullable(Float64), v UInt64) ENGINE = MergeTree ORDER BY (id, k) SETTINGS index_granularity = 1;
-- the real groups id = 0 and k = 0 have the same key value as the subtotal rows
INSERT INTO t_rollup_filter SELECT number % 10, number % 3, if(number % 2 = 0, -0., 0.), number FROM numbers(60);

SELECT 'pushed';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT * FROM (SELECT id, k, sum(v) FROM t_rollup_filter GROUP BY ROLLUP(id, k)) WHERE id = 4) WHERE explain LIKE '%Condition:%';
SELECT * FROM (SELECT id, k, sum(v) FROM t_rollup_filter GROUP BY ROLLUP(id, k)) WHERE id = 4 ORDER BY ALL;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT * FROM (SELECT id, k, sum(v) FROM t_rollup_filter GROUP BY CUBE(id, k)) WHERE k = 2) WHERE explain LIKE '%Condition:%';
SELECT * FROM (SELECT id, k, sum(v) FROM t_rollup_filter GROUP BY CUBE(id, k)) WHERE k = 2 ORDER BY ALL;
-- the whole filter rejects id = 0, so both bounds go below
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT * FROM (SELECT id, k, sum(v) FROM t_rollup_filter GROUP BY ROLLUP(id, k)) WHERE id BETWEEN 3 AND 4) WHERE explain LIKE '%Condition:%';
-- a key from a function that cannot throw
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT id + 1 AS a, sum(v) FROM t_rollup_filter GROUP BY ROLLUP(a) HAVING a = 5) WHERE explain LIKE '%Condition:%';
-- only the part of the disjunction on the key
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT * FROM (SELECT id, k, sum(v) AS sv FROM t_rollup_filter GROUP BY ROLLUP(id, k)) WHERE (id = 4 AND sv > 100) OR (id = 5 AND sv > 150)) WHERE explain LIKE '%Condition:%';
SELECT * FROM (SELECT id, k, sum(v) AS sv FROM t_rollup_filter GROUP BY ROLLUP(id, k)) WHERE (id = 4 AND sv > 100) OR (id = 5 AND sv > 150) ORDER BY ALL;
-- the second filter adds its condition below
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT * FROM (SELECT id, k, sum(v) FROM t_rollup_filter GROUP BY ROLLUP(id, k) HAVING k = 2) WHERE id = 4) WHERE explain LIKE '%Condition:%';
SELECT * FROM (SELECT id, k, sum(v) FROM t_rollup_filter GROUP BY ROLLUP(id, k) HAVING k = 2) WHERE id = 4 ORDER BY ALL;
-- k != 1 keeps the subtotal value 0, so only id = 4 goes below
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT * FROM (SELECT id, k, sum(v) FROM t_rollup_filter GROUP BY ROLLUP(id, k)) WHERE id = 4 AND k != 1) WHERE explain LIKE '%Condition:%';
SELECT * FROM (SELECT id, k, sum(v) FROM t_rollup_filter GROUP BY ROLLUP(id, k)) WHERE id = 4 AND k != 1 ORDER BY ALL;
-- intDiv can throw, so it stays above, where k != 1 runs before it
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT * FROM (SELECT id, k, sum(v) FROM t_rollup_filter GROUP BY ROLLUP(id, k)) WHERE id = 4 AND k != 1 AND intDiv(10, toInt64(k) - 1) > 0) WHERE explain LIKE '%Condition:%';
SELECT * FROM (SELECT id, k, sum(v) FROM t_rollup_filter GROUP BY ROLLUP(id, k)) WHERE id = 4 AND k != 1 AND intDiv(10, toInt64(k) - 1) > 0 ORDER BY ALL;
-- the subtotal of id = 4 keeps all its rows
SELECT id, k, grouping(id, k) AS g, sum(v) FROM t_rollup_filter GROUP BY ROLLUP(id, k) HAVING id = 4 AND g = 1 ORDER BY ALL;
-- the condition is the key column itself
SELECT id % 3 AS a, count() FROM t_rollup_filter GROUP BY a WITH ROLLUP HAVING a ORDER BY ALL;

SELECT 'not pushed';
-- the filter keeps the subtotal value 0
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT * FROM (SELECT id, k, sum(v) FROM t_rollup_filter GROUP BY ROLLUP(id, k)) WHERE id = 0) WHERE explain LIKE '%Condition:%';
SELECT * FROM (SELECT id, k, sum(v) FROM t_rollup_filter GROUP BY ROLLUP(id, k)) WHERE id = 0 ORDER BY ALL;
-- one condition on two keys
SELECT * FROM (SELECT id, k, sum(v) FROM t_rollup_filter GROUP BY ROLLUP(id, k)) WHERE id + k = 5 ORDER BY ALL;
-- group_by_use_nulls changes the type of the key
SELECT * FROM (SELECT id, k, sum(v) FROM t_rollup_filter GROUP BY ROLLUP(id, k)) WHERE id = 4 ORDER BY ALL SETTINGS group_by_use_nulls = 1;
-- a filter below the step changes the totals
SELECT * FROM (SELECT id, k, sum(v) FROM t_rollup_filter GROUP BY id, k WITH ROLLUP WITH TOTALS) WHERE id = 4 ORDER BY ALL;
-- the aggregation turns -0 into 0, a copy sees -0 and rejects these rows
SELECT f, count() FROM t_rollup_filter GROUP BY ROLLUP(f) HAVING 1 / f > 0 ORDER BY ALL;
-- a copy changes the subtotal from (0, 2) to (0, 1), and 0 + 1 - 1 is a zero divisor
SELECT number + 1 AS k, count() AS c FROM numbers(2) GROUP BY ROLLUP(k) HAVING intDiv(10, k + c - 1) > 0 AND (k = 1 OR k > 3) ORDER BY ALL;
-- the same division as a column of the filter step
SELECT * FROM (SELECT number + 1 AS k, count() AS c, intDiv(10, k + c - 1) AS d FROM numbers(2) GROUP BY CUBE(k)) WHERE k = 1 OR k > 3 ORDER BY ALL SETTINGS query_plan_split_filter = 0;
-- a copy merges with intDiv and goes below the join, to the row of r with number = 0
SELECT intDiv(10, r.number) AS k, count() FROM numbers(1, 1) AS l INNER JOIN numbers(2) AS r ON l.number = r.number GROUP BY ROLLUP(k) HAVING k = 10 ORDER BY ALL SETTINGS enable_join_runtime_filters = 0;
-- a copy leaves 1 row in the block, and blockSize() - 1 is a zero divisor
SELECT number + 1 AS k, sum(intDiv(10, blockSize() - 1)) FROM numbers(5) GROUP BY ROLLUP(k) HAVING k = 3 ORDER BY ALL SETTINGS max_threads = 1;
-- the prewhere sleeps 60 ms for the block of 60 rows and throws, with a copy the read skips most granules
SELECT id, count() FROM t_rollup_filter PREWHERE sleepEachRow(0.001) = 0 GROUP BY ROLLUP(id) HAVING id = 4 ORDER BY ALL SETTINGS max_threads = 1, function_sleep_max_microseconds_per_block = 30000; -- { serverError TOO_SLOW }
-- below the aggregation the key is a constant, above it the key is a full column
SELECT k, count() FROM (SELECT toUInt64(1) AS k FROM numbers(10)) GROUP BY ROLLUP(k) HAVING k != 0 AND NOT isConstant(k) ORDER BY ALL;
-- the filter sleeps 4 seconds for 40 groups and throws, a copy of k = 1 leaves 1 group
SELECT k, count() FROM (SELECT number + 1 AS k FROM numbers(40)) GROUP BY ROLLUP(k) HAVING k + sleepEachRow(0.1) > 0 AND k = 1 ORDER BY ALL SETTINGS max_threads = 1, max_block_size = 1000, function_sleep_max_microseconds_per_block = 3000000; -- { serverError TOO_SLOW }
-- the same for a default that the read computes for the parts without the column
ALTER TABLE t_rollup_filter ADD COLUMN big_block UInt8 DEFAULT blockSize() > 20;
SELECT id, sum(big_block) FROM t_rollup_filter GROUP BY ROLLUP(id) HAVING id = 4 ORDER BY ALL SETTINGS max_threads = 1;

DROP TABLE t_rollup_filter;
