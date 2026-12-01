-- `query_plan_join_shard_by_partitions`: a JOIN of two tables partitioned by the same function of the
-- join keys is executed partition by partition. The results must not change, and the join must be
-- sharded only when equal join keys are guaranteed to be in partitions with the same ID.

SET enable_analyzer = 1;
SET max_threads = 4;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
-- The other sharding pass takes the joins it can shard first.
SET query_plan_join_shard_by_pk_ranges = 0;
-- The order of the sides of a join depends on randomized settings (`query_plan_join_swap_table`,
-- `query_plan_optimize_join_order_randomize`), so the plan checks print the keys of `Sharding` sorted.
-- A join which may spill to disk (`SpillingHashJoin`) is not sharded.
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;

DROP TABLE IF EXISTS jbp_l;
DROP TABLE IF EXISTS jbp_r;

CREATE TABLE jbp_l (d Date, k UInt32, v UInt64) ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY v;
CREATE TABLE jbp_r (d Date, k UInt32, w UInt64) ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY w;

-- The left table has months 1..6, the right one 3..8, two parts per partition.
INSERT INTO jbp_l SELECT toDate('2026-01-01') + number % 181, number % 7, number FROM numbers(1000);
INSERT INTO jbp_l SELECT toDate('2026-01-01') + number % 181, number % 7, number + 1000 FROM numbers(1000);
INSERT INTO jbp_r SELECT toDate('2026-03-01') + number % 184, number % 5, number FROM numbers(1000);
INSERT INTO jbp_r SELECT toDate('2026-03-01') + number % 184, number % 5, number + 1000 FROM numbers(1000);

SELECT 'plan';
SELECT arraySort(extractAll(explain, '__table\\d+\\.\\w+')) FROM (EXPLAIN actions = 1 SELECT * FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.d = r.d)
WHERE explain LIKE '%Sharding%'
SETTINGS query_plan_join_shard_by_partitions = 1, join_algorithm = 'hash';
SELECT arraySort(extractAll(explain, '__table\\d+\\.\\w+')) FROM (EXPLAIN actions = 1 SELECT * FROM jbp_l AS l FULL JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k)
WHERE explain LIKE '%Sharding%'
SETTINGS query_plan_join_shard_by_partitions = 1, join_algorithm = 'parallel_hash';
-- Filters and expressions between the read and the join keep the partitions.
SELECT arraySort(extractAll(explain, '__table\\d+\\.\\w+')) FROM (EXPLAIN actions = 1 SELECT * FROM (SELECT d, v FROM jbp_l WHERE v % 3 = 0) AS l LEFT JOIN (SELECT d AS dd, w + 1 AS w FROM jbp_r) AS r ON l.d = r.dd)
WHERE explain LIKE '%Sharding%'
SETTINGS query_plan_join_shard_by_partitions = 1, join_algorithm = 'hash';
-- A partition key over a column which is not a join key: not sharded.
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.k = r.k)
WHERE explain LIKE '%Sharding%'
SETTINGS query_plan_join_shard_by_partitions = 1, join_algorithm = 'hash';

SELECT 'results';
-- Every query runs with the optimization off and on, the two rows must be equal.
SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 0, join_algorithm = 'hash';
SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 1, join_algorithm = 'hash';

SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l LEFT JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 0, join_algorithm = 'parallel_hash';
SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l LEFT JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 1, join_algorithm = 'parallel_hash';

SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l RIGHT JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 0, join_algorithm = 'hash';
SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l RIGHT JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 1, join_algorithm = 'hash';

SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l FULL JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 0, join_algorithm = 'hash';
SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l FULL JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 1, join_algorithm = 'hash';

SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l FULL JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 0, join_algorithm = 'hash', join_use_nulls = 1;
SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l FULL JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 1, join_algorithm = 'hash', join_use_nulls = 1;

SELECT count(), sum(cityHash64(l.d, v)) FROM jbp_l AS l LEFT ANTI JOIN jbp_r AS r ON l.d = r.d
SETTINGS query_plan_join_shard_by_partitions = 0, join_algorithm = 'hash';
SELECT count(), sum(cityHash64(l.d, v)) FROM jbp_l AS l LEFT ANTI JOIN jbp_r AS r ON l.d = r.d
SETTINGS query_plan_join_shard_by_partitions = 1, join_algorithm = 'hash';

SELECT count(), sum(cityHash64(r.d, w)) FROM jbp_l AS l RIGHT SEMI JOIN jbp_r AS r ON l.d = r.d
SETTINGS query_plan_join_shard_by_partitions = 0, join_algorithm = 'hash';
SELECT count(), sum(cityHash64(r.d, w)) FROM jbp_l AS l RIGHT SEMI JOIN jbp_r AS r ON l.d = r.d
SETTINGS query_plan_join_shard_by_partitions = 1, join_algorithm = 'hash';

-- `ANY` picks any of the matching rows, compare only the columns it determines.
SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k)) FROM jbp_l AS l ANY LEFT JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 0, join_algorithm = 'hash';
SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k)) FROM jbp_l AS l ANY LEFT JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 1, join_algorithm = 'hash';

-- Subqueries with filters and expressions over the reads.
SELECT count(), sum(cityHash64(l.d, v, r.dd, r.w)) FROM (SELECT d, v FROM jbp_l WHERE v % 3 = 0) AS l LEFT JOIN (SELECT d AS dd, w + 1 AS w FROM jbp_r) AS r ON l.d = r.dd
SETTINGS query_plan_join_shard_by_partitions = 0, join_algorithm = 'hash';
SELECT count(), sum(cityHash64(l.d, v, r.dd, r.w)) FROM (SELECT d, v FROM jbp_l WHERE v % 3 = 0) AS l LEFT JOIN (SELECT d AS dd, w + 1 AS w FROM jbp_r) AS r ON l.d = r.dd
SETTINGS query_plan_join_shard_by_partitions = 1, join_algorithm = 'hash';

-- Self join.
SELECT count(), sum(cityHash64(a.v, b.v)) FROM jbp_l AS a INNER JOIN jbp_l AS b ON a.d = b.d AND a.k = b.k
SETTINGS query_plan_join_shard_by_partitions = 0, join_algorithm = 'hash';
SELECT count(), sum(cityHash64(a.v, b.v)) FROM jbp_l AS a INNER JOIN jbp_l AS b ON a.d = b.d AND a.k = b.k
SETTINGS query_plan_join_shard_by_partitions = 1, join_algorithm = 'hash';

DROP TABLE jbp_l;
DROP TABLE jbp_r;
