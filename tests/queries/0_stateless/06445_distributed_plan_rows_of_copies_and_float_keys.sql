-- 1. A shuffle hashes the bits of a float key, and a merge join compares the values, so `NaN` or `-0.` and `0.` can match in
--    different tasks. A distributed plan must not shuffle by such a key for a merge join.
-- 2. A read whose `PREWHERE` has random values must not run again in each task.

SET make_distributed_plan = 1, distributed_plan_execute_locally = 1, enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET param__internal_cascades_cluster_node_count = 4;
SET max_rows_to_group_by = 0, distributed_plan_max_rows_to_broadcast = 0, distributed_plan_default_shuffle_join_bucket_count = 4;
SET query_plan_optimize_join_order_randomize = 0;

DROP TABLE IF EXISTS float_left;
DROP TABLE IF EXISTS float_right;
CREATE TABLE float_left (x Float64, i UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 4;
CREATE TABLE float_right (y Float64, k UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 4;
INSERT INTO float_left SELECT if(number % 2 = 0, 0., number), number FROM numbers(100);
INSERT INTO float_right SELECT if(number % 2 = 0, -0., number), number FROM numbers(100);

SELECT '-- merge joins with a float key';
SELECT count() FROM float_left JOIN float_right ON x = y SETTINGS join_algorithm = 'full_sorting_merge', enable_cascades_optimizer = 0;
SELECT count() FROM float_left JOIN float_right ON x = y SETTINGS join_algorithm = 'full_sorting_merge', enable_cascades_optimizer = 1;
SELECT count() FROM float_left JOIN float_right ON x = y AND i = k SETTINGS join_algorithm = 'full_sorting_merge', enable_cascades_optimizer = 0;
SELECT count() FROM float_left FULL JOIN float_right ON x = y SETTINGS join_algorithm = 'full_sorting_merge', enable_cascades_optimizer = 0;
SELECT '-- an integer key is still split';
SELECT count() FROM float_left JOIN float_right ON i = k SETTINGS join_algorithm = 'full_sorting_merge', enable_cascades_optimizer = 0;
EXPLAIN distributed = 1 SELECT count() FROM float_left JOIN float_right ON i = k SETTINGS join_algorithm = 'full_sorting_merge', enable_cascades_optimizer = 0;

DROP TABLE float_left;
DROP TABLE float_right;

DROP TABLE IF EXISTS random_big;
DROP TABLE IF EXISTS random_small;
CREATE TABLE random_big (a UInt64) ENGINE = MergeTree ORDER BY a;
CREATE TABLE random_small (a UInt64) ENGINE = MergeTree ORDER BY a;
INSERT INTO random_big SELECT number FROM numbers(1000000);
INSERT INTO random_small SELECT number FROM numbers(100);

SELECT '-- each row of the large table gets the same rows of the small table';
SELECT count() = 1000000 * uniqExact(z)
FROM (SELECT random_big.a, z FROM random_big, (SELECT a AS z FROM random_small PREWHERE (a + rand()) % 2 = 0) AS t)
SETTINGS enable_cascades_optimizer = 1;

DROP TABLE random_big;
DROP TABLE random_small;
