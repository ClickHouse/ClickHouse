-- A plan-based parallel replicas fragment carries the `transform_null_in` and the size limits of its sets, so a replica builds a set
-- of a subquery with its own `SETTINGS` as the initiator does, and not with the settings of the coordinated read.
-- https://github.com/ClickHouse/ClickHouse/issues/144855

DROP TABLE IF EXISTS t_set_settings;
CREATE TABLE t_set_settings (k UInt64, v Nullable(UInt64)) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_set_settings SELECT number, if(number % 5 = 0, NULL, number % 7) FROM numbers(1000);

SET enable_analyzer = 1, enable_parallel_replicas = 1, parallel_replicas_plan_based = 1, automatic_parallel_replicas_mode = 0,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_min_number_of_rows_per_replica = 0,
    query_plan_join_swap_table = 'false', transform_null_in = 0;

-- The same results as on a single server, with and without the local replica.
SELECT 'transform_null_in of a tuple set on the broadcast side';
SELECT countIf(b.k != 0) FROM t_set_settings AS a
ALL LEFT JOIN (SELECT k FROM t_set_settings WHERE v IN (NULL, 1) SETTINGS transform_null_in = 1) AS b USING k
SETTINGS enable_parallel_replicas = 0;
SELECT countIf(b.k != 0) FROM t_set_settings AS a
ALL LEFT JOIN (SELECT k FROM t_set_settings WHERE v IN (NULL, 1) SETTINGS transform_null_in = 1) AS b USING k
SETTINGS parallel_replicas_local_plan = 0;
SELECT countIf(b.k != 0) FROM t_set_settings AS a
ALL LEFT JOIN (SELECT k FROM t_set_settings WHERE v IN (NULL, 1) SETTINGS transform_null_in = 1) AS b USING k
SETTINGS parallel_replicas_local_plan = 1;

SELECT 'transform_null_in of a subquery set on the broadcast side';
SELECT countIf(b.k != 0) FROM t_set_settings AS a
ALL LEFT JOIN (SELECT k FROM t_set_settings WHERE v IN (SELECT v FROM t_set_settings WHERE k < 10) SETTINGS transform_null_in = 1) AS b USING k
SETTINGS enable_parallel_replicas = 0;
SELECT countIf(b.k != 0) FROM t_set_settings AS a
ALL LEFT JOIN (SELECT k FROM t_set_settings WHERE v IN (SELECT v FROM t_set_settings WHERE k < 10) SETTINGS transform_null_in = 1) AS b USING k
SETTINGS parallel_replicas_local_plan = 0;
SELECT countIf(b.k != 0) FROM t_set_settings AS a
ALL LEFT JOIN (SELECT k FROM t_set_settings WHERE v IN (SELECT v FROM t_set_settings WHERE k < 10) SETTINGS transform_null_in = 1) AS b USING k
SETTINGS parallel_replicas_local_plan = 1;

SELECT 'max_rows_in_set of a tuple set on the broadcast side';
SELECT count() FROM t_set_settings AS a
ALL LEFT JOIN (SELECT k FROM t_set_settings WHERE v IN (1, 2, 3) SETTINGS max_rows_in_set = 100) AS b USING k
SETTINGS enable_parallel_replicas = 0, max_rows_in_set = 1;
SELECT count() FROM t_set_settings AS a
ALL LEFT JOIN (SELECT k FROM t_set_settings WHERE v IN (1, 2, 3) SETTINGS max_rows_in_set = 100) AS b USING k
SETTINGS parallel_replicas_local_plan = 0, max_rows_in_set = 1;

SELECT 'transform_null_in of an outer set over a derived table with other settings';
-- The subquery set is shipped as its plan here, and the tuple set as its values above.
SELECT count() FROM (SELECT k, v FROM t_set_settings SETTINGS transform_null_in = 0)
WHERE v IN (SELECT v FROM t_set_settings WHERE k < 300) SETTINGS enable_parallel_replicas = 0, transform_null_in = 1;
SELECT count() FROM (SELECT k, v FROM t_set_settings SETTINGS transform_null_in = 0)
WHERE v IN (SELECT v FROM t_set_settings WHERE k < 300) SETTINGS parallel_replicas_local_plan = 0, transform_null_in = 1;
SELECT count() FROM (SELECT k, v FROM t_set_settings SETTINGS transform_null_in = 0)
WHERE v IN (SELECT v FROM t_set_settings WHERE k < 300) SETTINGS parallel_replicas_local_plan = 1, transform_null_in = 1;

-- The join with the set of other settings is shipped.
SELECT 'a set with other settings is shipped';
WITH groupArray(explain) AS e, arrayFirstIndex(x -> x LIKE '%ReadFromParallelReplicas%', e) AS split
SELECT split > 0, arrayExists(x -> x LIKE '%Join%', arraySlice(e, split + 1))
FROM (EXPLAIN SELECT countIf(b.k != 0) FROM t_set_settings AS a
    ALL LEFT JOIN (SELECT k FROM t_set_settings WHERE v IN (NULL, 1) SETTINGS transform_null_in = 1) AS b USING k
    SETTINGS parallel_replicas_local_plan = 0);

DROP TABLE t_set_settings;
