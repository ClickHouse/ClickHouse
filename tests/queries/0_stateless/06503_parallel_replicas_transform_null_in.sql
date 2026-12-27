DROP TABLE IF EXISTS t_null_key;
CREATE TABLE t_null_key (key Nullable(UInt64)) ENGINE = MergeTree ORDER BY key SETTINGS allow_nullable_key = 1;
INSERT INTO t_null_key VALUES (NULL), (NULL), (1), (2);

-- Force every distributed read through deserialization so a local replica cannot mask lost `NULL` matches.
SET enable_analyzer = 1, enable_parallel_replicas = 1, parallel_replicas_plan_based = 1, max_parallel_replicas = 3,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 0,
    parallel_replicas_min_number_of_rows_per_replica = 0, automatic_parallel_replicas_mode = 0;
SET transform_null_in = 1;

-- The outer query owns both the set built for primary key analysis and the literal set.
SELECT count() FROM (SELECT key FROM t_null_key SETTINGS transform_null_in = 0) WHERE key IN (SELECT NULL UNION ALL SELECT 1);
SELECT count() FROM (SELECT key FROM t_null_key SETTINGS transform_null_in = 0) WHERE key IN (NULL, 1);

-- The read's transfer limit forces the shipping check to consider the subquery plan.
SELECT count() FROM (SELECT key FROM t_null_key SETTINGS transform_null_in = 0, max_rows_to_transfer = 1)
WHERE key IN (SELECT NULL UNION ALL SELECT 1) SETTINGS max_rows_to_transfer = 0;

-- Matching settings and a local read give the same result.
SELECT count() FROM (SELECT key FROM t_null_key) WHERE key IN (SELECT NULL UNION ALL SELECT 1);
SELECT count() > 0 FROM (
    EXPLAIN SELECT count() FROM (SELECT key FROM t_null_key) WHERE key IN (SELECT NULL UNION ALL SELECT 1)
) WHERE explain LIKE '%ReadFromParallelReplicas%';
SELECT count() FROM (SELECT key FROM t_null_key SETTINGS transform_null_in = 0) WHERE key IN (SELECT NULL UNION ALL SELECT 1)
SETTINGS enable_parallel_replicas = 0;

DROP TABLE t_null_key;
