-- `EXPLAIN distributed = 1` prints the plan of every replica when parallel replicas use a custom key.
DROP TABLE IF EXISTS t_explain_custom_key;
CREATE TABLE t_explain_custom_key (k UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_explain_custom_key SELECT number FROM numbers(10);

SET enable_parallel_replicas = 1, max_parallel_replicas = 3, automatic_parallel_replicas_mode = 0, serialize_query_plan = 0,
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_custom_key = 'k',
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
-- The filter by the key stays a step of its own.
SET explain_query_plan_default = 'legacy', optimize_move_to_prewhere = 0, query_plan_optimize_prewhere = 0;

SET parallel_replicas_mode = 'custom_key_sampling';
SELECT trim(explain) AS line FROM (EXPLAIN distributed = 1, actions = 1 SELECT k FROM t_explain_custom_key) WHERE line LIKE 'Filter column:%' ORDER BY line;
SELECT trim(explain) AS line FROM (EXPLAIN distributed = 1, actions = 1
    SELECT k FROM cluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase(), t_explain_custom_key)) WHERE line LIKE 'Filter column:%' ORDER BY line;
SELECT count() FROM (EXPLAIN PIPELINE distributed = 1 SELECT k FROM t_explain_custom_key) WHERE explain LIKE '%(ReadFromMergeTree)%';

SET parallel_replicas_mode = 'custom_key_range';
SELECT trim(explain) AS line FROM (EXPLAIN distributed = 1, actions = 1 SELECT k FROM t_explain_custom_key) WHERE line LIKE 'Filter column:%' ORDER BY line;

DROP TABLE t_explain_custom_key;
