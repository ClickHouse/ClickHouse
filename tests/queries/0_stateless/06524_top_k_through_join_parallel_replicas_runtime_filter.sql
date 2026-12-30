-- The local plan of plan-based parallel replicas is optimized again after the runtime filters are added,
-- so the top-K is pushed below a join whose keys are already calculated.

DROP TABLE IF EXISTS p;
DROP TABLE IF EXISTS b;
DROP TABLE IF EXISTS b64;
DROP TABLE IF EXISTS c;

CREATE TABLE p (id UInt64, k UInt32, v UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE b (k UInt32) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE b64 (k UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE c (k UInt32) ENGINE = MergeTree ORDER BY tuple();

-- `p` must be the smallest table: the join order, which uses the statistics, puts the LEFT JOIN on top and swaps its sides.
SET materialize_statistics_on_insert = 1;
INSERT INTO p SELECT number, number, number FROM numbers(10);
INSERT INTO b SELECT number FROM numbers(1000);
INSERT INTO b64 SELECT number FROM numbers(1000);
INSERT INTO c SELECT number FROM numbers(1000);

SET automatic_parallel_replicas_mode = 0, enable_parallel_replicas = 1, max_parallel_replicas = 3,
    parallel_replicas_for_non_replicated_merge_tree = 1,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_plan_based = 1, parallel_replicas_local_plan = 1;
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0, query_plan_top_k_through_join = 1,
    query_plan_max_limit_for_top_k_optimization = 1000, use_statistics = 1,
    query_plan_join_swap_table = 'auto', query_plan_optimize_join_order_limit = 10, query_plan_optimize_join_order_randomize = 0;

SELECT 'keys of different types';
SELECT p.id FROM p LEFT JOIN b64 ON p.k = b64.k INNER JOIN c ON p.k = c.k ORDER BY p.v, p.id LIMIT 5;

SELECT 'keys of the same type';
SELECT p.id FROM p LEFT JOIN b ON p.k = b.k INNER JOIN c ON p.k = c.k ORDER BY p.v, p.id LIMIT 5;

DROP TABLE p;
DROP TABLE b;
DROP TABLE b64;
DROP TABLE c;
