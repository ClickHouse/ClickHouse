-- a join with a filter after it drops rows of its preserved side, so no top-k filter goes before it

SET query_plan_top_k_through_join = 1, use_top_k_dynamic_filtering = 1, join_use_nulls = 0;
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0, query_plan_split_filter = 0,
    query_plan_optimize_join_order_algorithm = 'dpsub', query_plan_join_swap_table = 'false',
    query_plan_optimize_join_order_randomize = 0, join_algorithm = 'hash', max_threads = 1,
    enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

DROP TABLE IF EXISTS a;
DROP TABLE IF EXISTS b;
DROP TABLE IF EXISTS c;
CREATE TABLE a (id UInt64, v UInt64) ENGINE = Memory;
CREATE TABLE b (id UInt64, k UInt64) ENGINE = Memory;
CREATE TABLE c (id UInt64) ENGINE = Memory;
INSERT INTO a SELECT number % 20, number % 20 + 1 FROM numbers(200);
INSERT INTO b SELECT number, number FROM numbers(20);
INSERT INTO c SELECT number % 20 FROM numbers(200);

-- the condition on a.v rejects every row of b with k below 10
SELECT b.k, a.v FROM a RIGHT JOIN b ON a.id = b.id INNER JOIN c ON b.id = c.id AND (a.v = 0 OR a.v >= 11)
ORDER BY b.k, a.v LIMIT 3;

DROP TABLE a;
DROP TABLE b;
DROP TABLE c;
