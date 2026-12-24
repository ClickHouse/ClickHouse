-- the top-k filter before a join sees only the rows that passed the where below it

SET explain_query_plan_default = 'legacy';
SET query_plan_top_k_through_join = 1, use_top_k_dynamic_filtering = 1, join_use_nulls = 0;
SET query_plan_join_swap_table = 'true', query_plan_optimize_join_order_randomize = 0, join_algorithm = 'parallel_hash',
    enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0,
    enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0,
    query_plan_max_limit_for_top_k_optimization = 1000, max_threads = 1, max_block_size = 65536;
SET query_plan_merge_filters = 0, short_circuit_function_evaluation = 'disable', optimize_move_to_prewhere = 0;

DROP TABLE IF EXISTS items;
DROP TABLE IF EXISTS facts;
CREATE TABLE items (id UInt64, k UInt64, keep UInt8) ENGINE = Memory;
CREATE TABLE facts (id UInt64, b UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO items SELECT number, number, number >= 10 FROM numbers(4096);
INSERT INTO facts SELECT number % 4096, number FROM numbers(65536);

-- the three smallest keys are 0, 1 and 2, but no row with them passes the where
SELECT countIf(explain LIKE '%Top-K filter before JOIN%') FROM (EXPLAIN
    SELECT l.id, r.b FROM items AS l LEFT JOIN facts AS r ON r.id = l.id WHERE l.keep = 1 ORDER BY l.k, r.b LIMIT 3);
SELECT l.id, r.b FROM items AS l LEFT JOIN facts AS r ON r.id = l.id WHERE l.keep = 1 ORDER BY l.k, r.b LIMIT 3;

DROP TABLE items;
DROP TABLE facts;
