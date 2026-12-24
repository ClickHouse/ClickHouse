-- the top-k filter before a join lowers its threshold with later blocks and collects it from small blocks

SET query_plan_top_k_through_join = 1, use_top_k_dynamic_filtering = 1, join_use_nulls = 0;
SET query_plan_join_swap_table = 'true', query_plan_optimize_join_order_randomize = 0, join_algorithm = 'parallel_hash',
    enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0,
    enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0,
    query_plan_max_limit_for_top_k_optimization = 1000, max_threads = 1, max_block_size = 65536;

DROP TABLE IF EXISTS items;
DROP TABLE IF EXISTS small_items;
DROP TABLE IF EXISTS facts;
CREATE TABLE items (id UInt64, k UInt64) ENGINE = Memory;
CREATE TABLE small_items (id UInt64, k UInt64) ENGINE = Memory;
CREATE TABLE facts (id UInt64, item UInt64) ENGINE = MergeTree ORDER BY id;

-- the first block has only large keys
INSERT INTO items SELECT number, 1000000 + number FROM numbers(1000);
INSERT INTO items SELECT 1000 + number, number FROM numbers(9000);
-- three blocks of five rows
INSERT INTO small_items SELECT number, 100 + number FROM numbers(5);
INSERT INTO small_items SELECT 5 + number, number FROM numbers(5);
INSERT INTO small_items SELECT 10 + number, 50 + number FROM numbers(5);
INSERT INTO facts SELECT number, number % 10000 FROM numbers(40000);

SELECT i.k, f.id FROM items AS i LEFT JOIN facts AS f ON f.item = i.id ORDER BY i.k, f.id LIMIT 3;
SELECT i.k, f.id FROM small_items AS i LEFT JOIN facts AS f ON f.item = i.id ORDER BY i.k, f.id LIMIT 8;

-- 3 rows of each block of items go to the join, and 5, 5 and 3 rows of the blocks of small_items
SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['JoinBuildTableRowCount'] FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND query LIKE 'SELECT i.k, f.id FROM %'
ORDER BY event_time_microseconds;

DROP TABLE items;
DROP TABLE small_items;
DROP TABLE facts;
