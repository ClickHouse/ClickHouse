-- The query condition cache records the granules that the conditions of the query reject. A join runtime filter moved ahead of
-- them rejects granules that they would pass.
--  1. join: red if the result changes with the cache on.
--  2. no_join: red if a query with the same conditions and no join misses the granules that the runtime filter rejected.

-- Pinned: the filter is built, by a hash join in the written join order, on one node, and its
-- key skips no granule before the PREWHERE steps run.
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0, join_algorithm = 'hash', query_plan_join_swap_table = 0,
    query_plan_optimize_join_order_limit = 0, enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0,
    enable_join_runtime_filters_index_analysis = 0;
-- Every condition in PREWHERE, a step per condition, which the read may reorder.
SET optimize_move_to_prewhere = 1, query_plan_merge_filters = 1, enable_multiple_prewhere_read_steps = 1,
    allow_reorder_prewhere_conditions = 1;
-- One stream reads the parts in order, in calls of 8 granules, so the later parts see what the earlier ones measured.
SET max_threads = 1, max_block_size = 65536;

DROP TABLE IF EXISTS t_cache;
DROP TABLE IF EXISTS t_keys;

-- Six wide parts of 16 granules of 8192 rows, without statistics, which could change the planned order. `x < ...` passes 95% of
-- every granule, and the runtime filter on `y` rejects every granule but the first, so it moves ahead from the second part on.
CREATE TABLE t_cache (id UInt64, x UInt32 CODEC(NONE), y UInt64 CODEC(NONE)) ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0, auto_statistics_types = '';
SYSTEM STOP MERGES t_cache;
INSERT INTO t_cache SELECT number, intHash32(number), if(number % 131072 < 2048, 0, 1 + intHash64(number)) FROM numbers(0, 131072);
INSERT INTO t_cache SELECT number, intHash32(number), if(number % 131072 < 2048, 0, 1 + intHash64(number)) FROM numbers(131072, 131072);
INSERT INTO t_cache SELECT number, intHash32(number), if(number % 131072 < 2048, 0, 1 + intHash64(number)) FROM numbers(262144, 131072);
INSERT INTO t_cache SELECT number, intHash32(number), if(number % 131072 < 2048, 0, 1 + intHash64(number)) FROM numbers(393216, 131072);
INSERT INTO t_cache SELECT number, intHash32(number), if(number % 131072 < 2048, 0, 1 + intHash64(number)) FROM numbers(524288, 131072);
INSERT INTO t_cache SELECT number, intHash32(number), if(number % 131072 < 2048, 0, 1 + intHash64(number)) FROM numbers(655360, 131072);
CREATE TABLE t_keys (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_keys VALUES (0);

SELECT 'join';
SELECT count(), sum(id) FROM t_cache AS t JOIN t_keys AS k ON t.y = k.k WHERE x < 4080218931
SETTINGS use_query_condition_cache = 0, merge_tree_adaptive_prewhere_step_order = 0;
SELECT count(), sum(id) FROM t_cache AS t JOIN t_keys AS k ON t.y = k.k WHERE x < 4080218931
SETTINGS use_query_condition_cache = 1, merge_tree_adaptive_prewhere_step_order = 1, log_comment = '06375_join';

SELECT 'no_join';
SELECT count(), sum(id) FROM t_cache WHERE x < 4080218931
SETTINGS use_query_condition_cache = 0, merge_tree_adaptive_prewhere_step_order = 0;
SELECT count(), sum(id) FROM t_cache WHERE x < 4080218931
SETTINGS use_query_condition_cache = 1, merge_tree_adaptive_prewhere_step_order = 1;

SYSTEM FLUSH LOGS query_log;
SELECT 'reordered tasks';
SELECT log_comment, ProfileEvents['MergeTreePrewhereConditionsReordered'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06375_join';

DROP TABLE t_cache;
DROP TABLE t_keys;
