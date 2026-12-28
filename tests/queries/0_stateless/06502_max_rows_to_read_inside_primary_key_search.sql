-- `max_rows_to_read` is checked while the primary key of a part is searched, and the parts in other threads stop once one part fails.

SET use_query_condition_cache = 0, use_statistics = 0, use_statistics_for_part_pruning = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, distributed_index_analysis = 0;
SET merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0, merge_tree_coarse_index_granularity = 8, merge_tree_generic_exclusion_search_max_steps = 0;
-- Reading in intersecting layers reads some rows twice.
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;
SET use_skip_indexes = 1, use_skip_indexes_on_data_read = 0, optimize_use_projections = 1, force_primary_key_reverse_order = 0;
SET log_queries = 1, log_queries_probability = 1, log_profile_events = 1;
SET max_insert_threads = 1, max_block_size = 200000, min_insert_block_size_rows = 200000, min_insert_block_size_bytes = 0, async_insert = 0;

DROP TABLE IF EXISTS t_one;
DROP TABLE IF EXISTS t_proj;
DROP TABLE IF EXISTS t_skip;
DROP TABLE IF EXISTS t_two;

-- A compact part can have a compressed block for each mark and column, which is slow to write, so all the parts here are wide.
-- For `v = 1000` the search selects 199 of the 800 marks, one row each.
CREATE TABLE t_one (id UInt64, v UInt64, x UInt64) ENGINE = MergeTree ORDER BY (id, v)
SETTINGS index_granularity = 1, min_bytes_for_wide_part = 0, index_granularity_bytes = '10Mi', primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 1, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_one SELECT intDiv(number, 8), if(number % 8 = 7, 2000, number % 8), number FROM numbers(800);

-- The limit is checked again while reading. `EXPLAIN ESTIMATE` does not read, so there only the analysis can reject the query.
SELECT 'one part';
SELECT sum(x) FROM t_one WHERE v = 1000 SETTINGS max_rows_to_read = 199;
EXPLAIN ESTIMATE SELECT sum(x) FROM t_one WHERE v = 1000 SETTINGS max_rows_to_read = 198; -- { serverError TOO_MANY_ROWS }
SELECT sum(x) FROM t_one WHERE v = 1000 SETTINGS max_rows_to_read = 100, log_comment = '06502_one'; -- { serverError TOO_MANY_ROWS }

SELECT 'ranges merged across gaps';
SELECT sum(x) FROM t_one WHERE v = 1000 SETTINGS merge_tree_min_rows_for_seek = 100, max_rows_to_read = 793;
EXPLAIN ESTIMATE SELECT sum(x) FROM t_one WHERE v = 1000 SETTINGS merge_tree_min_rows_for_seek = 100, max_rows_to_read = 792; -- { serverError TOO_MANY_ROWS }

SELECT 'step limit';
SELECT sum(x) FROM t_one WHERE v = 1000 SETTINGS merge_tree_generic_exclusion_search_max_steps = 500, max_rows_to_read = 288;
EXPLAIN ESTIMATE SELECT sum(x) FROM t_one WHERE v = 1000 SETTINGS merge_tree_generic_exclusion_search_max_steps = 500, max_rows_to_read = 287; -- { serverError TOO_MANY_ROWS }
SELECT sum(x) FROM t_one WHERE v = 1000 SETTINGS merge_tree_generic_exclusion_search_max_steps = 10000, max_rows_to_read = 100, log_comment = '06502_steps'; -- { serverError TOO_MANY_ROWS }

SELECT 'max_rows_to_read_leaf';
SELECT sum(x) FROM remote('127.0.0.1', currentDatabase(), t_one) WHERE v = 1000 SETTINGS max_rows_to_read_leaf = 199;
SELECT sum(x) FROM remote('127.0.0.1', currentDatabase(), t_one) WHERE v = 1000 SETTINGS max_rows_to_read_leaf = 100, prefer_localhost_replica = 1, log_comment = '06502_leaf'; -- { serverError TOO_MANY_ROWS }

SELECT 'projection';
CREATE TABLE t_proj (id UInt64, v UInt64, x UInt64, PROJECTION p (SELECT id, v, x ORDER BY v)) ENGINE = MergeTree ORDER BY (id, v)
SETTINGS index_granularity = 1, min_bytes_for_wide_part = 0, index_granularity_bytes = '10Mi', primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 1, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_proj SELECT * FROM t_one;
SELECT sum(x) FROM t_proj WHERE v = 1000 SETTINGS max_rows_to_read = 100;

SELECT 'skip index';
CREATE TABLE t_skip (id UInt64, v UInt64, x UInt64, INDEX i x TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY (id, v)
SETTINGS index_granularity = 1, min_bytes_for_wide_part = 0, index_granularity_bytes = '10Mi', primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 1, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_skip SELECT * FROM t_one;
SELECT sum(x) FROM t_skip WHERE v = 1000 AND x < 50 SETTINGS max_rows_to_read = 100;

-- The long part selects 24998 rows in about 200000 steps, the short one all its 40000 rows in one step.
CREATE TABLE t_two (id UInt64, v UInt64, x UInt64) ENGINE = MergeTree ORDER BY (id, v)
SETTINGS index_granularity = 1, min_bytes_for_wide_part = 0, index_granularity_bytes = '10Mi', primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 1, add_minmax_index_for_numeric_columns = 0;
SYSTEM STOP MERGES t_two;
INSERT INTO t_two SELECT intDiv(number, 8), number % 8, number FROM numbers(200000);
INSERT INTO t_two SELECT 0, 1000, number FROM numbers(40000);

SELECT 'two parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 't_two' AND active;
SELECT rows FROM (EXPLAIN ESTIMATE SELECT sum(x) FROM t_two WHERE v = 1000 AND id > 0 SETTINGS max_rows_to_read = 30000);

SET max_threads = 2, max_threads_min_free_memory_per_thread = 0, max_threads_for_indexes = 2, use_concurrency_control = 0;

SELECT sum(x) FROM t_two WHERE v = 1000 SETTINGS max_rows_to_read = 30000, log_comment = '06502_two'; -- { serverError TOO_MANY_ROWS }
SELECT sum(x) FROM t_two WHERE v = 1000 SETTINGS max_rows_to_read = 30000, log_comment = '06502_two'; -- { serverError TOO_MANY_ROWS }
SELECT sum(x) FROM t_two WHERE v = 1000 SETTINGS max_rows_to_read = 30000, log_comment = '06502_two'; -- { serverError TOO_MANY_ROWS }
SELECT sum(x) FROM t_two WHERE v = 1000 SETTINGS max_rows_to_read = 30000, log_comment = '06502_two'; -- { serverError TOO_MANY_ROWS }
SELECT sum(x) FROM t_two WHERE v = 1000 SETTINGS max_rows_to_read = 30000, log_comment = '06502_two'; -- { serverError TOO_MANY_ROWS }

-- With a skip index the rows are not counted during the search, so only the failure of the short part can stop the long one.
ALTER TABLE t_two ADD INDEX i x TYPE minmax;
SELECT sum(x) FROM t_two WHERE v = 1000 AND x < 1000000 SETTINGS max_rows_to_read = 30000, log_comment = '06502_two_skip'; -- { serverError TOO_MANY_ROWS }
SELECT sum(x) FROM t_two WHERE v = 1000 AND x < 1000000 SETTINGS max_rows_to_read = 30000, log_comment = '06502_two_skip'; -- { serverError TOO_MANY_ROWS }
SELECT sum(x) FROM t_two WHERE v = 1000 AND x < 1000000 SETTINGS max_rows_to_read = 30000, log_comment = '06502_two_skip'; -- { serverError TOO_MANY_ROWS }
SELECT sum(x) FROM t_two WHERE v = 1000 AND x < 1000000 SETTINGS max_rows_to_read = 30000, log_comment = '06502_two_skip'; -- { serverError TOO_MANY_ROWS }
SELECT sum(x) FROM t_two WHERE v = 1000 AND x < 1000000 SETTINGS max_rows_to_read = 30000, log_comment = '06502_two_skip'; -- { serverError TOO_MANY_ROWS }

SYSTEM FLUSH LOGS query_log;

-- `IndexGenericExclusionSearchAlgorithm` counts only the searches that ran to their end.
SELECT log_comment, ProfileEvents['IndexGenericExclusionSearchAlgorithm'], 'of', ProfileEvents['FilteringMarksWithPrimaryKeyProcessedMarks'], 'marks'
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type != 'QueryStart' AND log_comment IN ('06502_leaf', '06502_one', '06502_steps')
ORDER BY log_comment;

-- A thread can start too late to analyze its part at the same time, so one such run is enough.
SELECT log_comment, count(), countIf(ProfileEvents['IndexGenericExclusionSearchAlgorithm'] = 1 AND ProfileEvents['FilteringMarksWithPrimaryKeyProcessedMarks'] = 240000) > 0 AS long_part_stopped
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type != 'QueryStart' AND log_comment IN ('06502_two', '06502_two_skip')
GROUP BY log_comment ORDER BY log_comment;

DROP TABLE t_one;
DROP TABLE t_proj;
DROP TABLE t_skip;
DROP TABLE t_two;
