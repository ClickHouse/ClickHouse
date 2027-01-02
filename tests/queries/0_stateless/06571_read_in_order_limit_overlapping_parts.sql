-- Tags: no-parallel-replicas, no-random-merge-tree-settings
-- no-parallel-replicas: checks the number of rows that a single node reads in order.
-- no-random-merge-tree-settings: needs granules of 8 rows.

SET optimize_read_in_order = 1, read_in_order_use_virtual_row = 1, read_in_order_use_virtual_row_per_block = 0;
SET read_in_order_two_level_merge_threshold = 100, max_block_size = 65536, max_threads = 4, max_threads_min_free_memory_per_thread = 0;
SET use_query_condition_cache = 0, use_skip_indexes_for_top_k = 0, use_top_k_dynamic_filtering = 0;
SET query_plan_optimize_lazy_materialization = 0, force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t_overlap;

CREATE TABLE t_overlap (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';

SYSTEM STOP MERGES t_overlap;

-- 150 parts of 64 rows. The key range of each part overlaps the ranges of the next 100 parts.
INSERT INTO t_overlap SELECT intDiv(number, 64) * 10 + (number % 64) * 16, cityHash64(number) FROM numbers(9600)
SETTINGS max_block_size = 64, max_insert_block_size = 64, min_insert_block_size_rows = 64, min_insert_block_size_bytes = 0, max_insert_threads = 1, max_threads = 1;

SELECT 'parts', count() > 100 FROM system.parts WHERE database = currentDatabase() AND table = 't_overlap' AND active;

SELECT 'k';
SELECT k, v FROM t_overlap ORDER BY k LIMIT 4 SETTINGS log_comment = 'overlap_k';

SELECT 'k, v';
SELECT k, v FROM t_overlap ORDER BY k, v LIMIT 4 SETTINGS log_comment = 'overlap_k_v';

SELECT 'k DESC',
    (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_overlap ORDER BY k DESC LIMIT 4))
    = (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_overlap ORDER BY k DESC LIMIT 4 SETTINGS optimize_read_in_order = 0));

SELECT 'k DESC, v',
    (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_overlap ORDER BY k DESC, v LIMIT 4))
    = (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_overlap ORDER BY k DESC, v LIMIT 4 SETTINGS optimize_read_in_order = 0));

SELECT 'k, v LIMIT 1000',
    (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_overlap ORDER BY k, v LIMIT 1000))
    = (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_overlap ORDER BY k, v LIMIT 1000 SETTINGS optimize_read_in_order = 0));

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, if(read_rows < 2000, 'Ok', format('Too many rows read: {}, query_id: {}', read_rows, query_id))
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish'
    AND log_comment IN ('overlap_k', 'overlap_k_v')
ORDER BY log_comment;

DROP TABLE t_overlap;
